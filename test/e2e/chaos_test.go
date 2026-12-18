//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// Budgets: how long each recovery may take before the suite fails. They
// hold the timings the operator chose (a lost node is left after 60 s, a
// silent node is killed after 60 s) plus boot and scheduling.
const (
	recoverPod  = 4 * time.Minute
	recoverNode = 6 * time.Minute
	rollout     = 12 * time.Minute
)

// TestFailureScenarios runs every scenario in order on one instance, with a
// writer running throughout, and checks at the end that every write the node
// acknowledged is readable.
func TestFailureScenarios(t *testing.T) {
	s := newSuite(t)
	defer s.summary()
	s.install()
	s.startWriter()
	defer func() {
		if s.writer != nil {
			select {
			case <-s.writer.done:
			default:
				close(s.writer.stop)
			}
		}
	}()
	time.Sleep(10 * time.Second)

	scenarios := []struct {
		name string
		run  func(*suite, string)
	}{
		{"pod killed", podKilled},
		{"node container killed", containerKilled},
		{"node process frozen", processFrozen},
		{"owned objects and the operator deleted", objectsDeleted},
		{"store unreachable for 60 s", storeOutage},
		{"ingest and search partitioned for 60 s", transportPartition},
		{"worker node lost, then a rollout", nodeLost},
		{"zone lost, then a rollout", zoneLost},
	}
	for _, sc := range scenarios {
		if !t.Run(sc.name, func(t *testing.T) {
			inner := *s
			inner.t = t
			sc.run(&inner, sc.name)
			s.results = inner.results
		}) {
			s.dump()
			t.FailNow()
		}
	}
	s.verify()
}

// podKilled: Chaos Mesh kills a search Pod; the operator replaces it.
func podKilled(s *suite, name string) {
	start := time.Now()
	s.chaos("PodChaos", "pod-kill", map[string]any{"action": "pod-kill", "mode": "one", "selector": selector(v1alpha2.RoleSearch, "zone-a")})
	s.eventually(name+": the Pod is replaced", recoverPod, func() bool {
		c := s.condition("Ready")
		return c != nil && c.Status == metav1.ConditionFalse
	})
	s.waitReady(name, recoverPod)
	s.record(name, "Ready again, from the kill", time.Since(start))
}

// containerKilled: Chaos Mesh kills the node container of an ingest Pod; the
// kubelet restarts it.
func containerKilled(s *suite, name string) {
	pod := s.onePod(v1alpha2.RoleIngest, "zone-b")
	start := time.Now()
	s.chaos("PodChaos", "container-kill", map[string]any{"action": "container-kill", "mode": "one",
		"containerNames": []any{"oss-node"}, "selector": selector(v1alpha2.RoleIngest, "zone-b")})
	s.eventually(name+": the container restarts", recoverPod, func() bool {
		var p corev1.Pod
		if err := s.c.Get(context.Background(), client.ObjectKeyFromObject(&pod), &p); err != nil {
			return false
		}
		return len(p.Status.ContainerStatuses) > 0 && p.Status.ContainerStatuses[0].RestartCount > pod.Status.ContainerStatuses[0].RestartCount
	})
	s.waitReady(name, recoverPod)
	s.record(name, "Ready again, from the kill", time.Since(start))
}

// processFrozen: the node process of an ingest Pod is stopped with SIGSTOP
// from its kind node, as a wedged process would be; the liveness probe
// restarts it.
func processFrozen(s *suite, name string) {
	pod := s.onePod(v1alpha2.RoleIngest, "zone-a")
	container := s.docker("exec", pod.Spec.NodeName, "crictl", "ps", "-q", "--name", "oss-node", "--label", "io.kubernetes.pod.name="+pod.Name)
	pid := s.docker("exec", pod.Spec.NodeName, "crictl", "inspect", "-o", "go-template", "--template", "{{.info.pid}}", strings.Fields(container)[0])
	start := time.Now()
	s.docker("exec", pod.Spec.NodeName, "kill", "-STOP", pid)
	s.eventually(name+": liveness restarts the node", recoverPod, func() bool {
		var p corev1.Pod
		if err := s.c.Get(context.Background(), client.ObjectKeyFromObject(&pod), &p); err != nil {
			return false
		}
		return len(p.Status.ContainerStatuses) > 0 && p.Status.ContainerStatuses[0].RestartCount > pod.Status.ContainerStatuses[0].RestartCount
	})
	s.record(name, "restarted by liveness", time.Since(start))
	s.waitReady(name, recoverPod)
	s.record(name, "Ready again, from the freeze", time.Since(start))
}

// objectsDeleted: someone deletes the instance's Services, PDBs and
// ConfigMaps and the operator's own Pod; all come back.
func objectsDeleted(s *suite, name string) {
	ctx := context.Background()
	i := s.instance()
	owned := client.MatchingLabels{"serverless.opensearch.org/instance-uid": string(i.UID)}
	start := time.Now()
	for _, list := range []client.ObjectList{&corev1.ServiceList{}, &policyv1.PodDisruptionBudgetList{}, &corev1.ConfigMapList{}} {
		if err := s.c.DeleteAllOf(ctx, objectOf(list), client.InNamespace(namespace), owned); err != nil {
			s.t.Fatalf("delete %T: %v", list, err)
		}
	}
	if err := s.c.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(namespace), client.MatchingLabels{"app.kubernetes.io/name": "oss-operator"}); err != nil {
		s.t.Fatal(err)
	}
	s.eventually(name+": Services, PDBs and ConfigMaps are back", recoverPod, func() bool {
		var services corev1.ServiceList
		var pdbs policyv1.PodDisruptionBudgetList
		var cms corev1.ConfigMapList
		if s.c.List(ctx, &services, client.InNamespace(namespace), owned) != nil || s.c.List(ctx, &pdbs, client.InNamespace(namespace), owned) != nil ||
			s.c.List(ctx, &cms, client.InNamespace(namespace), owned) != nil {
			return false
		}
		return len(services.Items) == 3 && len(pdbs.Items) == 4 && len(cms.Items) >= 2
	})
	s.record(name, "objects recreated", time.Since(start))
	s.waitReady(name, recoverPod)
}

func objectOf(list client.ObjectList) client.Object {
	switch list.(type) {
	case *corev1.ServiceList:
		return &corev1.Service{}
	case *policyv1.PodDisruptionBudgetList:
		return &policyv1.PodDisruptionBudget{}
	default:
		return &corev1.ConfigMap{}
	}
}

// storeOutage: Chaos Mesh cuts every node off from RustFS for 60 s.
func storeOutage(s *suite, name string) {
	start := time.Now()
	s.chaos("NetworkChaos", "store-outage", map[string]any{"action": "partition", "mode": "all", "direction": "to",
		"selector":        map[string]any{"namespaces": []any{namespace}, "labelSelectors": map[string]any{"serverless.opensearch.org/instance": instance}},
		"externalTargets": []any{s.rustfsIP}, "duration": "60s"})
	time.Sleep(60 * time.Second)
	end := time.Now()
	s.writesResume(name, end, recoverPod)
	s.waitReady(name, recoverPod)
	s.record(name, "Ready again, from the start of the outage", time.Since(start))
}

// transportPartition: Chaos Mesh partitions the search Pods from the ingest
// Pods for 60 s.
func transportPartition(s *suite, name string) {
	start := time.Now()
	s.chaos("NetworkChaos", "transport-partition", map[string]any{"action": "partition", "mode": "all", "direction": "both",
		"selector": selector(v1alpha2.RoleSearch, ""),
		"target":   map[string]any{"mode": "all", "selector": selector(v1alpha2.RoleIngest, "")},
		"duration": "60s"})
	time.Sleep(60 * time.Second)
	s.writesResume(name, time.Now(), recoverPod)
	s.waitReady(name, recoverPod)
	s.record(name, "Ready again, from the start of the partition", time.Since(start))
}

// nodeLost: the kind node under the zone-a ingest Pod stops, as a machine
// that dies. Its Pods are evicted and replaced on the other zone-a node, and
// a rollout then completes while the old Pods still show as terminating.
func nodeLost(s *suite, name string) {
	pod := s.onePod(v1alpha2.RoleIngest, "zone-a")
	node := pod.Spec.NodeName
	start := time.Now()
	s.docker("stop", node)
	defer func() { s.docker("start", node) }()
	s.eventually(name+": a zone-a ingest Pod runs on another node", recoverNode, func() bool {
		for _, p := range s.pods(v1alpha2.RoleIngest, "zone-a") {
			if p.Spec.NodeName != "" && p.Spec.NodeName != node && ready(p) {
				return true
			}
		}
		return false
	})
	s.record(name, "ingest Pod replaced on a live node", time.Since(start))
	s.writesResume(name, time.Now(), recoverPod)
	s.rollAndWait(name, func(p corev1.Pod) bool { return true })
	s.docker("start", node)
	s.waitReady(name+": node back", recoverNode)
}

// zoneLost: every zone-b node stops. The instance reports Degraded, zone-a
// keeps taking writes, and a rollout completes in zone-a.
func zoneLost(s *suite, name string) {
	var nodes corev1.NodeList
	if err := s.c.List(context.Background(), &nodes, client.MatchingLabels{"topology.kubernetes.io/zone": "zone-b"}); err != nil {
		s.t.Fatal(err)
	}
	start := time.Now()
	for _, n := range nodes.Items {
		s.docker("stop", n.Name)
	}
	defer func() {
		for _, n := range nodes.Items {
			s.docker("start", n.Name)
		}
	}()
	s.eventually(name+": Degraded names zone-b", recoverNode, func() bool {
		c := s.condition("Degraded")
		return c != nil && c.Status == metav1.ConditionTrue && strings.Contains(c.Message, "zone-b")
	})
	s.record(name, "Degraded reported", time.Since(start))
	s.writesResume(name, time.Now(), recoverNode)
	s.rollAndWait(name, func(p corev1.Pod) bool { return p.Labels["serverless.opensearch.org/zone"] == "zone-a" })
	for _, n := range nodes.Items {
		s.docker("start", n.Name)
	}
	s.waitReady(name+": zone back", rollout)
	s.record(name, "Ready again, from the loss", time.Since(start))
}

func ready(p corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// rollAndWait changes a node setting and waits until every live Pod that
// counts is Ready at the new revision.
func (s *suite) rollAndWait(name string, counts func(corev1.Pod) bool) {
	ctx := context.Background()
	i := s.instance()
	before := i.Status.Revision
	if i.Spec.NodeSettings == nil {
		i.Spec.NodeSettings = map[string]string{}
	}
	// A harmless node-local key: any change rolls every Pod.
	i.Spec.NodeSettings["serverless.node.http_max_connections"] = fmt.Sprint(4000 + time.Now().Unix()%1000)
	if err := s.c.Update(ctx, i); err != nil {
		s.t.Fatal(err)
	}
	start := time.Now()
	s.eventually(name+": rollout completes", rollout, func() bool {
		revision := s.instance().Status.Revision
		if revision == before {
			return false
		}
		n := 0
		for _, role := range []string{v1alpha2.RoleIngest, v1alpha2.RoleSearch} {
			for _, p := range s.pods(role, "") {
				if !counts(p) {
					continue
				}
				if p.Labels["serverless.opensearch.org/revision"] != revision || !ready(p) {
					return false
				}
				n++
			}
		}
		return n > 0
	})
	s.record(name, "rollout completed", time.Since(start))
}
