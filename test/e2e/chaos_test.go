//go:build e2e

package e2e

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// Budgets: how long each recovery may take before the suite fails. They
// hold the timings the operator chose (a lost node is left after 60 s, a
// silent node is killed after 120 s) plus boot and scheduling.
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
		{"search Pod killed", podKilled(v1alpha2.RoleSearch)},
		{"ingest Pod killed", podKilled(v1alpha2.RoleIngest)},
		{"node container killed", containerKilled},
		{"node process frozen", processFrozen},
		{"owned objects and the operator deleted", objectsDeleted},
		{"operator killed mid-rollout", operatorKilledMidRollout},
		{"store unreachable for 60 s", storeOutage},
		{"ingest and search partitioned for 60 s", transportPartition},
		{"worker node lost, then a rollout", nodeLost},
		{"worker node frozen past eviction, rollout, then thawed", nodeFrozen},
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

// podKilled: Chaos Mesh kills the zone-a Pod of the role; the operator
// replaces it, and the replacement must pass its own readiness probe.
func podKilled(role string) func(*suite, string) {
	return func(s *suite, name string) {
		old := s.onePod(role, "zone-a")
		start := time.Now()
		s.chaos("PodChaos", "pod-kill-"+role, map[string]any{"action": "pod-kill", "mode": "one", "selector": selector(role, "zone-a")})
		s.eventually(name+": a new Pod serves", recoverPod, func() bool {
			for _, p := range s.pods(role, "zone-a") {
				if p.UID == old.UID {
					return false
				}
			}
			for _, p := range s.pods(role, "zone-a") {
				if ready(p) {
					return true
				}
			}
			return false
		})
		s.record(name, "replacement Pod Ready, from the kill", time.Since(start))
		s.waitReady(name, recoverPod)
	}
}

// containerKilled: Chaos Mesh kills the node container of an ingest Pod; the
// kubelet restarts it, and the Pod must pass its readiness probe again.
func containerKilled(s *suite, name string) {
	pod := s.onePod(v1alpha2.RoleIngest, "zone-b")
	start := time.Now()
	s.chaos("PodChaos", "container-kill", map[string]any{"action": "container-kill", "mode": "one",
		"containerNames": []any{"oss-node"}, "selector": selector(v1alpha2.RoleIngest, "zone-b")})
	s.eventually(name+": the restarted container serves", recoverPod, func() bool {
		var p corev1.Pod
		if err := s.c.Get(context.Background(), client.ObjectKeyFromObject(&pod), &p); err != nil {
			return false
		}
		return restarts(p) > restarts(pod) && ready(p)
	})
	s.record(name, "restarted Pod Ready, from the kill", time.Since(start))
	s.waitReady(name, recoverPod)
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
		return restarts(p) > restarts(pod)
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
	// Stop the operator first, so the objects come back from a new operator
	// and not from the old one reconciling through its termination grace.
	s.scaleOperator(0)
	before := s.ownedUIDs(owned)
	start := time.Now()
	for _, list := range []client.ObjectList{&corev1.ServiceList{}, &policyv1.PodDisruptionBudgetList{}, &corev1.ConfigMapList{}} {
		if err := s.c.DeleteAllOf(ctx, objectOf(list), client.InNamespace(namespace), owned); err != nil {
			s.t.Fatalf("delete %T: %v", list, err)
		}
	}
	time.Sleep(10 * time.Second)
	if left := s.ownedUIDs(owned); len(left) != 0 {
		s.t.Fatalf("%s: %d objects still there with no operator running", name, len(left))
	}
	s.scaleOperator(1)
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
	for uid := range s.ownedUIDs(owned) {
		if before[uid] {
			s.t.Fatalf("%s: object %s was never deleted", name, uid)
		}
	}
	s.record(name, "objects recreated by a new operator, from the delete", time.Since(start))
	s.waitReady(name, recoverPod)
}

// ownedUIDs is the set of UIDs of the instance's Services, PDBs and
// ConfigMaps.
func (s *suite) ownedUIDs(owned client.MatchingLabels) map[types.UID]bool {
	s.t.Helper()
	uids := map[types.UID]bool{}
	for _, list := range []client.ObjectList{&corev1.ServiceList{}, &policyv1.PodDisruptionBudgetList{}, &corev1.ConfigMapList{}} {
		if err := s.c.List(context.Background(), list, client.InNamespace(namespace), owned); err != nil {
			s.t.Fatal(err)
		}
		items, err := meta.ExtractList(list)
		if err != nil {
			s.t.Fatal(err)
		}
		for _, item := range items {
			uids[item.(client.Object).GetUID()] = true
		}
	}
	return uids
}

// scaleOperator sets the operator Deployment's replicas and, for zero,
// waits until no operator Pod is left, terminating ones included.
func (s *suite) scaleOperator(replicas int32) {
	s.t.Helper()
	ctx := context.Background()
	s.eventually("operator scaled", time.Minute, func() bool {
		var d appsv1.Deployment
		if err := s.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "oss-operator"}, &d); err != nil {
			return false
		}
		d.Spec.Replicas = &replicas
		return s.c.Update(ctx, &d) == nil
	})
	if replicas != 0 {
		return
	}
	s.eventually("operator stopped", 2*time.Minute, func() bool {
		var pods corev1.PodList
		err := s.c.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{"app.kubernetes.io/name": "oss-operator"})
		return err == nil && len(pods.Items) == 0
	})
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
	before := s.restartCounts()
	s.chaos("NetworkChaos", "store-outage", map[string]any{"action": "partition", "mode": "all", "direction": "to",
		"selector":        map[string]any{"namespaces": []any{namespace}, "labelSelectors": map[string]any{"serverless.opensearch.org/instance": instance}},
		"externalTargets": []any{s.rustfsIP}, "duration": "60s"})
	time.Sleep(60 * time.Second)
	end := time.Now()
	s.writesResume(name, end, recoverPod)
	s.waitReady(name, recoverPod)
	s.record(name, "Ready again, from the start of the outage", time.Since(start))
	// Liveness outlasts a short outage instead of restarting every node.
	s.noRestarts(name, before)
}

// transportPartition: Chaos Mesh partitions the search Pods from the ingest
// Pods for 60 s.
func transportPartition(s *suite, name string) {
	start := time.Now()
	before := s.restartCounts()
	s.chaos("NetworkChaos", "transport-partition", map[string]any{"action": "partition", "mode": "all", "direction": "both",
		"selector": selector(v1alpha2.RoleSearch, ""),
		"target":   map[string]any{"mode": "all", "selector": selector(v1alpha2.RoleIngest, "")},
		"duration": "60s"})
	time.Sleep(60 * time.Second)
	s.writesResume(name, time.Now(), recoverPod)
	s.waitReady(name, recoverPod)
	s.record(name, "Ready again, from the start of the partition", time.Since(start))
	s.noRestarts(name, before)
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

// bumpNodeSetting changes a harmless node-local key, which rolls every Pod.
func (s *suite) bumpNodeSetting() {
	s.t.Helper()
	s.eventually("node setting updated", time.Minute, func() bool {
		i := s.instance()
		if i.Spec.NodeSettings == nil {
			i.Spec.NodeSettings = map[string]string{}
		}
		current := i.Spec.NodeSettings["serverless.node.http_max_connections"]
		next := "4000"
		if current == "4000" {
			next = "4001"
		}
		i.Spec.NodeSettings["serverless.node.http_max_connections"] = next
		return s.c.Update(context.Background(), i) == nil
	})
}

// rollAndWait changes a node setting and waits until every live Pod that
// counts is Ready at the new revision.
func (s *suite) rollAndWait(name string, counts func(corev1.Pod) bool) {
	before := s.instance().Status.Revision
	s.bumpNodeSetting()
	s.waitRolled(name, before, counts)
}

// waitRolled waits until the revision moved off before and every live Pod
// that counts is Ready at it.
func (s *suite) waitRolled(name, before string, counts func(corev1.Pod) bool) {
	start := time.Now()
	s.eventually(name+": rollout completes", rollout, func() bool {
		got := s.instance()
		if got.Status.Revision == before {
			return false
		}
		n := 0
		for _, role := range []string{v1alpha2.RoleIngest, v1alpha2.RoleSearch} {
			for _, p := range s.pods(role, "") {
				if !counts(p) {
					continue
				}
				if p.Labels["serverless.opensearch.org/revision"] != got.Status.PoolStatus(role).Revision || !ready(p) {
					return false
				}
				n++
			}
		}
		return n > 0
	})
	s.record(name, "rollout completed", time.Since(start))
}

// operatorKilledMidRollout: the operator Pod is deleted while a rollout has
// a surge Pod up; the new operator finishes the rollout.
func operatorKilledMidRollout(s *suite, name string) {
	ctx := context.Background()
	before := s.instance().Status.Revision
	s.bumpNodeSetting()
	s.eventually(name+": a surge Pod exists", recoverPod, func() bool {
		got := s.instance()
		if got.Status.Revision == before {
			return false
		}
		for _, p := range s.pods(v1alpha2.RoleIngest, "") {
			if p.Labels["serverless.opensearch.org/revision"] == got.Status.Ingest.Revision {
				return true
			}
		}
		return false
	})
	// No grace: the old operator must not finish the rollout on its way out.
	if err := s.c.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(namespace), client.MatchingLabels{"app.kubernetes.io/name": "oss-operator"}, client.GracePeriodSeconds(0)); err != nil {
		s.t.Fatal(err)
	}
	s.waitRolled(name, before, func(corev1.Pod) bool { return true })
	s.waitReady(name, recoverPod)
}

// nodeFrozen: the kind node under the zone-a search Pod is paused, kubelet
// and node process alike, past eviction and the lost-Pod minute. A rollout
// completes meanwhile; then the node thaws with its old node process,
// which the kubelet stops, and no acknowledged write is lost.
func nodeFrozen(s *suite, name string) {
	pod := s.onePod(v1alpha2.RoleSearch, "zone-a")
	node := pod.Spec.NodeName
	start := time.Now()
	s.docker("pause", node)
	defer func() { exec.Command("docker", "unpause", node).Run() }()
	s.eventually(name+": a zone-a search Pod runs on another node", recoverNode, func() bool {
		for _, p := range s.pods(v1alpha2.RoleSearch, "zone-a") {
			if p.Spec.NodeName != "" && p.Spec.NodeName != node && ready(p) {
				return true
			}
		}
		return false
	})
	s.record(name, "search Pod replaced on a live node", time.Since(start))
	s.rollAndWait(name, func(p corev1.Pod) bool { return p.Spec.NodeName != node })
	s.docker("unpause", node)
	s.waitReady(name+": node thawed", recoverNode)
	s.writesResume(name, time.Now(), recoverPod)
}
