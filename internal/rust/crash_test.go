package rust

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// crashed gives a Pod a container waiting to restart after a run that ended
// with exit and message.
func crashed(p *corev1.Pod, restarts int32, exit int32, reason, message string) *corev1.Pod {
	p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "oss-node", RestartCount: restarts,
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exit, Reason: reason, Message: message}}}}
	return p
}

func running(p *corev1.Pod) *corev1.Pod {
	p.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	return p
}

// A Pod at the revision that is crash-looping names itself and the node's
// refusal line; old-revision, ready, recovered and cleanly exited Pods do not,
// and only the node's own refusal lines are quoted.
func TestCrashingReportsTheNodesRefusal(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1}}})
	refused := "opensearch-serverless node: configuration: edge: Memory(Exhausted)"
	long := refused + " " + strings.Repeat("x", crashMessageBytes-len(refused)-2) + "é tail"
	fresh := func() *corev1.Pod { return pod("a", v1alpha2.RoleIngest, "a", "new", 0, -1) }
	cases := []struct {
		pod  *corev1.Pod
		want string
	}{
		{crashed(fresh(), 3, 1, "Error", "booting\n"+refused+"\r\n"), "Pod a restarted 3 times, last exit 1: " + refused},
		{crashed(fresh(), 1, 1, "Error", refused), "Pod a restarted 1 time, last exit 1: " + refused},
		{crashed(fresh(), 1, 1, "Error", long), "Pod a restarted 1 time, last exit 1: " + long[:crashMessageBytes-1] + "..."},
		{crashed(fresh(), 1, 1, "Error", "opensearch-serverless node: bad\x1b[31m red"), "Pod a restarted 1 time, last exit 1: opensearch-serverless node: bad[31m red"},
		{crashed(fresh(), 2, 1, "Error", "a log line that is not a refusal"), "Pod a restarted 2 times, last exit 1"},
		{crashed(fresh(), 2, 1, "Error", ""), "Pod a restarted 2 times, last exit 1"},
		{crashed(fresh(), 2, 137, "OOMKilled", refused), "Pod a restarted 2 times, last exit 137 (OOMKilled)"},
		{running(crashed(fresh(), 3, 1, "Error", refused)), ""},
		{crashed(pod("a", v1alpha2.RoleIngest, "a", "old", 0, -1), 3, 1, "Error", refused), ""},
		{crashed(pod("a", v1alpha2.RoleIngest, "a", "new", 0, 1), 3, 1, "Error", refused), ""},
		{crashed(fresh(), 3, 0, "Completed", refused), ""},
		{crashed(fresh(), 0, 1, "Error", refused), ""},
		{fresh(), ""},
	}
	for n, c := range cases {
		if got := crashing(Groups(i, []*corev1.Pod{c.pod}), Revisions{"ingest": "new", "search": "new"}); got != c.want {
			t.Errorf("case %d: got %q, want %q", n, got, c.want)
		}
	}
}

func waiting(p *corev1.Pod, init bool, reason, message string) *corev1.Pod {
	status := corev1.ContainerStatus{Name: "c", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}}}
	if init {
		p.Status.InitContainerStatuses = []corev1.ContainerStatus{status}
	} else {
		p.Status.ContainerStatuses = []corev1.ContainerStatus{status}
	}
	return p
}

// A Pod that cannot start says why: no node to run on, an image that does
// not pull, a Secret or key that is missing, or a plugin copy that fails.
func TestCrashingReportsWhyAPodCannotStart(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1}}})
	fresh := func() *corev1.Pod { return pod("a", v1alpha2.RoleIngest, "a", "new", 0, -1) }
	noNode := fresh()
	noNode.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		Message: "0/3 nodes are available: 3 node(s) didn't match Pod's node affinity/selector."}}
	initCrash := fresh()
	initCrash.Status.InitContainerStatuses = crashed(fresh(), 2, 1, "Error", "opensearch-serverless node: x").Status.ContainerStatuses
	cases := []struct {
		pod  *corev1.Pod
		want string
	}{
		{noNode, "Pod a cannot be scheduled: 0/3 nodes are available: 3 node(s) didn't match Pod's node affinity/selector."},
		{waiting(fresh(), false, "ImagePullBackOff", "Back-off pulling image \"r/oss-node@sha256:00\""), "Pod a cannot start: ImagePullBackOff"},
		{waiting(fresh(), false, "CreateContainerConfigError", "secret \"admin\" not found"), "Pod a cannot start: CreateContainerConfigError: secret \"admin\" not found"},
		{waiting(fresh(), true, "ErrImagePull", "not found"), "Pod a cannot start: ErrImagePull: not found"},
		{initCrash, "Pod a restarted 2 times, last exit 1: opensearch-serverless node: x"},
		{waiting(fresh(), false, "ContainerCreating", ""), ""},
		{waiting(fresh(), false, "CreateContainerError", strings.Repeat("y", 400)), "Pod a cannot start: CreateContainerError: " + strings.Repeat("y", crashMessageBytes) + "..."},
	}
	for n, c := range cases {
		if got := crashing(Groups(i, []*corev1.Pod{c.pod}), Revisions{"ingest": "new", "search": "new"}); got != c.want {
			t.Errorf("case %d: got %q, want %q", n, got, c.want)
		}
	}
}
