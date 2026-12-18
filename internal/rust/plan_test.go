package rust

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

var now = time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

func planInstance(zones map[string]map[string]v1alpha2.Zone) *v1alpha2.OpenSearchServerless {
	instance := &v1alpha2.OpenSearchServerless{}
	for role, byName := range zones {
		pool := &v1alpha2.Pool{}
		for _, name := range sortedKeys(byName) {
			z := byName[name]
			z.Name = name
			pool.Zones = append(pool.Zones, z)
		}
		if role == v1alpha2.RoleIngest {
			instance.Spec.Ingest = pool
		} else {
			instance.Spec.Search = pool
		}
	}
	return instance
}

// pod makes a Pod created at minute created, Ready since minute readyAt (or
// not Ready when readyAt < 0), at a revision.
func pod(name, role, zone, revision string, created, readyAt int) *corev1.Pod {
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(now.Add(time.Duration(created-100) * time.Minute)),
		Labels: map[string]string{LabelRole: role, LabelZone: zone, LabelRevision: revision}}}
	if readyAt >= 0 {
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(now.Add(time.Duration(readyAt-100) * time.Minute))}}
	}
	return p
}

func justReady(p *corev1.Pod) *corev1.Pod {
	p.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-5 * time.Second))
	return p
}

func deleting(p *corev1.Pod) *corev1.Pod {
	t := metav1.NewTime(now)
	p.DeletionTimestamp = &t
	return p
}

func plan(instance *v1alpha2.OpenSearchServerless, pods ...*corev1.Pod) Action {
	return Plan(Groups(instance, pods), "new", now)
}

func expect(t *testing.T, got Action, kind ActionKind, reason, victim string) {
	t.Helper()
	name := ""
	if got.Pod != nil {
		name = got.Pod.Name
	}
	if got.Kind != kind || got.Reason != reason || (victim != "" && name != victim) {
		t.Fatalf("got %s/%s pod %q, want %s/%s pod %q", got.Kind, got.Reason, name, kind, reason, victim)
	}
}

func TestPlanFillsAGroupBelowItsReplicas(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 2, MinServing: 1}}})
	got := plan(i, pod("p1", "ingest", "a", "new", 1, 2))
	expect(t, got, ActionCreate, "BelowReplicas", "")
	if got.Role != "ingest" || got.Zone != "a" {
		t.Fatalf("created in %s/%s", got.Role, got.Zone)
	}
}

func TestPlanCountsADrainingPodAsGoneForCapacity(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1, MinServing: 1}}})
	expect(t, plan(i, deleting(pod("p1", "search", "a", "new", 1, 2))), ActionCreate, "BelowReplicas", "")
}

func TestPlanDoesNothingWhenEveryPodIsCurrentAndSettled(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1, MinServing: 1}}, "search": {"a": {Replicas: 1, MinServing: 1}}})
	expect(t, plan(i, pod("i1", "ingest", "a", "new", 1, 2), pod("s1", "search", "a", "new", 1, 2)), ActionNone, "", "")
}

func TestPlanRollsByOneSurgePodThenRetiresTheOldest(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 2, MinServing: 2}}})
	old1, old2 := pod("old1", "ingest", "a", "old", 1, 2), pod("old2", "ingest", "a", "old", 3, 4)
	expect(t, plan(i, old1, old2), ActionCreate, "RolloutSurge", "")
	expect(t, plan(i, old1, old2, justReady(pod("new1", "ingest", "a", "new", 50, 51))), ActionWait, "WaitingForPodToSettle", "new1")
	expect(t, plan(i, old1, old2, pod("new1", "ingest", "a", "new", 50, 51)), ActionDelete, "RolloutRetire", "old1")
	expect(t, plan(i, deleting(old1), old2, pod("new1", "ingest", "a", "new", 50, 51)), ActionWait, "WaitingForDrain", "")
}

func TestPlanNeverRetiresBelowTheFloor(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1, MinServing: 1}}})
	notReady := pod("new1", "ingest", "a", "new", 50, -1)
	// An unready surge Pod is waited for; it never lets the old one go.
	expect(t, plan(i, pod("old1", "ingest", "a", "old", 1, 2), notReady), ActionWait, "WaitingForPodToSettle", "new1")
	// An outdated Pod that is not serving goes first, whatever its age.
	i2 := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 2, MinServing: 2}}})
	expect(t, plan(i2, pod("old1", "ingest", "a", "old", 1, 2), pod("old2", "ingest", "a", "old", 3, -1), pod("new1", "ingest", "a", "new", 50, 51)),
		ActionDelete, "RolloutRetire", "old2")
}

func TestPlanRollsWritersBeforeReaders(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1}}, "search": {"a": {Replicas: 1}}})
	got := plan(i, pod("s1", "search", "a", "old", 1, 2), pod("i1", "ingest", "a", "old", 1, 2))
	expect(t, got, ActionCreate, "RolloutSurge", "")
	if got.Role != "ingest" {
		t.Fatalf("rolled %s first", got.Role)
	}
}

func TestPlanWaitsForTheWritersToDrainBeforeRollingReaders(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1}}, "search": {"a": {Replicas: 1}}})
	got := plan(i, deleting(pod("i1", "ingest", "a", "old", 1, 2)), pod("i2", "ingest", "a", "new", 50, 51), pod("s1", "search", "a", "old", 1, 2))
	expect(t, got, ActionWait, "WaitingForDrain", "")
	if got.Role != "ingest" {
		t.Fatalf("waited on %s", got.Role)
	}
	expect(t, plan(i, pod("i2", "ingest", "a", "new", 50, 51), pod("s1", "search", "a", "old", 1, 2)), ActionCreate, "RolloutSurge", "")
}

func TestPlanRemovesFinishedPodsFirst(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1, MinServing: 1}}})
	evicted := pod("s0", "search", "a", "new", 1, -1)
	evicted.Status.Phase = corev1.PodFailed
	expect(t, plan(i, evicted, pod("s1", "search", "a", "new", 2, 3)), ActionDelete, "RemoveFinished", "s0")
}

func TestPlanScalesDownNewestFirstAndKeepsTheFloor(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1, MinServing: 1}}})
	expect(t, plan(i, pod("s1", "search", "a", "new", 1, 2), pod("s2", "search", "a", "new", 3, 4)), ActionDelete, "ScaleDown", "s2")
	// A surplus Pod that is not serving goes before a serving one.
	expect(t, plan(i, pod("s1", "search", "a", "new", 1, -1), pod("s2", "search", "a", "new", 3, 4)), ActionDelete, "ScaleDown", "s1")
	// With nothing settled, the floor holds every Pod.
	expect(t, plan(i, justReady(pod("s1", "search", "a", "new", 1, 2)), justReady(pod("s2", "search", "a", "new", 3, 4))), ActionWait, "WaitingForFloor", "s2")
}

func TestPlanRemovesPodsOfAZoneNoLongerInTheSpec(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1}}})
	expect(t, plan(i, pod("s1", "search", "a", "new", 1, 2), pod("s9", "search", "gone", "new", 1, 2)), ActionDelete, "ScaleDown", "s9")
}
