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
	return Plan(Groups(instance, pods), Revisions{v1alpha2.RoleIngest: "new", v1alpha2.RoleSearch: "new"}, now)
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

// lostPod is a Pod whose deletion deadline passed minutes ago, as on a node
// that died: no kubelet is left to finish deleting it.
func lostPod(p *corev1.Pod) *corev1.Pod {
	t := metav1.NewTime(now.Add(-lostAfter - time.Second))
	p.DeletionTimestamp = &t
	return p
}

func unscheduled(p *corev1.Pod) *corev1.Pod {
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	return p
}

func TestPlanRollsOnPastAPodLostWithItsNode(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 2, MinServing: 1}}})
	// The replacement for the lost Pod is current; the other Pod still rolls.
	got := plan(i, lostPod(pod("gone", "ingest", "a", "old", 1, 2)), pod("old1", "ingest", "a", "old", 3, 4), pod("new1", "ingest", "a", "new", 50, 51))
	expect(t, got, ActionCreate, "RolloutSurge", "")
	got = plan(i, lostPod(pod("gone", "ingest", "a", "old", 1, 2)), pod("old1", "ingest", "a", "old", 3, 4),
		pod("new1", "ingest", "a", "new", 50, 51), pod("new2", "ingest", "a", "new", 52, 53))
	expect(t, got, ActionDelete, "RolloutRetire", "old1")
	// Inside the deadline it is still a drain to wait for.
	got = plan(i, deleting(pod("going", "ingest", "a", "old", 1, 2)), pod("old1", "ingest", "a", "old", 3, 4), pod("new1", "ingest", "a", "new", 50, 51))
	expect(t, got, ActionWait, "WaitingForDrain", "")
}

func TestPlanScalesDownPastAPodLostWithItsNode(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1, MinServing: 1}}})
	got := plan(i, lostPod(pod("gone", "search", "a", "new", 1, 2)), pod("s1", "search", "a", "new", 3, 4), pod("s2", "search", "a", "new", 5, 6))
	expect(t, got, ActionDelete, "ScaleDown", "s2")
}

func TestPlanRollsOtherZonesWhileOneHasNoNode(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1}, "b": {Replicas: 1}}})
	// Zone a lost its nodes: its surge Pod cannot be scheduled. Zone b rolls.
	got := plan(i, pod("a-old", "ingest", "a", "old", 1, 2), unscheduled(pod("a-new", "ingest", "a", "new", 50, -1)), pod("b-old", "ingest", "b", "old", 1, 2))
	expect(t, got, ActionCreate, "RolloutSurge", "")
	if got.Zone != "b" {
		t.Fatalf("surged in zone %s, want b", got.Zone)
	}
	// A surge Pod still waiting for the scheduler's first answer is waited for.
	got = plan(i, pod("a-old", "ingest", "a", "old", 1, 2), pod("a-new", "ingest", "a", "new", 50, -1), pod("b-old", "ingest", "b", "old", 1, 2))
	expect(t, got, ActionWait, "WaitingForPodToSettle", "a-new")
}

// A dead zone's rollout neither churns nor jumps the drain rule: its
// outdated Pods that serve nothing go, its surge Pod stays, and a draining
// Pod there still holds the groups after it.
func TestPlanSettlesADeadZoneWithoutChurn(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1}, "b": {Replicas: 1}}})
	pending := func(name, revision string) *corev1.Pod {
		return unscheduled(pod(name, "ingest", "a", revision, 50, -1))
	}
	// The lost Pod's replacement, made before the rollout, cannot be
	// scheduled either: it serves nothing, so it goes.
	got := plan(i, pending("a-old", "old"), pending("a-new", "new"), pod("b-new", "ingest", "b", "new", 60, 61))
	expect(t, got, ActionDelete, "RetireUnserving", "a-old")
	// With only the surge Pod left, nothing more happens in zone a: no
	// scale-down of the surge, no new surge.
	expect(t, plan(i, pending("a-new", "new"), pod("b-new", "ingest", "b", "new", 60, 61)), ActionNone, "", "")
	// An outdated Pod that still serves stays, and the surge is not removed.
	expect(t, plan(i, pod("a-old", "ingest", "a", "old", 1, 2), pending("a-new", "new"), pod("b-new", "ingest", "b", "new", 60, 61)), ActionNone, "", "")
	// A Pod draining in the dead zone holds the next group.
	got = plan(i, deleting(pod("a-going", "ingest", "a", "old", 1, 2)), pod("a-old", "ingest", "a", "old", 1, 2), pending("a-new", "new"), pod("b-old", "ingest", "b", "old", 1, 2))
	expect(t, got, ActionWait, "WaitingForDrain", "")
	if got.Zone != "a" {
		t.Fatalf("waited on zone %s, want a", got.Zone)
	}
}

func TestPlanWaitsForADrainUntilAMinutePastItsDeadline(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1, MinServing: 1}}})
	slow := pod("going", "search", "a", "new", 1, 2)
	deadline := metav1.NewTime(now.Add(-lostAfter + 10*time.Second))
	slow.DeletionTimestamp = &deadline
	got := plan(i, slow, pod("s1", "search", "a", "new", 3, 4), pod("s2", "search", "a", "new", 5, 6))
	expect(t, got, ActionWait, "WaitingForDrain", "")
}

func TestPlanRollsSearchZonesSideBySide(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1, MinServing: 1}, "b": {Replicas: 1, MinServing: 1}}})
	oldA, oldB := pod("oldA", "search", "a", "old", 1, 2), pod("oldB", "search", "b", "old", 1, 2)
	// Zone a's surge Pod is settling: zone b surges meanwhile.
	got := plan(i, oldA, oldB, justReady(pod("newA", "search", "a", "new", 50, 51)))
	expect(t, got, ActionCreate, "RolloutSurge", "")
	if got.Zone != "b" {
		t.Fatalf("surged in %s", got.Zone)
	}
	// Zone a drains its retired Pod: zone b retires its own.
	got = plan(i, deleting(oldA), pod("newA", "search", "a", "new", 50, 51), oldB, pod("newB", "search", "b", "new", 50, 51))
	expect(t, got, ActionDelete, "RolloutRetire", "oldB")
	// Both busy: the pass waits on the first group still rolling.
	got = plan(i, pod("oldA", "search", "a", "old", 1, 2), justReady(pod("newA", "search", "a", "new", 50, 51)), oldB, justReady(pod("newB", "search", "b", "new", 50, 51)))
	expect(t, got, ActionWait, "WaitingForPodToSettle", "newA")
}

func TestPlanKeepsEachSearchZoneAtItsFloor(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 3, MinServing: 3}, "b": {Replicas: 1, MinServing: 1}}})
	// Zone a has two settled Pods, below its floor of three without any
	// victim: it waits at its floor, and zone b still moves.
	got := plan(i, pod("oldA1", "search", "a", "old", 1, 2), pod("oldA2", "search", "a", "old", 3, -1), pod("oldA3", "search", "a", "old", 4, -1),
		pod("newA", "search", "a", "new", 50, 51), pod("oldB", "search", "b", "old", 1, 2))
	expect(t, got, ActionCreate, "RolloutSurge", "")
	if got.Zone != "b" {
		t.Fatalf("acted in %s", got.Zone)
	}
	got = plan(i, pod("oldA1", "search", "a", "old", 1, 2), pod("oldA2", "search", "a", "old", 3, -1), pod("oldA3", "search", "a", "old", 4, -1),
		pod("newA", "search", "a", "new", 50, 51), pod("oldB", "search", "b", "old", 1, 2), justReady(pod("newB", "search", "b", "new", 50, 51)))
	expect(t, got, ActionWait, "WaitingForFloor", "")
	if got.Zone != "a" {
		t.Fatalf("waited in %s", got.Zone)
	}
}

func TestPlanRollsASearchZoneBesideOneWithNoNode(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"search": {"a": {Replicas: 1, MinServing: 1}, "b": {Replicas: 1, MinServing: 1}}})
	// Zone a's surge Pod cannot be scheduled and its retired Pod still
	// drains there: zone a waits on its own drain, zone b rolls regardless.
	got := plan(i, deleting(pod("goneA", "search", "a", "old", 1, 2)), pod("oldA", "search", "a", "old", 2, 3),
		unscheduled(pod("newA", "search", "a", "new", 50, -1)), pod("oldB", "search", "b", "old", 1, 2))
	expect(t, got, ActionCreate, "RolloutSurge", "")
	if got.Zone != "b" {
		t.Fatalf("acted in %s", got.Zone)
	}
	got = plan(i, pod("oldA", "search", "a", "old", 2, 3), unscheduled(pod("newA", "search", "a", "new", 50, -1)), pod("oldB", "search", "b", "old", 1, 2))
	expect(t, got, ActionCreate, "RolloutSurge", "")
	if got.Zone != "b" {
		t.Fatalf("acted in %s", got.Zone)
	}
}

func TestPlanRollsWritersOfARemovedZoneBeforeReaders(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1, MinServing: 1}}, "search": {"a": {Replicas: 1, MinServing: 1}}})
	// Ingest zone c left the spec; its writer still drains.
	got := plan(i, pod("i1", "ingest", "a", "new", 50, 51), deleting(pod("ic", "ingest", "c", "old", 1, 2)), pod("s1", "search", "a", "old", 1, 2))
	expect(t, got, ActionWait, "WaitingForDrain", "")
	if got.Role != "ingest" {
		t.Fatalf("waited on %s", got.Role)
	}
}

func TestPlanRollsIngestZonesOneAtATime(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1, MinServing: 1}, "b": {Replicas: 1, MinServing: 1}},
		"search": {"a": {Replicas: 1, MinServing: 1}}})
	got := plan(i, pod("oldA", "ingest", "a", "old", 1, 2), justReady(pod("newA", "ingest", "a", "new", 50, 51)),
		pod("oldB", "ingest", "b", "old", 1, 2), pod("s1", "search", "a", "old", 1, 2))
	expect(t, got, ActionWait, "WaitingForPodToSettle", "newA")
}

func TestPlanDrainsOneWriterAtATimeAcrossZones(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1, MinServing: 1}, "b": {Replicas: 1, MinServing: 1}}})
	// Zone b, later in order and fully rolled, still drains a writer: zone a
	// must not retire one of its own meanwhile.
	got := plan(i, pod("oldA", "ingest", "a", "old", 1, 2), pod("newA", "ingest", "a", "new", 50, 51),
		pod("newB", "ingest", "b", "new", 50, 51), deleting(pod("goneB", "ingest", "b", "old", 1, 2)))
	expect(t, got, ActionWait, "WaitingForDrain", "")
	if got.Zone != "b" {
		t.Fatalf("waited on %s", got.Zone)
	}
	// Nor scale one down.
	i = planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1}, "b": {Replicas: 1, MinServing: 1}}})
	got = plan(i, pod("a1", "ingest", "a", "new", 1, 2), pod("a2", "ingest", "a", "new", 3, 4),
		pod("newB", "ingest", "b", "new", 50, 51), deleting(pod("goneB", "ingest", "b", "old", 1, 2)))
	expect(t, got, ActionWait, "WaitingForDrain", "")
	if got.Zone != "b" {
		t.Fatalf("scale-down waited on %s", got.Zone)
	}
}

func TestPlanRollsOnlyThePoolWhoseRevisionChanged(t *testing.T) {
	i := planInstance(map[string]map[string]v1alpha2.Zone{"ingest": {"a": {Replicas: 1, MinServing: 1}}, "search": {"a": {Replicas: 1, MinServing: 1}}})
	writer, reader := pod("i1", "ingest", "a", "ing1", 1, 2), pod("s1", "search", "a", "sea1", 1, 2)
	// A search-only change rolls the readers and leaves the writers alone.
	got := Plan(Groups(i, []*corev1.Pod{writer, reader}), Revisions{"ingest": "ing1", "search": "sea2"}, now)
	expect(t, got, ActionCreate, "RolloutSurge", "")
	if got.Role != "search" {
		t.Fatalf("a search-only change rolled %s", got.Role)
	}
	expect(t, Plan(Groups(i, []*corev1.Pod{writer, pod("s2", "search", "a", "sea2", 50, 51)}), Revisions{"ingest": "ing1", "search": "sea2"}, now),
		ActionNone, "", "")
	// When both change, as an image change does, writers still go first.
	got = Plan(Groups(i, []*corev1.Pod{writer, reader}), Revisions{"ingest": "ing2", "search": "sea2"}, now)
	if got.Role != "ingest" {
		t.Fatalf("rolled %s first", got.Role)
	}
}
