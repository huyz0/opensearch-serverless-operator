package rust

import (
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// ActionKind is the one change a reconcile pass makes to node Pods.
type ActionKind string

// The changes a pass can make. Each pass makes at most one, so every effect is
// observed before the next is chosen.
const (
	ActionNone   ActionKind = ""
	ActionCreate ActionKind = "Create"
	ActionDelete ActionKind = "Delete"
	ActionWait   ActionKind = "Wait"
)

// Action is the planner's answer: what to do, where, and why.
type Action struct {
	Kind   ActionKind
	Role   string
	Zone   string
	Pod    *corev1.Pod
	Reason string
	// Slot is the Pod slot a storage mode EBS action is about.
	Slot int
}

// Group is the Pods of one role in one zone.
type Group struct {
	Role, Zone string
	Spec       v1alpha2.Zone
	MinReady   time.Duration
	Pods       []*corev1.Pod
}

const defaultMinReady = 30 * time.Second

// lostAfter is how long past its deletion deadline a terminating Pod may
// stay before the planner stops waiting for it. The deadline already holds
// the grace period, so a Pod still there a minute later sits on a node that
// cannot finish deleting it, a node that died or lost its zone; waiting for
// it would hold every rollout and scale-down of its group forever. A node
// still running there is safe: the store fences a stale writer.
const lostAfter = time.Minute

// Groups sorts an instance's live Pods into role/zone groups, ingest first so
// that a rollout moves writers before readers. Pods of a role or zone no
// longer in the spec form groups with zero replicas, so they are scaled away.
func Groups(instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod) []Group {
	type key struct{ role, zone string }
	byKey := map[key]*Group{}
	var order []key
	add := func(k key, z v1alpha2.Zone, minReady time.Duration) {
		if _, ok := byKey[k]; !ok {
			byKey[k] = &Group{Role: k.role, Zone: k.zone, Spec: z, MinReady: minReady}
			order = append(order, k)
		}
	}
	for _, role := range instance.Spec.Roles() {
		pool := instance.Spec.Pool(role)
		minReady := defaultMinReady
		if pool.MinReadySeconds != nil {
			minReady = time.Duration(*pool.MinReadySeconds) * time.Second
		}
		for _, zone := range pool.Zones {
			add(key{role, zone.Name}, zone, minReady)
		}
	}
	for _, pod := range pods {
		k := key{pod.Labels[LabelRole], podZone(pod)}
		add(k, v1alpha2.Zone{}, defaultMinReady)
		byKey[k].Pods = append(byKey[k].Pods, pod)
	}
	// Groups of zones no longer in the spec come after the spec's; keep
	// every ingest group before every search group all the same.
	sort.SliceStable(order, func(i, j int) bool {
		return order[i].role == v1alpha2.RoleIngest && order[j].role != v1alpha2.RoleIngest
	})
	groups := make([]Group, 0, len(order))
	for _, k := range order {
		g := byKey[k]
		sort.Slice(g.Pods, func(i, j int) bool {
			a, b := g.Pods[i].CreationTimestamp, g.Pods[j].CreationTimestamp
			if !a.Equal(&b) {
				return a.Before(&b)
			}
			return g.Pods[i].Name < g.Pods[j].Name
		})
		groups = append(groups, *g)
	}
	return groups
}

// podZone is the zone a Pod was created for: the value its node affinity requires.
func podZone(pod *corev1.Pod) string {
	if a := pod.Spec.Affinity; a != nil && a.NodeAffinity != nil && a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		for _, term := range a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			for _, req := range term.MatchExpressions {
				if req.Key == zoneLabel && len(req.Values) == 1 {
					return req.Values[0]
				}
			}
		}
	}
	return pod.Labels[LabelZone]
}

func terminating(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// readySince is when the Pod last became Ready, or false when it is not Ready.
func readySince(pod *corev1.Pod) (time.Time, bool) {
	if terminating(pod) {
		return time.Time{}, false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return c.LastTransitionTime.Time, true
		}
	}
	return time.Time{}, false
}

// settled is a Pod that has been Ready for the group's minReady: past the
// node's slow-start ramp, so it counts toward the floor.
func (g Group) settled(pod *corev1.Pod, now time.Time) bool {
	since, ok := readySince(pod)
	return ok && !now.Before(since.Add(g.MinReady))
}

func (g Group) live() []*corev1.Pod {
	var live []*corev1.Pod
	for _, pod := range g.Pods {
		if !terminating(pod) {
			live = append(live, pod)
		}
	}
	return live
}

// draining is whether a Pod of the group is shutting down, not counting one
// that is lost (see lostAfter).
func (g Group) draining(now time.Time) bool {
	for _, pod := range g.Pods {
		if pod.DeletionTimestamp != nil && !lost(pod, now) {
			return true
		}
	}
	return false
}

// lost is a terminating Pod past its deletion deadline by lostAfter.
func lost(pod *corev1.Pod, now time.Time) bool {
	return pod.DeletionTimestamp != nil && now.After(pod.DeletionTimestamp.Add(lostAfter))
}

// unschedulable is a Pod the scheduler found no node for, such as one whose
// zone has no node left. It serves nothing and takes nothing away.
func unschedulable(pod *corev1.Pod) bool {
	return unscheduledBecause(pod) != nil
}

// unscheduledBecause is the PodScheduled condition that says the scheduler
// found no node, or nil.
func unscheduledBecause(pod *corev1.Pod) *corev1.PodCondition {
	for i, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

func (g Group) settledExcept(victim *corev1.Pod, now time.Time) int32 {
	n := int32(0)
	for _, pod := range g.live() {
		if pod != victim && g.settled(pod, now) {
			n++
		}
	}
	return n
}

// pick chooses which Pod to remove: one that is not serving (not settled)
// before one that is, then the newest or the oldest.
func (g Group) pick(pods []*corev1.Pod, now time.Time, newest bool) *corev1.Pod {
	var best *corev1.Pod
	for i := range pods {
		pod := pods[i]
		if newest {
			pod = pods[len(pods)-1-i]
		}
		if !g.settled(pod, now) {
			return pod
		}
		if best == nil {
			best = pod
		}
	}
	return best
}

// pickSurplus chooses which Pod a scale-down removes: one not serving
// first, then the one in the highest slot, so the slots kept are the low
// ones and the disks of the slots past the spare can go; without slots,
// the newest.
func (g Group) pickSurplus(pods []*corev1.Pod, now time.Time) *corev1.Pod {
	var best *corev1.Pod
	for i := len(pods) - 1; i >= 0; i-- {
		pod := pods[i]
		if !g.settled(pod, now) {
			return pod
		}
		if best == nil || podSlot(pod) > podSlot(best) {
			best = pod
		}
	}
	return best
}

// Plan chooses the next change. In order: fill any group below its replica
// count; then roll groups to their pool's revision by surging one new Pod,
// waiting for it to settle and removing the oldest outdated Pod; then remove
// surplus Pods newest first. A Pod that is not serving goes before one that
// is. A Pod is removed only while the group keeps minServing settled Pods
// without it, and never while another Pod of the group is still draining.
// Ingest groups roll one at a time and first, and the search groups start
// only once no writer is draining, and no writer group scales down while
// another drains; search groups then roll side by side,
// each with at most one Pod in flight, so a pass makes the first change any
// of them is ready for. A group whose new Pod cannot be scheduled, such as
// one in a zone with no node left, does not hold the groups after it: that
// Pod takes nothing away, and the group continues once it schedules. While
// it waits, the group removes outdated Pods that serve nothing and keeps its
// surge Pod. A cluster autoscaler marks a surge Pod Unschedulable until it
// adds a node, so with one, rollouts run in several groups at once.
func Plan(groups []Group, revisions Revisions, now time.Time) Action {
	for _, g := range groups {
		for _, pod := range g.Pods {
			if pod.DeletionTimestamp == nil && (pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded) {
				// An evicted or exited Pod serves nothing and is never restarted.
				return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: pod, Reason: "RemoveFinished"}
			}
		}
	}
	for _, g := range groups {
		if int32(len(g.live())) < g.Spec.Replicas {
			return Action{Kind: ActionCreate, Role: g.Role, Zone: g.Zone, Reason: "BelowReplicas"}
		}
	}
	// One writer drains at a time across the instance: while one does, no
	// group rolls and no writer is scaled down.
	var writerDrain *Group
	for i, g := range groups {
		if g.Role != v1alpha2.RoleSearch && g.draining(now) {
			writerDrain = &groups[i]
			break
		}
	}
	var waiting *Action
	stuck := map[int]bool{}
	for i, g := range groups {
		live := g.live()
		var outdated []*corev1.Pod
		var unsettled *corev1.Pod
		for _, pod := range live {
			if pod.Labels[LabelRevision] != revisions[g.Role] {
				outdated = append(outdated, pod)
			} else if unsettled == nil && !g.settled(pod, now) {
				unsettled = pod
			}
		}
		// Readers own nothing, so search groups roll side by side, each
		// under its own floor and drain rule; writers hand shards off when
		// they drain, so ingest groups roll one Pod at a time, first.
		parallel := g.Role == v1alpha2.RoleSearch
		if len(outdated) == 0 {
			continue
		}
		if writerDrain != nil {
			return Action{Kind: ActionWait, Role: writerDrain.Role, Zone: writerDrain.Zone, Reason: "WaitingForDrain"}
		}
		action, isStuck := g.rollStep(live, outdated, unsettled, now)
		if isStuck {
			stuck[i] = true
			continue
		}
		if !parallel || action.Kind != ActionWait {
			return action
		}
		if waiting == nil {
			waiting = &action
		}
	}
	if waiting != nil {
		return *waiting
	}
	for i, g := range groups {
		live := g.live()
		if int32(len(live)) <= g.Spec.Replicas || stuck[i] {
			continue
		}
		if g.Role != v1alpha2.RoleSearch && writerDrain != nil {
			return Action{Kind: ActionWait, Role: writerDrain.Role, Zone: writerDrain.Zone, Reason: "WaitingForDrain"}
		}
		if g.draining(now) {
			return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Reason: "WaitingForDrain"}
		}
		victim := g.pickSurplus(live, now)
		if g.settledExcept(victim, now) < g.Spec.MinServing {
			return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Pod: victim, Reason: "WaitingForFloor"}
		}
		return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: victim, Reason: "ScaleDown"}
	}
	return Action{Kind: ActionNone}
}

// rollStep is a group's next rollout step: wait for its surge Pod to
// settle, wait for a drain, surge one Pod, or retire the oldest outdated one
// within the floor. stuck reports a group whose new Pod cannot be scheduled
// and that has nothing to do until it can: it keeps the drain rule, lets an
// outdated Pod that serves nothing go, and otherwise stands aside.
func (g Group) rollStep(live, outdated []*corev1.Pod, unsettled *corev1.Pod, now time.Time) (action Action, stuck bool) {
	if unsettled != nil {
		if unschedulable(unsettled) {
			if g.draining(now) {
				return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Reason: "WaitingForDrain"}, false
			}
			for _, pod := range outdated {
				if _, ready := readySince(pod); !ready {
					return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: pod, Reason: "RetireUnserving"}, false
				}
			}
			return Action{}, true
		}
		return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Pod: unsettled, Reason: "WaitingForPodToSettle"}, false
	}
	if g.draining(now) {
		return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Reason: "WaitingForDrain"}, false
	}
	if int32(len(live)) <= g.Spec.Replicas && g.Spec.Replicas > 0 {
		return Action{Kind: ActionCreate, Role: g.Role, Zone: g.Zone, Reason: "RolloutSurge"}, false
	}
	victim := g.pick(outdated, now, false)
	if g.settledExcept(victim, now) < g.Spec.MinServing {
		return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Pod: victim, Reason: "WaitingForFloor"}, false
	}
	return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: victim, Reason: "RolloutRetire"}, false
}
