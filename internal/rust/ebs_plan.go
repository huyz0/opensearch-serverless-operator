package rust

import (
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// Mode EBS's extra actions.
const (
	// ActionEvacuate asks a node leaving for good to copy what it holds to
	// the others, or checks how far it is.
	ActionEvacuate ActionKind = "Evacuate"
	// ActionReplaceDisk retires a slot whose disk Kubernetes reports lost.
	ActionReplaceDisk ActionKind = "ReplaceDisk"
)

// Reasons the EBS planner removes a Pod. Only these take a node away for
// good, so their slot's claim is released first.
const (
	reasonEvacuated   = "ScaleDownEvacuated"
	reasonAbandoned   = "ScaleDownAbandoned"
	reasonRollInPlace = "RolloutInPlace"
	// reasonRollNotReady restarts an outdated Pod unready past stuckAfter:
	// it serves nothing, so neither the floor nor the health gate holds it.
	reasonRollNotReady = "RolloutNotReady"
)

// PlanEBS chooses the next change in storage mode EBS, where each Pod is a
// slot whose node name and disk outlive it. A Pod's slot is read from its
// name. In order:
//
//   - remove a Pod that finished;
//   - start the Pod of a wanted slot that has none, once the slot's previous
//     Pod object is gone, so a slot's disk is never mounted by two Pods and a
//     slot never takes another's name;
//   - remove an abandoned Pod of a slot no longer wanted;
//   - then, one disruption at a time across the whole instance: wait while a
//     Pod is stopping; go on with the evacuation under way; replace a disk
//     reported lost while no other Pod is starting; restart an outdated Pod
//     unready past stuckAfter, which serves nothing, while no other Pod is
//     starting; wait while a Pod is not
//     yet settled; roll an outdated Pod in place (ingest first, lowest slot
//     first), keeping each zone's floor; and evacuate, then remove, the
//     highest slot no longer wanted.
//
// A roll never surges and never evacuates: the node comes back under its
// name with its disk. A wanted Pod still marked for evacuation, as after a
// scale-in undone, is rolled like an outdated one: its restart ends the
// node's drain. lost marks the claims whose disks are lost. Pods that
// predate the mode (no slot) count toward their zone's replicas and are
// evacuated and removed one at a time; a slot starts first whenever the
// zone would otherwise serve fewer than its replicas.
func PlanEBS(instance *v1alpha2.OpenSearchServerless, groups []Group, revisions Revisions, now time.Time, lost map[string]bool) Action {
	slot := func(g Group, pod *corev1.Pod) int { return heldSlot(instance, g.Role, g.Zone, pod) }
	wanted := func(g Group, pod *corev1.Pod) bool {
		s := slot(g, pod)
		return s != noSlot && s < int(g.Spec.Replicas)
	}
	inSlot := func(g Group, s int) *corev1.Pod {
		for _, pod := range g.Pods {
			if slot(g, pod) == s {
				return pod
			}
		}
		return nil
	}
	outdated := func(g Group, pod *corev1.Pod) bool {
		return pod.Labels[LabelRevision] != revisions[g.Role] || pod.Annotations[AnnotationEvacuation] != ""
	}
	act := func(kind ActionKind, g Group, pod *corev1.Pod, reason string) Action {
		a := Action{Kind: kind, Role: g.Role, Zone: g.Zone, Pod: pod, Slot: noSlot, Reason: reason}
		if pod != nil {
			a.Slot = slot(g, pod)
		}
		return a
	}
	for _, g := range groups {
		for _, pod := range g.Pods {
			if pod.DeletionTimestamp == nil && (pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded) {
				return act(ActionDelete, g, pod, "RemoveFinished")
			}
		}
	}
	for _, g := range groups {
		// Leaving Pods do not count: a wanted slot is started again
		// while another node evacuates.
		serving := 0
		for _, pod := range g.live() {
			if wanted(g, pod) || slot(g, pod) == noSlot {
				serving++
			}
		}
		if int32(serving) >= g.Spec.Replicas {
			continue
		}
		for s := 0; s < int(g.Spec.Replicas); s++ {
			if inSlot(g, s) == nil {
				return Action{Kind: ActionCreate, Role: g.Role, Zone: g.Zone, Slot: s, Reason: "BelowReplicas"}
			}
		}
	}
	for _, g := range groups {
		for _, pod := range g.live() {
			if !wanted(g, pod) && pod.Annotations[AnnotationAbandon] == "true" {
				return act(ActionDelete, g, pod, reasonAbandoned)
			}
		}
	}
	for _, g := range groups {
		if g.draining(now) {
			return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Reason: "WaitingForDrain"}
		}
	}
	for _, g := range groups {
		for _, pod := range g.live() {
			if v := pod.Annotations[AnnotationEvacuation]; v != "" && !wanted(g, pod) {
				if v == evacuationDrained {
					return act(ActionDelete, g, pod, reasonEvacuated)
				}
				return act(ActionEvacuate, g, pod, "LeavingNode")
			}
		}
	}
	a, heldBy := replaceLost(instance, groups, now, lost, inSlot)
	if a.Kind == ActionReplaceDisk {
		return a
	}
	for _, g := range groups {
		for _, pod := range g.live() {
			if !wanted(g, pod) || !outdated(g, pod) || notReadyFor(pod, now) < stuckAfter {
				continue
			}
			if othersQuiet(groups, now, func(p *corev1.Pod) bool { return p == pod }) {
				return act(ActionDelete, g, pod, reasonRollNotReady)
			}
		}
	}
	if heldBy != nil {
		return Action{Kind: ActionWait, Role: heldBy.Labels[LabelRole], Zone: podZone(heldBy), Pod: heldBy, Slot: noSlot, Reason: "WaitingToReplaceLostDisk"}
	}
	for _, g := range groups {
		for _, pod := range g.live() {
			if !g.settled(pod, now) {
				if unschedulable(pod) {
					return act(ActionWait, g, pod, "WaitingForSchedule")
				}
				return act(ActionWait, g, pod, "WaitingForPodToSettle")
			}
		}
	}
	for _, g := range groups {
		var victim *corev1.Pod
		for _, pod := range g.live() {
			if !wanted(g, pod) || !outdated(g, pod) {
				continue
			}
			if victim == nil || slot(g, pod) < slot(g, victim) {
				victim = pod
			}
		}
		if victim == nil {
			continue
		}
		if g.settledExcept(victim, now) < g.Spec.MinServing {
			return act(ActionWait, g, victim, "WaitingForFloor")
		}
		return act(ActionDelete, g, victim, reasonRollInPlace)
	}
	var leaving *corev1.Pod
	var from Group
	for _, g := range groups {
		for _, pod := range g.live() {
			if wanted(g, pod) {
				continue
			}
			if leaving == nil || slot(g, pod) > slot(from, leaving) {
				leaving, from = pod, g
			}
		}
	}
	if leaving != nil {
		// A drained node takes no new quorum log epochs, so a zone left
		// below its replicas, as with the only node of a zone predating
		// the mode, would hold the writes that need a peer there: its slot
		// starts first.
		serving := 0
		for _, pod := range from.live() {
			if pod != leaving && (wanted(from, pod) || slot(from, pod) == noSlot) {
				serving++
			}
		}
		if int32(serving) < from.Spec.Replicas {
			for s := 0; s < int(from.Spec.Replicas); s++ {
				if inSlot(from, s) == nil {
					return Action{Kind: ActionCreate, Role: from.Role, Zone: from.Zone, Slot: s, Reason: "BeforeLeaving"}
				}
			}
		}
		return act(ActionEvacuate, from, leaving, "LeavingNode")
	}
	return Action{Kind: ActionNone}
}

// replaceLost picks a wanted slot whose disk is lost while no other Pod is
// starting, so disks are replaced one slot at a time and never while a
// replaced slot's new Pod starts. Pods of other lost slots, Pods stuck
// unready past stuckAfter, and Pods the scheduler has found no node for
// since unplacedAfter do not hold it: two disks lost at once are replaced in
// turn, and a Pod that cannot run, as in a zone whose nodes are cordoned,
// does not hold a disk already gone for the full stuckAfter. A Pod waiting
// shorter, as for a node an autoscaler brings up, still holds it. When a
// lost disk waits, the Pod it waits on is returned.
func replaceLost(instance *v1alpha2.OpenSearchServerless, groups []Group, now time.Time, lost map[string]bool, inSlot func(Group, int) *corev1.Pod) (Action, *corev1.Pod) {
	if len(lost) == 0 {
		return Action{}, nil
	}
	lostPods := map[*corev1.Pod]bool{}
	for _, g := range groups {
		for s := 0; s < int(g.Spec.Replicas); s++ {
			if pod := inSlot(g, s); pod != nil && lost[SlotClaimName(instance, g.Role, g.Zone, s, v1alpha2.LocalCopiesVolumeName)] {
				lostPods[pod] = true
			}
		}
	}
	if pod := starting(groups, now, func(p *corev1.Pod) bool { return lostPods[p] || unschedulableFor(p, now) >= unplacedAfter }); pod != nil {
		return Action{}, pod
	}
	for _, g := range groups {
		for s := 0; s < int(g.Spec.Replicas); s++ {
			if lost[SlotClaimName(instance, g.Role, g.Zone, s, v1alpha2.LocalCopiesVolumeName)] {
				return Action{Kind: ActionReplaceDisk, Role: g.Role, Zone: g.Zone, Pod: inSlot(g, s), Slot: s, Reason: "Lost"}, nil
			}
		}
	}
	return Action{}, nil
}

// unplacedAfter is how long a Pod may wait for a node before it no longer
// holds a lost disk's replacement: past the few minutes an autoscaler takes
// to bring a node up.
const unplacedAfter = 5 * time.Minute

// unschedulableFor is how long the scheduler has found no node for the Pod,
// or 0.
func unschedulableFor(pod *corev1.Pod, now time.Time) time.Duration {
	if c := unscheduledBecause(pod); c != nil {
		return now.Sub(c.LastTransitionTime.Time)
	}
	return 0
}

// stuckAfter is how long a Pod may stay unready before it counts as stuck
// rather than starting: a stuck Pod no longer holds the restart of another
// unready Pod or a disk replacement, and an outdated one is restarted.
const stuckAfter = 10 * time.Minute

// notReadyFor is how long a Pod has not been Ready: 0 while Ready, else
// since its Ready condition turned, or since it was made.
func notReadyFor(pod *corev1.Pod, now time.Time) time.Duration {
	if _, ok := readySince(pod); ok {
		return 0
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return now.Sub(c.LastTransitionTime.Time)
		}
	}
	return now.Sub(pod.CreationTimestamp.Time)
}

// othersQuiet is whether no live Pod but those skip names is starting: not yet
// settled, and not stuck unready past stuckAfter.
func othersQuiet(groups []Group, now time.Time, skip func(*corev1.Pod) bool) bool {
	return starting(groups, now, skip) == nil
}

// starting is the first live Pod, other than those skip names, that is not
// yet settled and not stuck unready past stuckAfter, or nil.
func starting(groups []Group, now time.Time, skip func(*corev1.Pod) bool) *corev1.Pod {
	for _, g := range groups {
		for _, pod := range g.live() {
			if !skip(pod) && !g.settled(pod, now) && notReadyFor(pod, now) < stuckAfter {
				return pod
			}
		}
	}
	return nil
}
