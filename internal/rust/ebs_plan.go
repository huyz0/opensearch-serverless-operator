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
	// reasonRollNotReady restarts an outdated Pod that is not Ready: it
	// serves nothing, so neither the floor nor the health gate holds it.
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
//     reported lost while every other Pod is settled; restart an outdated
//     Pod that is not Ready, which serves nothing; wait while a Pod is not
//     yet settled; roll an outdated Pod in place (ingest first, lowest slot
//     first), keeping each zone's floor; and evacuate, then remove, the
//     highest slot no longer wanted.
//
// A roll never surges and never evacuates: the node comes back under its
// name with its disk. A wanted Pod still marked for evacuation, as after a
// scale-in undone, is rolled like an outdated one: its restart ends the
// node's drain. lost marks the claims whose disks are lost. Pods that
// predate the mode (no slot) count toward their zone's replicas and are
// evacuated and removed one at a time, each making room for a slot.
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
	if a, ok := replaceLost(instance, groups, now, lost, inSlot); ok {
		return a
	}
	for _, g := range groups {
		for _, pod := range g.live() {
			if _, ready := readySince(pod); !ready && wanted(g, pod) && outdated(g, pod) {
				return act(ActionDelete, g, pod, reasonRollNotReady)
			}
		}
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
		return act(ActionEvacuate, from, leaving, "LeavingNode")
	}
	return Action{Kind: ActionNone}
}

// replaceLost picks a wanted slot whose disk is lost, while every other Pod
// is settled, so disks are replaced one slot at a time and never while a
// replaced slot's new Pod is still starting.
func replaceLost(instance *v1alpha2.OpenSearchServerless, groups []Group, now time.Time, lost map[string]bool, inSlot func(Group, int) *corev1.Pod) (Action, bool) {
	if len(lost) == 0 {
		return Action{}, false
	}
	for _, g := range groups {
		for s := 0; s < int(g.Spec.Replicas); s++ {
			if !lost[SlotClaimName(instance, g.Role, g.Zone, s, v1alpha2.LocalCopiesVolumeName)] {
				continue
			}
			pod := inSlot(g, s)
			for _, other := range groups {
				for _, p := range other.Pods {
					if p != pod && (p.DeletionTimestamp != nil || !other.settled(p, now)) {
						return Action{}, false
					}
				}
			}
			return Action{Kind: ActionReplaceDisk, Role: g.Role, Zone: g.Zone, Pod: pod, Slot: s, Reason: "Lost"}, true
		}
	}
	return Action{}, false
}
