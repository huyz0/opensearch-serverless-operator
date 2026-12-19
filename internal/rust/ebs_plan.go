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
)

// PlanEBS chooses the next change in storage mode EBS, where each Pod is a
// slot whose node name and disk outlive it. In order:
//
//   - remove a Pod that finished;
//   - replace a disk reported lost, one slot at a time;
//   - start the Pod of a wanted slot that has none, once the slot's previous
//     Pod object is gone, so a slot's disk is never mounted by two Pods and a
//     slot never takes another's name;
//   - remove an abandoned Pod of a slot no longer wanted;
//   - then, one disruption at a time across the whole instance: wait while a
//     Pod is stopping or not yet settled; go on with the evacuation under
//     way; roll an outdated Pod in place (ingest first, lowest slot first),
//     keeping each zone's floor; and evacuate, then remove, the highest slot
//     no longer wanted.
//
// A roll never surges and never evacuates: the node comes back under its
// name with its disk. lost marks the claims whose disks are lost; Pods
// that predate the mode (no slot) are rolled away like outdated ones.
func PlanEBS(instance *v1alpha2.OpenSearchServerless, groups []Group, revisions Revisions, now time.Time, lost map[string]bool) Action {
	for _, g := range groups {
		for _, pod := range g.Pods {
			if pod.DeletionTimestamp == nil && (pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded) {
				return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: pod, Slot: podSlot(pod), Reason: "RemoveFinished"}
			}
		}
	}
	for _, g := range groups {
		for slot := 0; slot < int(g.Spec.Replicas); slot++ {
			if name := SlotClaimName(instance, g.Role, g.Zone, slot, v1alpha2.LocalCopiesVolumeName); lost[name] {
				return Action{Kind: ActionReplaceDisk, Role: g.Role, Zone: g.Zone, Pod: g.inSlot(slot), Slot: slot, Reason: "Lost"}
			}
		}
	}
	for _, g := range groups {
		if int32(len(g.live())) >= g.Spec.Replicas {
			continue
		}
		for slot := 0; slot < int(g.Spec.Replicas); slot++ {
			if g.inSlot(slot) == nil {
				return Action{Kind: ActionCreate, Role: g.Role, Zone: g.Zone, Slot: slot, Reason: "BelowReplicas"}
			}
		}
	}
	for _, g := range groups {
		for _, pod := range g.live() {
			if !g.wanted(pod) && pod.Annotations[AnnotationAbandon] == "true" {
				return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: pod, Slot: podSlot(pod), Reason: reasonAbandoned}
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
			if v := pod.Annotations[AnnotationEvacuation]; v != "" && !g.wanted(pod) {
				if v == evacuationDrained {
					return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: pod, Slot: podSlot(pod), Reason: reasonEvacuated}
				}
				return Action{Kind: ActionEvacuate, Role: g.Role, Zone: g.Zone, Pod: pod, Slot: podSlot(pod), Reason: "LeavingNode"}
			}
		}
	}
	for _, g := range groups {
		for _, pod := range g.live() {
			if !g.settled(pod, now) {
				if unschedulable(pod) {
					return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Pod: pod, Reason: "WaitingForSchedule"}
				}
				return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Pod: pod, Reason: "WaitingForPodToSettle"}
			}
		}
	}
	for _, g := range groups {
		var victim *corev1.Pod
		for _, pod := range g.live() {
			if !g.wanted(pod) || pod.Labels[LabelRevision] == revisions[g.Role] {
				continue
			}
			if victim == nil || podSlot(pod) < podSlot(victim) {
				victim = pod
			}
		}
		if victim == nil {
			continue
		}
		if g.settledExcept(victim, now) < g.Spec.MinServing {
			return Action{Kind: ActionWait, Role: g.Role, Zone: g.Zone, Pod: victim, Reason: "WaitingForFloor"}
		}
		return Action{Kind: ActionDelete, Role: g.Role, Zone: g.Zone, Pod: victim, Slot: podSlot(victim), Reason: reasonRollInPlace}
	}
	var leaving *corev1.Pod
	var from Group
	for _, g := range groups {
		for _, pod := range g.live() {
			if g.wanted(pod) {
				continue
			}
			if leaving == nil || podSlot(pod) > podSlot(leaving) {
				leaving, from = pod, g
			}
		}
	}
	if leaving != nil {
		return Action{Kind: ActionEvacuate, Role: from.Role, Zone: from.Zone, Pod: leaving, Slot: podSlot(leaving), Reason: "LeavingNode"}
	}
	return Action{Kind: ActionNone}
}

// inSlot is the Pod object of a slot, stopping or not, or nil.
func (g Group) inSlot(slot int) *corev1.Pod {
	for _, pod := range g.Pods {
		if podSlot(pod) == slot {
			return pod
		}
	}
	return nil
}

// wanted is whether a Pod runs in one of the group's slots: a Pod past the
// replicas, or one from before mode EBS, which has no slot, is not.
func (g Group) wanted(pod *corev1.Pod) bool {
	s := podSlot(pod)
	return s != noSlot && s < int(g.Spec.Replicas)
}
