package rust

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// evacuationPoll is how often an evacuation's progress is read.
const evacuationPoll = 15 * time.Second

// plan is the pass's planner: PlanEBS in storage mode EBS, else Plan.
func (r *Reconciler) plan(ctx context.Context, instance *v1alpha2.OpenSearchServerless, groups []Group, revisions Revisions, now time.Time) (Action, error) {
	if !instance.Spec.EBS() {
		return Plan(groups, revisions, now), nil
	}
	lost, err := r.lostDisks(ctx, instance, groups)
	if err != nil {
		return Action{}, err
	}
	return PlanEBS(instance, groups, revisions, now, lost), nil
}

// localCopiesClaims are the instance's local-copy claims in the cache.
func (r *Reconciler) localCopiesClaims(ctx context.Context, instance *v1alpha2.OpenSearchServerless) ([]*corev1.PersistentVolumeClaim, error) {
	var list corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &list, client.InNamespace(instance.Namespace),
		client.MatchingLabels{LabelUID: string(instance.UID), LabelVolume: v1alpha2.LocalCopiesVolumeName}); err != nil {
		return nil, err
	}
	var out []*corev1.PersistentVolumeClaim
	for i := range list.Items {
		if ourLocalCopies(instance, &list.Items[i]) {
			out = append(out, &list.Items[i])
		}
	}
	return out, nil
}

// lostDisks are the claims of wanted slots whose disks Kubernetes reports
// lost: the claim is in phase Lost, or the PersistentVolume it was bound to
// is gone. Nothing else counts: a disk that fails to attach may still hold
// the only copies. Only a slot whose Pod is not Ready is looked at, so a
// healthy instance reads no PersistentVolume.
func (r *Reconciler) lostDisks(ctx context.Context, instance *v1alpha2.OpenSearchServerless, groups []Group) (map[string]bool, error) {
	if !instance.Spec.ReplacesLost() {
		return nil, nil
	}
	claims, err := r.localCopiesClaims(ctx, instance)
	if err != nil {
		return nil, err
	}
	ready := map[string]bool{}
	for _, g := range groups {
		for _, pod := range g.live() {
			if _, ok := readySince(pod); ok {
				ready[pod.Name] = true
			}
		}
	}
	lost := map[string]bool{}
	for _, claim := range claims {
		slotPod := claim.Name[:len(claim.Name)-len("-"+v1alpha2.LocalCopiesVolumeName)]
		if ready[slotPod] || claim.DeletionTimestamp != nil {
			continue
		}
		gone, err := r.claimLost(ctx, claim)
		if err != nil {
			return nil, err
		}
		if gone {
			lost[claim.Name] = true
		}
	}
	return lost, nil
}

// ebsPodToCreate makes the slot's disk exist, then renders its Pod with the
// disk's byte budget.
func (r *Reconciler) ebsPodToCreate(ctx context.Context, instance *v1alpha2.OpenSearchServerless, action Action, revision string) (*corev1.Pod, ctrl.Result, error) {
	if err := r.checkClassNamed(ctx, instance.Spec.Storage.LocalCopies.StorageClassName, "storage.localCopies"); err != nil {
		var notZonal errNotZonal
		if errors.As(err, &notZonal) {
			r.setStalled(instance, "StorageClassNotZonal", notZonal.Error())
			return nil, ctrl.Result{RequeueAfter: time.Minute}, nil
		}
		return nil, ctrl.Result{}, err
	}
	want := localCopiesClaim(instance, action.Role, action.Zone, action.Slot)
	claim, err := r.ensureLocalCopies(ctx, instance, want)
	if err != nil {
		var leaving errClaimLeaving
		if errors.As(err, &leaving) {
			return nil, ctrl.Result{RequeueAfter: progressRequeue}, nil
		}
		return nil, ctrl.Result{}, fmt.Errorf("claim %s of %s slot %d in %s: %w", want.Name, action.Role, action.Slot, action.Zone, err)
	}
	pod := NodePodInSlot(instance, action.Role, action.Zone, revision, action.Slot)
	withLocalCopies(instance, pod, action.Slot, claimCapacity(claim))
	return pod, ctrl.Result{}, nil
}

// ensureLocalCopies makes a slot's disk, takes back one an instance of the
// same name left, or grows one made smaller. A claim being deleted is
// waited for.
func (r *Reconciler) ensureLocalCopies(ctx context.Context, instance *v1alpha2.OpenSearchServerless, want *corev1.PersistentVolumeClaim) (*corev1.PersistentVolumeClaim, error) {
	var have corev1.PersistentVolumeClaim
	err := r.Direct.Get(ctx, client.ObjectKeyFromObject(want), &have)
	if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, want); err != nil {
			return nil, err
		}
		return want, nil
	}
	if err != nil {
		return nil, err
	}
	if have.DeletionTimestamp != nil && isLocalCopies(&have) && have.Labels[LabelInstance] == instance.Name {
		// Released and on its way out: finish letting it go, then the slot
		// waits for a new disk.
		if err := r.deleteClaim(ctx, instance, have.Name); err != nil {
			return nil, err
		}
		return nil, errClaimLeaving{want.Name}
	}
	if !ourLocalCopies(instance, &have) {
		return nil, fmt.Errorf("PersistentVolumeClaim %s exists and is not a local-copy disk of instance %s", want.Name, instance.Name)
	}
	if have.Annotations[AnnotationReleased] != releasedLost && instance.Spec.ReplacesLost() {
		// The slot has no Pod: a lost disk found now, however its last Pod
		// went, is replaced rather than mounted again.
		gone, err := r.claimLost(ctx, &have)
		if err != nil {
			return nil, err
		}
		if gone {
			if err := r.markReleased(ctx, &have, releasedLost); err != nil {
				return nil, err
			}
			r.event(instance, corev1.EventTypeWarning, "DiskLost", fmt.Sprintf("the disk of claim %s is lost; the slot starts on a new disk", have.Name))
		}
	}
	if have.Annotations[AnnotationReleased] == releasedLost {
		// A lost disk is replaced, never mounted again: delete it and wait.
		if err := r.deleteClaim(ctx, instance, have.Name); err != nil {
			return nil, err
		}
		return nil, errClaimLeaving{want.Name}
	}
	patch := client.MergeFrom(have.DeepCopy())
	changed := false
	if have.Labels[LabelUID] != string(instance.UID) {
		// Left by an earlier instance of this name: take it back, so this
		// instance's cache sees it.
		have.Labels[LabelUID] = string(instance.UID)
		changed = true
	}
	if _, released := have.Annotations[AnnotationReleased]; released {
		// A slot wanted again before its released disk was collected keeps
		// the disk.
		delete(have.Annotations, AnnotationReleased)
		changed = true
	}
	wantSize := want.Spec.Resources.Requests[corev1.ResourceStorage]
	if haveSize := have.Spec.Resources.Requests[corev1.ResourceStorage]; haveSize.Cmp(wantSize) < 0 {
		have.Spec.Resources.Requests[corev1.ResourceStorage] = wantSize
		changed = true
	}
	if changed {
		if err := r.Patch(ctx, &have, patch); err != nil {
			return nil, err
		}
	}
	return &have, nil
}

// releaseDisk records on a slot's claim why its disk may go, before the
// slot's Pod is removed for good.
func (r *Reconciler) releaseDisk(ctx context.Context, instance *v1alpha2.OpenSearchServerless, action Action, why string) error {
	if action.Slot == noSlot {
		return nil
	}
	var claim corev1.PersistentVolumeClaim
	key := client.ObjectKey{Namespace: instance.Namespace, Name: SlotClaimName(instance, action.Role, action.Zone, action.Slot, v1alpha2.LocalCopiesVolumeName)}
	if err := r.Direct.Get(ctx, key, &claim); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !ourLocalCopies(instance, &claim) || claim.Annotations[AnnotationReleased] == why {
		return nil
	}
	return r.markReleased(ctx, &claim, why)
}

// markReleased records on a claim why its disk may go.
func (r *Reconciler) markReleased(ctx context.Context, claim *corev1.PersistentVolumeClaim, why string) error {
	patch := client.MergeFrom(claim.DeepCopy())
	if claim.Annotations == nil {
		claim.Annotations = map[string]string{}
	}
	claim.Annotations[AnnotationReleased] = why
	return r.Patch(ctx, claim, patch)
}

// ebsAct carries out mode EBS's actions that are not a plain create or
// delete, and gates the disruptive ones. handled is false when the caller
// goes on with the action itself.
func (r *Reconciler) ebsAct(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod, action *Action, admin *adminCredentials) (handled bool, result ctrl.Result, err error) {
	switch {
	case action.Kind == ActionDelete && action.Reason == reasonRollInPlace:
		if ok, err := r.healthy(ctx, instance, pods, admin, action); !ok || err != nil {
			return true, ctrl.Result{RequeueAfter: progressRequeue}, err
		}
		return false, ctrl.Result{}, nil
	case action.Kind == ActionDelete && action.Reason == reasonEvacuated:
		// The node forgets a drain when it restarts and may hold copies
		// again: ask once more, in this pass, before its disk is released.
		if state, err := r.Node.Drain(ctx, podURL(action.Pod), admin, false); err != nil || !state.Drained {
			if err := r.annotatePod(ctx, action.Pod, AnnotationEvacuation, evacuationRequested); err != nil {
				return true, ctrl.Result{}, err
			}
			*action = Action{Kind: ActionEvacuate, Role: action.Role, Zone: action.Zone, Pod: action.Pod, Slot: action.Slot, Reason: "LeavingNode"}
			return true, ctrl.Result{RequeueAfter: progressRequeue}, nil
		}
		return false, ctrl.Result{}, r.releaseDisk(ctx, instance, *action, releasedDrained)
	case action.Kind == ActionDelete && action.Reason == reasonAbandoned:
		return false, ctrl.Result{}, r.releaseDisk(ctx, instance, *action, releasedAbandoned)
	case action.Kind == ActionEvacuate:
		result, err := r.evacuate(ctx, instance, pods, action, admin)
		return true, result, err
	case action.Kind == ActionReplaceDisk:
		result, err := r.replaceDisk(ctx, instance, *action)
		return true, result, err
	}
	return false, ctrl.Result{}, nil
}

// healthy is whether the cluster is green, so a node may be taken away: a
// yellow cluster has a shard short of its copies or a writer whose quorum
// log peers share a zone. A cluster that cannot be asked is not healthy.
func (r *Reconciler) healthy(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod, admin *adminCredentials, action *Action) (bool, error) {
	var ready []*corev1.Pod
	for _, pod := range pods {
		if _, ok := readySince(pod); ok && pod.Status.PodIP != "" {
			ready = append(ready, pod)
		}
	}
	if len(ready) == 0 {
		*action = Action{Kind: ActionWait, Role: action.Role, Zone: action.Zone, Reason: "WaitingForHealth"}
		return false, nil
	}
	sort.Slice(ready, func(i, j int) bool { return ready[i].Name < ready[j].Name })
	status, err := r.Node.Health(ctx, podURL(ready[0]), admin)
	if err != nil || status != "green" {
		if err != nil {
			status = err.Error()
		}
		log.FromContext(ctx).Info("the cluster is not green, so no node is taken away", "health", status)
		*action = Action{Kind: ActionWait, Role: action.Role, Zone: action.Zone, Reason: "WaitingForHealth"}
		return false, nil
	}
	return true, nil
}

// evacuate starts or follows a leaving node's evacuation. The Pod is
// marked before the node is asked, so a later pass follows this node and
// never picks a second; drained is recorded on the Pod once the node says
// so, and only then is it removed.
func (r *Reconciler) evacuate(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod, action *Action, admin *adminCredentials) (ctrl.Result, error) {
	pod := action.Pod
	if pod.Annotations[AnnotationEvacuation] == "" {
		if ok, err := r.healthy(ctx, instance, pods, admin, action); !ok || err != nil {
			return ctrl.Result{RequeueAfter: progressRequeue}, err
		}
		if err := r.annotatePod(ctx, pod, AnnotationEvacuation, evacuationRequested); err != nil {
			return ctrl.Result{}, err
		}
		r.event(instance, corev1.EventTypeNormal, "Evacuating", fmt.Sprintf("evacuating %s Pod %s in %s before removing it", action.Role, pod.Name, action.Zone))
	}
	url := podURL(pod)
	if url == "" {
		r.setCondition(instance, ConditionEvacuation, metav1.ConditionTrue, "EvacuationBlocked", fmt.Sprintf("Pod %s has no IP to ask; annotate it %s=true to remove it without evacuating", pod.Name, AnnotationAbandon))
		return ctrl.Result{RequeueAfter: evacuationPoll}, nil
	}
	state, err := r.Node.Drain(ctx, url, admin, true)
	if err != nil {
		r.setCondition(instance, ConditionEvacuation, metav1.ConditionTrue, "EvacuationBlocked", fmt.Sprintf("Pod %s: %v; annotate it %s=true to remove it without evacuating", pod.Name, err, AnnotationAbandon))
		return ctrl.Result{RequeueAfter: evacuationPoll}, nil
	}
	if !state.Drained {
		msg := fmt.Sprintf("Pod %s is copying what it holds to the other nodes", pod.Name)
		if waiting := state.WaitingFor(); waiting != "" {
			msg += "; waiting: " + waiting
		}
		r.setCondition(instance, ConditionEvacuation, metav1.ConditionTrue, "Evacuating", msg)
		return ctrl.Result{RequeueAfter: evacuationPoll}, nil
	}
	if err := r.annotatePod(ctx, pod, AnnotationEvacuation, evacuationDrained); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: progressRequeue}, nil
}

// replaceDisk retires a slot whose disk is lost: it marks the claim
// released, removes the slot's Pod, then the claim; the slot's next Pod
// starts on a new disk under the same node name and copies back what it is
// missing. The verdict comes from the cache, so the claim is read again and
// must still be lost; the claim deleted is that one, by UID.
func (r *Reconciler) replaceDisk(ctx context.Context, instance *v1alpha2.OpenSearchServerless, action Action) (ctrl.Result, error) {
	name := SlotClaimName(instance, action.Role, action.Zone, action.Slot, v1alpha2.LocalCopiesVolumeName)
	var claim corev1.PersistentVolumeClaim
	if err := r.Direct.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, &claim); err != nil {
		return ctrl.Result{RequeueAfter: progressRequeue}, client.IgnoreNotFound(err)
	}
	if !ourLocalCopies(instance, &claim) {
		return ctrl.Result{RequeueAfter: progressRequeue}, nil
	}
	if claim.DeletionTimestamp != nil {
		// Deleted by an earlier pass that did not get to its finalizer.
		return ctrl.Result{RequeueAfter: progressRequeue}, r.deleteClaim(ctx, instance, name)
	}
	if claim.Annotations[AnnotationReleased] != releasedLost {
		lost, err := r.claimLost(ctx, &claim)
		if err != nil || !lost {
			return ctrl.Result{RequeueAfter: progressRequeue}, err
		}
		if err := r.releaseDisk(ctx, instance, action, releasedLost); err != nil {
			return ctrl.Result{}, err
		}
	}
	if pod := action.Pod; pod != nil {
		if pod.DeletionTimestamp == nil {
			uid := pod.UID
			if err := r.Delete(ctx, pod, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			r.event(instance, corev1.EventTypeWarning, "DiskLost", fmt.Sprintf("the disk of %s is lost; its Pod is removed and the slot restarts on a new disk", pod.Name))
		}
		return ctrl.Result{RequeueAfter: progressRequeue}, nil
	}
	return ctrl.Result{RequeueAfter: progressRequeue}, r.deleteClaim(ctx, instance, name)
}

// claimLost is whether a claim's disk is lost: the claim is in phase Lost,
// or the PersistentVolume it is bound to is gone.
func (r *Reconciler) claimLost(ctx context.Context, claim *corev1.PersistentVolumeClaim) (bool, error) {
	if claim.Status.Phase == corev1.ClaimLost {
		return true, nil
	}
	if claim.Status.Phase != corev1.ClaimBound || claim.Spec.VolumeName == "" {
		return false, nil
	}
	var pv corev1.PersistentVolume
	err := r.Direct.Get(ctx, client.ObjectKey{Name: claim.Spec.VolumeName}, &pv)
	switch {
	case apierrors.IsNotFound(err):
		return true, nil
	case apierrors.IsForbidden(err):
		return false, nil
	}
	return false, err
}

// collectLocalCopies deletes released local-copy claims no Pod mounts and
// no wanted slot names, and a lost one once its Pod is gone.
func (r *Reconciler) collectLocalCopies(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod) error {
	claims, err := r.localCopiesClaims(ctx, instance)
	if err != nil {
		return err
	}
	mounted := map[string]bool{}
	for _, pod := range pods {
		for _, v := range pod.Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				mounted[v.PersistentVolumeClaim.ClaimName] = true
			}
		}
	}
	for _, claim := range claims {
		why := claim.Annotations[AnnotationReleased]
		if why == "" || mounted[claim.Name] {
			continue
		}
		if why != releasedLost && claim.DeletionTimestamp == nil && slotWanted(instance, claim) {
			continue
		}
		if err := r.deleteClaim(ctx, instance, claim.Name); err != nil {
			return err
		}
	}
	return nil
}

// slotWanted is whether a claim's slot is one of its pool's in the spec.
func slotWanted(instance *v1alpha2.OpenSearchServerless, claim *corev1.PersistentVolumeClaim) bool {
	zone, ok := instance.Spec.Pool(claim.Labels[LabelRole]).Zone(claim.Labels[LabelZone])
	if !ok {
		return false
	}
	var slot int
	if _, err := fmt.Sscanf(claim.Labels[LabelSlot], "%d", &slot); err != nil {
		return false
	}
	return slot < int(zone.Replicas)
}

// deleteClaim deletes a released local-copy claim. It is deleted first,
// from a fresh read and only at that read's version, so a claim taken back
// in between is never let go; the finalizer goes after, also when a
// previous pass deleted it and failed to remove the finalizer.
func (r *Reconciler) deleteClaim(ctx context.Context, instance *v1alpha2.OpenSearchServerless, name string) error {
	var claim corev1.PersistentVolumeClaim
	if err := r.Direct.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, &claim); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !ourLocalCopies(instance, &claim) || claim.Annotations[AnnotationReleased] == "" {
		return nil
	}
	if claim.DeletionTimestamp == nil {
		uid, version := claim.UID, claim.ResourceVersion
		if err := r.Delete(ctx, &claim, client.Preconditions{UID: &uid, ResourceVersion: &version}); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		r.event(instance, corev1.EventTypeNormal, "DeletedVolume", fmt.Sprintf("deleted local-copy claim %s (%s)", name, claim.Annotations[AnnotationReleased]))
		if err := r.Direct.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, &claim); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	// Other finalizers (volume protection) change beside ours: on a
	// conflict, read again and retry.
	for attempt := 0; ; attempt++ {
		patch := client.MergeFromWithOptions(claim.DeepCopy(), client.MergeFromWithOptimisticLock{})
		var kept []string
		for _, f := range claim.Finalizers {
			if f != localCopiesFinalizer {
				kept = append(kept, f)
			}
		}
		claim.Finalizers = kept
		err := r.Patch(ctx, &claim, patch)
		if err == nil || apierrors.IsNotFound(err) {
			return nil
		}
		if !apierrors.IsConflict(err) || attempt == 2 {
			return err
		}
		if err := r.Direct.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, &claim); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
}

// annotatePod sets one annotation on a Pod.
func (r *Reconciler) annotatePod(ctx context.Context, pod *corev1.Pod, key, value string) error {
	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[key] = value
	return r.Patch(ctx, pod, patch)
}

// Mode EBS's conditions.
const (
	// ConditionStorage reports whether ebs indices may be created.
	ConditionStorage = "StorageReady"
	// ConditionEvacuation reports a node leaving for good: True while one
	// copies what it holds to the others or is blocked doing so.
	ConditionEvacuation = "Evacuation"
)

// storageCondition sets ConditionStorage from the persisted mode, and
// ConditionEvacuation to idle while no Pod is marked leaving.
func (r *Reconciler) storageCondition(instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod) {
	if !instance.Spec.EBS() {
		return
	}
	leaving := false
	for _, pod := range pods {
		if pod.DeletionTimestamp == nil && pod.Annotations[AnnotationEvacuation] != "" {
			leaving = true
		}
	}
	if !leaving {
		// While a node is marked leaving, the evacuation's last word stands
		// on passes that do not ask it.
		r.setCondition(instance, ConditionEvacuation, metav1.ConditionFalse, "Idle", "no node is leaving")
	}
	switch s := instance.Status.Storage; {
	case s != nil && s.Enabled:
		r.setCondition(instance, ConditionStorage, metav1.ConditionTrue, "Enabled", "every node keeps a local-copy disk; ebs indices may be created")
	case s != nil && s.Mode == v1alpha2.StorageEBS:
		r.setCondition(instance, ConditionStorage, metav1.ConditionFalse, "RollingOntoEBS", "the mode's settings are persisted; the Pods roll once onto them, then serverless.storage.ebs.enabled is set")
	default:
		r.setCondition(instance, ConditionStorage, metav1.ConditionFalse, "PersistingSettings", "waiting to persist the mode's cluster settings through a ready ingest Pod")
	}
}
