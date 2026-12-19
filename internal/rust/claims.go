package rust

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// defaultClassAnnotation marks a cluster's default StorageClass.
const defaultClassAnnotation = "storageclass.kubernetes.io/is-default-class"

// errNotZonal is a storage class that may make a Pod's disk in another zone.
type errNotZonal struct{ message string }

func (e errNotZonal) Error() string { return e.message }

// checkStorageClass makes sure a pool's page cache class makes each disk
// where its Pod runs: its volumeBindingMode must be WaitForFirstConsumer, or
// an Immediate class may provision the disk in another zone than the Pod's,
// which then never schedules. It reads the class directly, only before a
// Pod is created. Without read access to StorageClasses (the ClusterRole
// in config/rust is not applied) it cannot tell and lets the create go on.
func (r *Reconciler) checkStorageClass(ctx context.Context, pool *v1alpha2.Pool) error {
	if pool.VolumeType() == v1alpha2.PageCacheEmptyDir {
		return nil
	}
	return r.checkClassNamed(ctx, pool.StorageClassName(), "pageCache.volume")
}

// checkClassNamed checks the class a field names, or the cluster's default
// class, the way checkStorageClass describes.
func (r *Reconciler) checkClassNamed(ctx context.Context, name *string, field string) error {
	var class *storagev1.StorageClass
	if name != nil {
		var have storagev1.StorageClass
		err := r.Direct.Get(ctx, client.ObjectKey{Name: *name}, &have)
		if apierrors.IsForbidden(err) {
			return nil
		}
		if apierrors.IsNotFound(err) {
			return errNotZonal{fmt.Sprintf("StorageClass %s does not exist", *name)}
		}
		if err != nil {
			return err
		}
		class = &have
	} else {
		var list storagev1.StorageClassList
		err := r.Direct.List(ctx, &list)
		if apierrors.IsForbidden(err) {
			return nil
		}
		if err != nil {
			return err
		}
		// With several defaults, Kubernetes takes the newest.
		for i := range list.Items {
			c := &list.Items[i]
			if c.Annotations[defaultClassAnnotation] == "true" && (class == nil || class.CreationTimestamp.Before(&c.CreationTimestamp)) {
				class = c
			}
		}
		if class == nil {
			return errNotZonal{field + " names no storageClassName and the cluster has no default StorageClass"}
		}
	}
	if class.VolumeBindingMode == nil || *class.VolumeBindingMode != storagev1.VolumeBindingWaitForFirstConsumer {
		return errNotZonal{fmt.Sprintf("StorageClass %s binds volumes Immediately, so a disk may be made in another zone than its Pod; use a class with volumeBindingMode: WaitForFirstConsumer", class.Name)}
	}
	return nil
}

// ensureClaim makes the slot's claim, or grows one made for a smaller
// tier. A claim still being deleted is waited for: its disk is about to go.
// A claim of another class or access mode, which a pool switched away and
// back left behind, is deleted and made again. A Pod is not given a grown
// claim before its controller expansion is done (the file system part is
// done when the Pod mounts it), or its tier could outgrow its disk.
func (r *Reconciler) ensureClaim(ctx context.Context, want *corev1.PersistentVolumeClaim) error {
	var have corev1.PersistentVolumeClaim
	err := r.Direct.Get(ctx, client.ObjectKeyFromObject(want), &have)
	if apierrors.IsNotFound(err) {
		return r.Create(ctx, want)
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(&have, ownerObject(want)) {
		return fmt.Errorf("PersistentVolumeClaim %s exists and is not this instance's", want.Name)
	}
	if have.DeletionTimestamp != nil {
		return errClaimLeaving{want.Name}
	}
	if !sameKind(&have, want) {
		uid := have.UID
		if err := r.Delete(ctx, &have, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		r.event(ownerInstance(want), corev1.EventTypeNormal, "DeletedVolume", fmt.Sprintf("deleted page cache claim %s: its class or access mode is not the pool's", have.Name))
		return errClaimLeaving{want.Name}
	}
	wantSize := want.Spec.Resources.Requests[corev1.ResourceStorage]
	haveSize := have.Spec.Resources.Requests[corev1.ResourceStorage]
	if haveSize.Cmp(wantSize) < 0 {
		patch := client.MergeFrom(have.DeepCopy())
		have.Spec.Resources.Requests[corev1.ResourceStorage] = wantSize
		if err := r.Patch(ctx, &have, patch); err != nil {
			if apierrors.IsInvalid(err) || apierrors.IsForbidden(err) {
				return errVolume{fmt.Sprintf("cannot grow PersistentVolumeClaim %s to %s (does its StorageClass allow volume expansion?): %v", want.Name, wantSize.String(), err)}
			}
			return err
		}
		return errGrowing{want.Name}
	}
	capacity, known := have.Status.Capacity[corev1.ResourceStorage]
	if have.Status.Phase == corev1.ClaimBound && known && capacity.Cmp(wantSize) < 0 && !fileSystemResizePending(&have) {
		return errGrowing{want.Name}
	}
	return nil
}

// sameKind is whether a claim has the class and access modes wanted; an
// unset class wanted is the default, whichever class that bound.
func sameKind(have, want *corev1.PersistentVolumeClaim) bool {
	if w := want.Spec.StorageClassName; w != nil && (have.Spec.StorageClassName == nil || *have.Spec.StorageClassName != *w) {
		return false
	}
	if len(have.Spec.AccessModes) != len(want.Spec.AccessModes) {
		return false
	}
	for i := range want.Spec.AccessModes {
		if have.Spec.AccessModes[i] != want.Spec.AccessModes[i] {
			return false
		}
	}
	return true
}

// fileSystemResizePending is whether a claim's disk has grown and only its
// file system waits, for the next mount.
func fileSystemResizePending(claim *corev1.PersistentVolumeClaim) bool {
	for _, c := range claim.Status.Conditions {
		if c.Type == corev1.PersistentVolumeClaimFileSystemResizePending && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// errVolume is a claim the operator cannot make fit the spec.
type errVolume struct{ message string }

func (e errVolume) Error() string { return e.message }

// errGrowing is a claim whose disk is still being grown.
type errGrowing struct{ name string }

func (e errGrowing) Error() string {
	return fmt.Sprintf("PersistentVolumeClaim %s is being grown", e.name)
}

// errClaimLeaving is a slot whose claim is still being deleted.
type errClaimLeaving struct{ name string }

func (e errClaimLeaving) Error() string {
	return fmt.Sprintf("PersistentVolumeClaim %s is being deleted", e.name)
}

// ownerObject is a stand-in carrying the claim's controller UID, for
// IsControlledBy.
func ownerObject(o metav1.Object) metav1.Object {
	owner := metav1.GetControllerOf(o)
	stand := &metav1.ObjectMeta{}
	if owner != nil {
		stand.UID = owner.UID
	}
	return stand
}

// ownerInstance is the instance an object was rendered for, enough to
// record an event on.
func ownerInstance(o metav1.Object) *v1alpha2.OpenSearchServerless {
	instance := &v1alpha2.OpenSearchServerless{}
	instance.Namespace = o.GetNamespace()
	if owner := metav1.GetControllerOf(o); owner != nil {
		instance.Name, instance.UID = owner.Name, owner.UID
	}
	return instance
}

// podToCreate is the Pod a create action makes. For a Persistent page cache
// it takes the group's lowest free slot and makes sure the slot's claim
// exists first; for any claimed volume it checks the StorageClass makes
// zonal disks. With no Pod, the pass ends with the result and error given.
func (r *Reconciler) podToCreate(ctx context.Context, instance *v1alpha2.OpenSearchServerless, groups []Group, action Action, revision string) (*corev1.Pod, ctrl.Result, error) {
	pool := instance.Spec.Pool(action.Role)
	if err := r.checkStorageClass(ctx, pool); err != nil {
		var notZonal errNotZonal
		if errors.As(err, &notZonal) {
			r.setStalled(instance, "StorageClassNotZonal", notZonal.Error())
			return nil, ctrl.Result{RequeueAfter: time.Minute}, nil
		}
		return nil, ctrl.Result{}, err
	}
	if len(SlotClaims(instance, action.Role, action.Zone, 0)) == 0 {
		return NodePod(instance, action.Role, action.Zone, revision), ctrl.Result{}, nil
	}
	var pods []*corev1.Pod
	for _, group := range groups {
		if group.Role == action.Role && group.Zone == action.Zone {
			pods = group.Pods
		}
	}
	slot := freeSlot(instance, action.Role, action.Zone, pods)
	for _, claim := range SlotClaims(instance, action.Role, action.Zone, slot) {
		if err := r.ensureClaim(ctx, claim); err != nil {
			var leaving errClaimLeaving
			var growing errGrowing
			var volume errVolume
			switch {
			case errors.As(err, &leaving):
				return nil, ctrl.Result{RequeueAfter: progressRequeue}, nil
			case errors.As(err, &growing):
				r.setCondition(instance, ConditionProgressing, metav1.ConditionTrue, "WaitingForVolumeExpansion", growing.Error())
				return nil, ctrl.Result{RequeueAfter: progressRequeue}, nil
			case errors.As(err, &volume):
				r.setStalled(instance, "VolumeExpansionFailed", volume.Error())
				return nil, ctrl.Result{RequeueAfter: time.Minute}, nil
			}
			return nil, ctrl.Result{}, fmt.Errorf("claim %s of %s slot %d in %s: %w", claim.Name, action.Role, slot, action.Zone, err)
		}
	}
	return NodePodInSlot(instance, action.Role, action.Zone, revision, slot), ctrl.Result{}, nil
}

// collectClaims deletes the instance's slot claims no Pod holds and none
// will (surplusClaims).
func (r *Reconciler) collectClaims(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod) error {
	var list corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &list, client.InNamespace(instance.Namespace), client.MatchingLabels{LabelUID: string(instance.UID)}); err != nil {
		return err
	}
	var claims []*corev1.PersistentVolumeClaim
	for i := range list.Items {
		if metav1.IsControlledBy(&list.Items[i], instance) {
			claims = append(claims, &list.Items[i])
		}
	}
	if len(surplusClaims(instance, claims, pods)) == 0 {
		return nil
	}
	// The cache may not show a Pod just created in an overflow slot yet:
	// decide from a direct read, as a Pod change does.
	pods, err := r.listPods(ctx, r.Direct, instance)
	if err != nil {
		return err
	}
	for _, claim := range surplusClaims(instance, claims, pods) {
		uid := claim.UID
		if err := r.Delete(ctx, claim, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		r.event(instance, corev1.EventTypeNormal, "DeletedVolume", fmt.Sprintf("deleted page cache claim %s", claim.Name))
	}
	return nil
}

// strandedAfter is how long a slot's Pod may wait unschedulable on its
// claim's disk before the slot lets the disk go.
const strandedAfter = 2 * time.Minute

// stranded is whether a Pod has waited strandedAfter unschedulable because
// its volumes are bound to a Kubernetes node it cannot run on, such as a
// local disk of a node that was removed.
func stranded(pod *corev1.Pod, now time.Time) bool {
	if pod.DeletionTimestamp != nil || pod.Spec.NodeName != "" {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable &&
			strings.Contains(c.Message, "volume node affinity conflict") && now.Sub(c.LastTransitionTime.Time) >= strandedAfter {
			return true
		}
	}
	return false
}

// releaseStranded lets go of the disks that keep a slot's Pod from ever
// scheduling: the slot's claims are deleted, then its Pod, and the slot is
// made again with new disks. The disk is a cache, so only its warmth is
// lost; without this the slot would wait for someone to delete the claim.
func (r *Reconciler) releaseStranded(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod, now time.Time) error {
	if instance.Spec.EBS() {
		// In mode EBS the disk holds data: a lost disk is replaced only
		// when it is gone (replaceDisk), never because its zone has no node.
		return nil
	}
	for _, pod := range pods {
		if !stranded(pod, now) {
			continue
		}
		role, zone := pod.Labels[LabelRole], pod.Labels[LabelZone]
		slot := heldSlot(instance, role, zone, pod)
		if slot == noSlot {
			continue
		}
		for _, claim := range SlotClaims(instance, role, zone, slot) {
			if err := r.Delete(ctx, claim); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		uid := pod.UID
		if err := r.Delete(ctx, pod, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		r.event(instance, corev1.EventTypeWarning, "ReleasedStrandedVolume", fmt.Sprintf("Pod %s could not schedule on its volume's node; its claims are made again", pod.Name))
	}
	return nil
}
