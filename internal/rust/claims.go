package rust

import (
	"context"
	"errors"
	"fmt"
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
	var class *storagev1.StorageClass
	if name := pool.StorageClassName(); name != nil {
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
		for i := range list.Items {
			if list.Items[i].Annotations[defaultClassAnnotation] == "true" {
				class = &list.Items[i]
				break
			}
		}
		if class == nil {
			return errNotZonal{"pageCache.volume names no storageClassName and the cluster has no default StorageClass"}
		}
	}
	if class.VolumeBindingMode == nil || *class.VolumeBindingMode != storagev1.VolumeBindingWaitForFirstConsumer {
		return errNotZonal{fmt.Sprintf("StorageClass %s binds volumes Immediately, so a disk may be made in another zone than its Pod; use a class with volumeBindingMode: WaitForFirstConsumer", class.Name)}
	}
	return nil
}

// ensureClaim makes the slot's claim, or grows one made for a smaller
// tier. A claim still being deleted is waited for: its disk is about to go.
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
	wantSize := want.Spec.Resources.Requests[corev1.ResourceStorage]
	haveSize := have.Spec.Resources.Requests[corev1.ResourceStorage]
	if haveSize.Cmp(wantSize) < 0 {
		// Sent once: the request then equals the spec, so a refused or
		// slow expansion is not retried every pass; the claim's own
		// conditions and events say how it went.
		patch := client.MergeFrom(have.DeepCopy())
		have.Spec.Resources.Requests[corev1.ResourceStorage] = wantSize
		if err := r.Patch(ctx, &have, patch); err != nil {
			r.event(ownerInstance(want), corev1.EventTypeWarning, "VolumeExpansionFailed", fmt.Sprintf("grow %s to %s: %v", want.Name, wantSize.String(), err))
			return nil
		}
	}
	return nil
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
	slot := freeSlot(pods)
	for _, claim := range SlotClaims(instance, action.Role, action.Zone, slot) {
		if err := r.ensureClaim(ctx, claim); err != nil {
			var leaving errClaimLeaving
			if errors.As(err, &leaving) {
				return nil, ctrl.Result{RequeueAfter: progressRequeue}, nil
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
