package rust

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// stubNode answers every drain read with state.
type stubNode struct {
	state  DrainState
	starts int
}

func (s *stubNode) Drain(_ context.Context, _ string, _ *adminCredentials, start bool) (DrainState, error) {
	if start {
		s.starts++
	}
	return s.state, nil
}

func (s *stubNode) Health(context.Context, string, *adminCredentials) (string, error) {
	return "green", nil
}

func boundClaim(i *v1alpha2.OpenSearchServerless, role, zone string, slot int, volume string) *corev1.PersistentVolumeClaim {
	c := localCopiesClaim(i, role, zone, slot)
	c.Spec.VolumeName = volume
	c.Status.Phase = corev1.ClaimBound
	return c
}

func get(t *testing.T, r *Reconciler, obj client.Object) error {
	t.Helper()
	return r.Get(context.Background(), client.ObjectKeyFromObject(obj), obj)
}

// The lost verdict comes from the cache; a claim the direct read finds
// bound to a volume that exists is left alone, with its Pod.
func TestEBSReplaceDiskRechecksTheVerdict(t *testing.T) {
	ctx := context.Background()
	i := ebsInstance()
	pod := ebsPod(i, "search", "b", 1, "new", -1)
	claim := boundClaim(i, "search", "b", 1, "pv-1")
	pv := &corev1.PersistentVolume{}
	pv.Name = "pv-1"
	r, _ := claimReconciler(t, nil, i, pod, claim, pv)
	if _, err := r.replaceDisk(ctx, i, Action{Kind: ActionReplaceDisk, Role: "search", Zone: "b", Pod: pod, Slot: 1}); err != nil {
		t.Fatal(err)
	}
	if err := get(t, r, pod); err != nil {
		t.Fatalf("Pod of a disk not lost removed: %v", err)
	}
	if err := get(t, r, claim); err != nil || claim.Annotations[AnnotationReleased] != "" {
		t.Fatalf("claim of a disk not lost released: %v %v", err, claim.Annotations)
	}
	// With the volume gone it is replaced: released, then its Pod removed.
	if err := r.Delete(ctx, pv); err != nil {
		t.Fatal(err)
	}
	if _, err := r.replaceDisk(ctx, i, Action{Kind: ActionReplaceDisk, Role: "search", Zone: "b", Pod: pod, Slot: 1}); err != nil {
		t.Fatal(err)
	}
	if err := get(t, r, pod); !apierrors.IsNotFound(err) {
		t.Fatalf("Pod of a lost disk kept: %v", err)
	}
	if err := get(t, r, claim); err != nil || claim.Annotations[AnnotationReleased] != releasedLost {
		t.Fatalf("claim %v %v", err, claim.Annotations)
	}
}

// A claim whose delete fails keeps its finalizer, so a later pass still
// owns it; one deleted by a pass that stopped short loses the finalizer.
func TestEBSDeleteClaimDeletesBeforeLettingGo(t *testing.T) {
	ctx := context.Background()
	i := ebsInstance()
	claim := boundClaim(i, "search", "c", 1, "pv-2")
	claim.Annotations = map[string]string{AnnotationReleased: releasedDrained}
	failing := &interceptor.Funcs{Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
		return errors.New("refused")
	}}
	r, _ := claimReconciler(t, failing, i, claim.DeepCopy())
	if err := r.deleteClaim(ctx, i, claim.Name); err == nil {
		t.Fatal("a refused delete reported done")
	}
	have := claim.DeepCopy()
	if err := get(t, r, have); err != nil || !ourLocalCopies(i, have) {
		t.Fatalf("claim no longer ours after a refused delete: %v %v", err, have.Finalizers)
	}
	r, _ = claimReconciler(t, nil, i, claim.DeepCopy())
	if err := r.deleteClaim(ctx, i, claim.Name); err != nil {
		t.Fatal(err)
	}
	if err := get(t, r, have); !apierrors.IsNotFound(err) {
		t.Fatalf("claim left: %v %v", err, have.Finalizers)
	}
}

// A node that restarted since it drained forgets the drain and may hold
// copies again: the Pod is not removed nor its disk released.
func TestEBSAsksAgainBeforeRemovingADrainedNode(t *testing.T) {
	ctx := context.Background()
	i := ebsInstance()
	i.Spec.Search.Zones[1].Replicas = 1
	leaving := ebsPod(i, "search", "c", 1, "new", 2)
	leaving.Annotations = map[string]string{AnnotationEvacuation: evacuationDrained}
	leaving.Status.PodIP = "10.0.0.9"
	claim := boundClaim(i, "search", "c", 1, "pv-3")
	r, _ := claimReconciler(t, nil, i, leaving, claim)
	node := &stubNode{state: DrainState{Phase: "idle", Evacuates: true}}
	r.Node = node
	action := Action{Kind: ActionDelete, Role: "search", Zone: "c", Pod: leaving, Slot: 1, Reason: reasonEvacuated}
	handled, _, err := r.ebsAct(ctx, i, []*corev1.Pod{leaving}, &action, nil)
	if err != nil || !handled || action.Kind != ActionEvacuate {
		t.Fatalf("handled %v, %+v, %v", handled, action, err)
	}
	if err := get(t, r, leaving); err != nil || leaving.Annotations[AnnotationEvacuation] != evacuationRequested {
		t.Fatalf("Pod %v %v", err, leaving.Annotations)
	}
	if err := get(t, r, claim); err != nil || claim.Annotations[AnnotationReleased] != "" {
		t.Fatalf("disk released: %v %v", err, claim.Annotations)
	}
	// Still drained: the disk is released and the caller removes the Pod.
	node.state = DrainState{Drained: true, Phase: "drained", Evacuates: true}
	action = Action{Kind: ActionDelete, Role: "search", Zone: "c", Pod: leaving, Slot: 1, Reason: reasonEvacuated}
	handled, _, err = r.ebsAct(ctx, i, []*corev1.Pod{leaving}, &action, nil)
	if err != nil || handled {
		t.Fatalf("handled %v, %v", handled, err)
	}
	if err := get(t, r, claim); err != nil || claim.Annotations[AnnotationReleased] != releasedDrained {
		t.Fatalf("disk not released: %v %v", err, claim.Annotations)
	}
}

// A claim a previous pass deleted but did not let go of is let go when its
// slot is started again, rather than waited for forever.
func TestEBSStartingASlotFinishesAHalfDeletedClaim(t *testing.T) {
	ctx := context.Background()
	i := ebsInstance()
	claim := boundClaim(i, "search", "b", 1, "pv-4")
	claim.Annotations = map[string]string{AnnotationReleased: releasedLost}
	deleted := metav1.Now()
	claim.DeletionTimestamp = &deleted
	r, _ := claimReconciler(t, nil, i, claim.DeepCopy())
	_, err := r.ensureLocalCopies(ctx, i, localCopiesClaim(i, "search", "b", 1))
	var leaving errClaimLeaving
	if !errors.As(err, &leaving) {
		t.Fatalf("got %v, want the slot to wait", err)
	}
	if err := get(t, r, claim); !apierrors.IsNotFound(err) {
		t.Fatalf("claim still held: %v %v", err, claim.Finalizers)
	}
}

// A slot started again on a claim whose volume is gone, however its last
// Pod went, gets a new disk instead of the lost one.
func TestEBSStartingASlotNeverMountsALostDisk(t *testing.T) {
	ctx := context.Background()
	i := ebsInstance()
	claim := boundClaim(i, "search", "b", 1, "pv-gone")
	r, _ := claimReconciler(t, nil, i, claim.DeepCopy())
	_, err := r.ensureLocalCopies(ctx, i, localCopiesClaim(i, "search", "b", 1))
	var leaving errClaimLeaving
	if !errors.As(err, &leaving) {
		t.Fatalf("got %v, want the slot to wait for a new disk", err)
	}
	if err := get(t, r, claim); !apierrors.IsNotFound(err) {
		t.Fatalf("lost claim kept: %v %v", err, claim.Annotations)
	}
	// With replaceLost off it is left to the operator.
	off := false
	i.Spec.Storage.LocalCopies.ReplaceLost = &off
	r, _ = claimReconciler(t, nil, i, boundClaim(i, "search", "b", 1, "pv-gone"))
	if _, err := r.ensureLocalCopies(ctx, i, localCopiesClaim(i, "search", "b", 1)); err != nil {
		t.Fatalf("replaceLost off: %v", err)
	}
}
