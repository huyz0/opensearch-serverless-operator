package rust

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

func claimScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, storagev1.AddToScheme, v1alpha2.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	return scheme
}

// claimReconciler is a Reconciler over a fake API holding objects, whose
// Direct reads are the same client.
func claimReconciler(t *testing.T, funcs *interceptor.Funcs, objects ...client.Object) (*Reconciler, *record.FakeRecorder) {
	t.Helper()
	builder := fake.NewClientBuilder().WithScheme(claimScheme(t)).WithObjects(objects...).
		WithStatusSubresource(&v1alpha2.OpenSearchServerless{})
	if funcs != nil {
		builder = builder.WithInterceptorFuncs(*funcs)
	}
	c := builder.Build()
	recorder := record.NewFakeRecorder(32)
	return &Reconciler{Client: c, Direct: c, Recorder: recorder, Now: time.Now}, recorder
}

func class(name string, mode storagev1.VolumeBindingMode, isDefault bool, created time.Time) *storagev1.StorageClass {
	c := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(created)},
		Provisioner: "ebs.csi.aws.com", VolumeBindingMode: &mode}
	if isDefault {
		c.Annotations = map[string]string{defaultClassAnnotation: "true"}
	}
	return c
}

func TestTheStorageClassMustBindWhereThePodRuns(t *testing.T) {
	ctx := context.Background()
	i := persistentInstance()
	pool := i.Spec.Search
	wffc, immediate := storagev1.VolumeBindingWaitForFirstConsumer, storagev1.VolumeBindingImmediate
	old, recent := time.Unix(1000, 0), time.Unix(2000, 0)

	r, _ := claimReconciler(t, nil, class("gp3", wffc, false, old))
	if err := r.checkStorageClass(ctx, pool); err != nil {
		t.Fatalf("a WaitForFirstConsumer class: %v", err)
	}
	r, _ = claimReconciler(t, nil, class("gp3", immediate, false, old))
	var notZonal errNotZonal
	if err := r.checkStorageClass(ctx, pool); !errors.As(err, &notZonal) {
		t.Fatalf("an Immediate class: %v", err)
	}
	r, _ = claimReconciler(t, nil)
	if err := r.checkStorageClass(ctx, pool); !errors.As(err, &notZonal) || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("a missing class: %v", err)
	}

	// No class named: the cluster's default, the newest of several.
	pool.PageCache.Volume.StorageClassName = nil
	r, _ = claimReconciler(t, nil, class("old", immediate, true, old), class("new", wffc, true, recent), class("other", immediate, false, recent))
	if err := r.checkStorageClass(ctx, pool); err != nil {
		t.Fatalf("the newest default binds WaitForFirstConsumer: %v", err)
	}
	r, _ = claimReconciler(t, nil, class("old", wffc, true, old), class("new", immediate, true, recent))
	if err := r.checkStorageClass(ctx, pool); !errors.As(err, &notZonal) {
		t.Fatalf("the newest default binds Immediately: %v", err)
	}
	r, _ = claimReconciler(t, nil, class("other", wffc, false, old))
	if err := r.checkStorageClass(ctx, pool); !errors.As(err, &notZonal) || !strings.Contains(err.Error(), "no default") {
		t.Fatalf("no default class: %v", err)
	}

	// Without read access to classes the check is skipped.
	forbidden := &interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Group: "storage.k8s.io", Resource: "storageclasses"}, key.Name, errors.New("no"))
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Group: "storage.k8s.io", Resource: "storageclasses"}, "", errors.New("no"))
		},
	}
	r, _ = claimReconciler(t, forbidden)
	if err := r.checkStorageClass(ctx, pool); err != nil {
		t.Fatalf("forbidden list: %v", err)
	}
	name := "gp3"
	pool.PageCache.Volume.StorageClassName = &name
	if err := r.checkStorageClass(ctx, pool); err != nil {
		t.Fatalf("forbidden get: %v", err)
	}

	// An EmptyDir pool reads nothing.
	r, _ = claimReconciler(t, forbidden)
	if err := r.checkStorageClass(ctx, i.Spec.Ingest); err != nil {
		t.Fatalf("EmptyDir: %v", err)
	}
}

func TestAClaimIsMadeOnceThenLeftAsItIs(t *testing.T) {
	ctx := context.Background()
	i := persistentInstance()
	r, _ := claimReconciler(t, nil)
	want := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	if err := r.ensureClaim(ctx, want.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if err := r.ensureClaim(ctx, want.DeepCopy()); err != nil {
		t.Fatalf("a claim already there: %v", err)
	}
	var have corev1.PersistentVolumeClaim
	if err := r.Get(ctx, client.ObjectKeyFromObject(want), &have); err != nil {
		t.Fatal(err)
	}
	if have.Spec.AccessModes[0] != corev1.ReadWriteOncePod {
		t.Fatalf("modes %v", have.Spec.AccessModes)
	}
}

func TestAClaimOfAnotherOwnerIsNotTaken(t *testing.T) {
	i := persistentInstance()
	want := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	foreign := want.DeepCopy()
	foreign.OwnerReferences = nil
	r, _ := claimReconciler(t, nil, foreign)
	if err := r.ensureClaim(context.Background(), want); err == nil || !strings.Contains(err.Error(), "not this instance's") {
		t.Fatalf("got %v", err)
	}
}

func TestALeavingClaimIsWaitedFor(t *testing.T) {
	i := persistentInstance()
	want := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	leaving := want.DeepCopy()
	now := metav1.Now()
	leaving.DeletionTimestamp = &now
	leaving.Finalizers = []string{"kubernetes.io/pvc-protection"}
	r, _ := claimReconciler(t, nil, leaving)
	var errLeaving errClaimLeaving
	if err := r.ensureClaim(context.Background(), want); !errors.As(err, &errLeaving) {
		t.Fatalf("got %v", err)
	}
}

func TestAClaimOfAnotherClassIsMadeAgain(t *testing.T) {
	ctx := context.Background()
	i := persistentInstance()
	want := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	stale := want.DeepCopy()
	other := "standard"
	stale.Spec.StorageClassName = &other
	r, recorder := claimReconciler(t, nil, stale)
	var errLeaving errClaimLeaving
	if err := r.ensureClaim(ctx, want.DeepCopy()); !errors.As(err, &errLeaving) {
		t.Fatalf("got %v", err)
	}
	var have corev1.PersistentVolumeClaim
	if err := r.Get(ctx, client.ObjectKeyFromObject(want), &have); !apierrors.IsNotFound(err) {
		t.Fatalf("the stale claim is still there: %v", err)
	}
	if e := <-recorder.Events; !strings.Contains(e, "DeletedVolume") {
		t.Fatalf("event %q", e)
	}
	if err := r.ensureClaim(ctx, want.DeepCopy()); err != nil {
		t.Fatalf("made again: %v", err)
	}
	// An unset class takes whichever the default bound.
	defaulted := want.DeepCopy()
	defaulted.Spec.StorageClassName = nil
	if !sameKind(&have, defaulted) && have.Name != "" {
		t.Fatal("an unset class wanted refused a bound one")
	}
}

func TestAGrownTierGrowsItsClaimAndWaitsForTheDisk(t *testing.T) {
	ctx := context.Background()
	i := persistentInstance()
	small := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	small.Status.Phase = corev1.ClaimBound
	small.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: small.Spec.Resources.Requests[corev1.ResourceStorage]}
	bigger := resource.MustParse("40Gi")
	i.Spec.Search.PageCache.Size = &bigger
	want := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	r, _ := claimReconciler(t, nil, small)

	var growing errGrowing
	if err := r.ensureClaim(ctx, want.DeepCopy()); !errors.As(err, &growing) {
		t.Fatalf("patched: %v", err)
	}
	var have corev1.PersistentVolumeClaim
	if err := r.Get(ctx, client.ObjectKeyFromObject(want), &have); err != nil {
		t.Fatal(err)
	}
	if got := have.Spec.Resources.Requests[corev1.ResourceStorage]; got.Cmp(want.Spec.Resources.Requests[corev1.ResourceStorage]) != 0 {
		t.Fatalf("request %s", got.String())
	}
	// Requested but the disk not grown yet: the Pod waits.
	if err := r.ensureClaim(ctx, want.DeepCopy()); !errors.As(err, &growing) {
		t.Fatalf("still growing: %v", err)
	}
	// The disk grown, only its file system left for the mount: go.
	have.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionTrue}}
	if err := r.Status().Update(ctx, &have); err != nil {
		t.Fatal(err)
	}
	if err := r.ensureClaim(ctx, want.DeepCopy()); err != nil {
		t.Fatalf("file system pending: %v", err)
	}
}

func TestAClaimThatCannotGrowStallsTheInstance(t *testing.T) {
	i := persistentInstance()
	small := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	bigger := resource.MustParse("40Gi")
	i.Spec.Search.PageCache.Size = &bigger
	want := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]
	refused := &interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumeclaims"}, obj.GetName(), errors.New("only dynamically provisioned pvc can be resized and the storageclass that provisions the pvc must support resize"))
		},
	}
	r, _ := claimReconciler(t, refused, small)
	var volume errVolume
	if err := r.ensureClaim(context.Background(), want); !errors.As(err, &volume) || !strings.Contains(err.Error(), "volume expansion") {
		t.Fatalf("got %v", err)
	}
}

func TestAPodToCreateTakesTheFreeSlotAfterItsClaim(t *testing.T) {
	ctx := context.Background()
	i := persistentInstance()
	wffc := storagev1.VolumeBindingWaitForFirstConsumer
	r, _ := claimReconciler(t, nil, class("gp3", wffc, false, time.Unix(1, 0)))
	held := pod(SlotName(i, v1alpha2.RoleSearch, "zone-b", 0), v1alpha2.RoleSearch, "zone-b", "r", 0, 1)
	groups := []Group{{Role: v1alpha2.RoleSearch, Zone: "zone-b", Pods: []*corev1.Pod{held}}}
	action := Action{Kind: ActionCreate, Role: v1alpha2.RoleSearch, Zone: "zone-b"}
	p, _, err := r.podToCreate(ctx, i, groups, action, "rev1234567890abcd")
	if err != nil || p == nil {
		t.Fatalf("pod %v err %v", p, err)
	}
	if p.Name != SlotName(i, v1alpha2.RoleSearch, "zone-b", 1) {
		t.Fatalf("name %q", p.Name)
	}
	var claim corev1.PersistentVolumeClaim
	if err := r.Get(ctx, client.ObjectKey{Namespace: i.Namespace, Name: SlotClaimName(i, v1alpha2.RoleSearch, "zone-b", 1, cacheVolumeName)}, &claim); err != nil {
		t.Fatalf("the slot's claim was not made first: %v", err)
	}

	// An EmptyDir pool makes a generated Pod and no claim.
	ingest := Action{Kind: ActionCreate, Role: v1alpha2.RoleIngest, Zone: "zone-a"}
	p, _, err = r.podToCreate(ctx, i, nil, ingest, "rev1234567890abcd")
	if err != nil || p.GenerateName == "" {
		t.Fatalf("pod %v err %v", p, err)
	}

	// A class that binds Immediately stalls the instance and makes nothing.
	r, _ = claimReconciler(t, nil, class("gp3", storagev1.VolumeBindingImmediate, false, time.Unix(1, 0)))
	p, result, err := r.podToCreate(ctx, i, nil, action, "rev1234567890abcd")
	if p != nil || err != nil || result.RequeueAfter != time.Minute {
		t.Fatalf("pod %v result %v err %v", p, result, err)
	}
	if c := findCondition(i, ConditionProgressing); c == nil || c.Reason != "StorageClassNotZonal" {
		t.Fatalf("condition %v", c)
	}
}

func findCondition(i *v1alpha2.OpenSearchServerless, kind string) *metav1.Condition {
	for k := range i.Status.Conditions {
		if i.Status.Conditions[k].Type == kind {
			return &i.Status.Conditions[k]
		}
	}
	return nil
}

func TestCollectClaimsDeletesOnlyWhatADirectReadShowsUnheld(t *testing.T) {
	ctx := context.Background()
	i := persistentInstance()
	search := v1alpha2.RoleSearch
	kept := SlotClaims(i, search, "zone-b", 1)[0]
	surplus := SlotClaims(i, search, "zone-b", 5)[0]
	overflow := SlotClaims(i, search, "zone-b", 4)[0]
	// The Pod in the overflow slot is not in the cache's list yet.
	holder := NodePodInSlot(i, search, "zone-b", "rev1234567890abcd", 4)
	r, recorder := claimReconciler(t, nil, i, kept, surplus, overflow, holder)
	if err := r.collectClaims(ctx, i, nil); err != nil {
		t.Fatal(err)
	}
	var have corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &have); err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, c := range have.Items {
		left = append(left, c.Name)
	}
	if len(left) != 2 || strings.Contains(strings.Join(left, ","), surplus.Name) {
		t.Fatalf("left %v, want %s and %s", left, kept.Name, overflow.Name)
	}
	if e := <-recorder.Events; !strings.Contains(e, surplus.Name) {
		t.Fatalf("event %q", e)
	}
}

func strandedPod(i *v1alpha2.OpenSearchServerless, slot int, message string, since time.Time) *corev1.Pod {
	p := NodePodInSlot(i, v1alpha2.RoleSearch, "zone-b", "rev1234567890abcd", slot)
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: message, LastTransitionTime: metav1.NewTime(since)}}
	return p
}

func TestAStrandedSlotLetsItsDiskGo(t *testing.T) {
	ctx := context.Background()
	i := persistentInstance()
	now := time.Now()
	conflict := "0/3 nodes are available: 3 node(s) had volume node affinity conflict."
	stuck := strandedPod(i, 0, conflict, now.Add(-3*time.Minute))
	recent := strandedPod(i, 1, conflict, now.Add(-30*time.Second))
	busy := strandedPod(i, 2, "0/3 nodes are available: 3 Insufficient cpu.", now.Add(-time.Hour))
	claims := []client.Object{i, stuck, recent, busy}
	for slot := 0; slot < 3; slot++ {
		claims = append(claims, SlotClaims(i, v1alpha2.RoleSearch, "zone-b", slot)[0])
	}
	r, recorder := claimReconciler(t, nil, claims...)
	if err := r.releaseStranded(ctx, i, []*corev1.Pod{stuck, recent, busy}, now); err != nil {
		t.Fatal(err)
	}
	gone := func(obj client.Object) bool {
		return apierrors.IsNotFound(r.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object)))
	}
	if !gone(stuck) || !gone(SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 0)[0]) {
		t.Fatal("the stranded slot kept its Pod or claim")
	}
	for slot, p := range map[int]*corev1.Pod{1: recent, 2: busy} {
		if gone(p) || gone(SlotClaims(i, v1alpha2.RoleSearch, "zone-b", slot)[0]) {
			t.Fatalf("slot %d lost its Pod or claim", slot)
		}
	}
	if e := <-recorder.Events; !strings.Contains(e, "ReleasedStrandedVolume") {
		t.Fatalf("event %q", e)
	}
}
