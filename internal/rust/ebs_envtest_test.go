//go:build envtest

package rust

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// fakeNode answers drains and health as a node would.
type fakeNode struct {
	mu      sync.Mutex
	health  string
	drains  map[string]int
	drained map[string]bool
}

func (f *fakeNode) Drain(_ context.Context, url string, _ *adminCredentials, start bool) (DrainState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if start {
		f.drains[url]++
	}
	return DrainState{Drained: f.drained[url], State: "draining", Evacuates: true}, nil
}

func (f *fakeNode) Health(context.Context, string, *adminCredentials) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.health, nil
}

// newEBSCluster is newCluster with a fake node and a WaitForFirstConsumer
// class named gp3.
func newEBSCluster(t *testing.T) (*cluster, *fakeNode) {
	k := newCluster(t)
	node := &fakeNode{health: "green", drains: map[string]int{}, drained: map[string]bool{}}
	k.r.Node = node
	wait := storagev1.VolumeBindingWaitForFirstConsumer
	if err := k.c.Create(context.Background(), &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "gp3"},
		Provisioner: "ebs.csi.aws.com", VolumeBindingMode: &wait}); err != nil {
		t.Fatal(err)
	}
	return k, node
}

// smallEBS is one Pod a zone: ingest in a, search in b and c.
func smallEBS() *v1alpha2.OpenSearchServerless {
	i := ebsInstance()
	i.Spec.Ingest.Zones = []v1alpha2.Zone{{Name: "a", Replicas: 1}}
	i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "b", Replicas: 1}, {Name: "c", Replicas: 1}}
	return i
}

func (k *cluster) claims() map[string]corev1.PersistentVolumeClaim {
	k.t.Helper()
	var list corev1.PersistentVolumeClaimList
	if err := k.c.List(context.Background(), &list, client.InNamespace("default")); err != nil {
		k.t.Fatal(err)
	}
	out := map[string]corev1.PersistentVolumeClaim{}
	for _, c := range list.Items {
		out[c.Name] = c
	}
	return out
}

// addressAll gives every Pod an IP and marks it Ready, as the kubelet would.
func (k *cluster) addressAll(since time.Time) {
	k.t.Helper()
	for n, p := range k.pods() {
		if p.Status.PodIP != "" {
			continue
		}
		p.Status.PodIP = "10.0.0." + string(rune('1'+n))
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(since)}}
		if err := k.c.Status().Update(context.Background(), &p); err != nil {
			k.t.Fatal(err)
		}
	}
}

func (k *cluster) settle(passes int) {
	k.t.Helper()
	for n := 0; n < passes; n++ {
		k.reconcile()
		k.addressAll(k.now.Add(-time.Hour))
		k.releaseClaims()
	}
}

// releaseClaims lets claims being deleted go, as the volume protection
// controller does once no Pod mounts them.
func (k *cluster) releaseClaims() {
	k.t.Helper()
	for _, c := range k.claims() {
		if c.DeletionTimestamp == nil || len(c.Finalizers) == 0 {
			continue
		}
		c.Finalizers = nil
		if err := k.c.Update(context.Background(), &c); err != nil && !apierrors.IsNotFound(err) {
			k.t.Fatal(err)
		}
	}
}

// settleEnabled runs passes until mode EBS is on.
func (k *cluster) settleEnabled() {
	k.t.Helper()
	for step := 0; step < 40; step++ {
		if s := k.instance().Status.Storage; s != nil && s.Enabled {
			return
		}
		k.now = k.now.Add(time.Minute)
		k.settle(1)
	}
	k.t.Fatalf("mode EBS never enabled: %+v", k.instance().Status.Conditions)
}

func TestEBSStartsSlotsOnDisksTheInstanceDoesNotOwnAndEnablesTheModeAfterOneRoll(t *testing.T) {
	k, _ := newEBSCluster(t)
	k.create(smallEBS())
	k.settle(4)
	i := k.instance()
	pods := k.pods()
	if len(pods) != 3 {
		t.Fatalf("%d Pods", len(pods))
	}
	claims := k.claims()
	for _, p := range pods {
		claim, ok := claims[p.Name+"-"+v1alpha2.LocalCopiesVolumeName]
		if !ok {
			t.Fatalf("Pod %s has no disk", p.Name)
		}
		if len(claim.OwnerReferences) != 0 || claim.Finalizers[0] != localCopiesFinalizer {
			t.Fatalf("claim %s owners %v finalizers %v", claim.Name, claim.OwnerReferences, claim.Finalizers)
		}
		if p.Spec.Containers[0].Lifecycle != nil {
			t.Fatalf("Pod %s drains on stop", p.Name)
		}
	}
	first := k.settings.bodies[0]
	if !strings.Contains(first, `"serverless.copies.holder.enabled":true`) || strings.Contains(first, "storage.ebs.enabled") {
		t.Fatalf("first PUT %s", first)
	}
	if i.Status.Storage == nil || i.Status.Storage.Mode != v1alpha2.StorageEBS || i.Status.Storage.Enabled {
		t.Fatalf("storage status %+v", i.Status.Storage)
	}
	// The read-at-start settings are persisted: every Pod rolls once, in
	// place, one at a time; then the mode is turned on.
	names := map[string]bool{}
	for _, p := range pods {
		names[p.Name] = true
	}
	for step := 0; step < 30 && !k.instance().Status.Storage.Enabled; step++ {
		k.now = k.now.Add(time.Minute)
		k.settle(1)
		live := k.pods()
		if len(live) < 2 {
			t.Fatalf("%d Pods live during the roll: more than one taken at once", len(live))
		}
		for _, p := range live {
			if !names[p.Name] {
				t.Fatalf("Pod %s is not one of the slots: a roll changed a node's name", p.Name)
			}
		}
	}
	i = k.instance()
	if !i.Status.Storage.Enabled {
		t.Fatalf("mode not enabled after the roll: %+v", i.Status.Conditions)
	}
	if !strings.Contains(k.lastBody(), `"serverless.storage.ebs.enabled":true`) {
		t.Fatalf("last PUT %s", k.lastBody())
	}
	if c := meta.FindStatusCondition(i.Status.Conditions, ConditionStorage); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("storage condition %+v", c)
	}
	// Deleting the instance leaves the disks: they may hold the only copies.
	if err := k.c.Delete(context.Background(), i); err != nil {
		t.Fatal(err)
	}
	if n := len(k.claims()); n != 3 {
		t.Fatalf("%d claims left after the instance went", n)
	}
}

func TestEBSRefusesAnImmediateClass(t *testing.T) {
	k, _ := newEBSCluster(t)
	now := storagev1.VolumeBindingImmediate
	if err := k.c.Create(context.Background(), &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "now"},
		Provisioner: "pd.csi.storage.gke.io", VolumeBindingMode: &now}); err != nil {
		t.Fatal(err)
	}
	i := smallEBS()
	name := "now"
	i.Spec.Storage.LocalCopies.StorageClassName = &name
	k.create(i)
	k.reconcile()
	if len(k.pods()) != 0 || len(k.claims()) != 0 {
		t.Fatal("made a disk of an Immediate class")
	}
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Reason != "StorageClassNotZonal" {
		t.Fatalf("ready %+v", c)
	}
}

func TestEBSScalesInByEvacuatingThenReleasingTheDisk(t *testing.T) {
	k, node := newEBSCluster(t)
	i := smallEBS()
	i.Spec.Search.Zones[1].Replicas = 2
	k.create(i)
	k.settleEnabled()
	leaving := SlotName(i, "search", "c", 1)
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.Search.Zones[1].Replicas = 1 })
	// A yellow cluster takes no node away.
	node.health = "yellow"
	k.reconcile()
	if p := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionProgressing); p == nil || !strings.HasSuffix(p.Reason, "WaitingForHealth") {
		t.Fatalf("progressing %+v", p)
	}
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionStorage); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("a held removal turned the storage condition %+v", c)
	}
	node.health = "green"
	k.reconcile()
	var pod corev1.Pod
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: leaving}, &pod); err != nil {
		t.Fatal(err)
	}
	if pod.Annotations[AnnotationEvacuation] != evacuationRequested {
		t.Fatalf("evacuation not recorded before the node was asked: %v", pod.Annotations)
	}
	url := podURL(&pod)
	for n := 0; n < 3; n++ {
		k.reconcile()
	}
	if node.drains[url] == 0 {
		t.Fatal("the node was never asked to drain")
	}
	if err := k.c.Get(context.Background(), client.ObjectKeyFromObject(&pod), &pod); err != nil {
		t.Fatal("the Pod went before it evacuated:", err)
	}
	node.drained[url] = true
	k.reconcile()
	k.reconcile()
	k.releaseClaims()
	if err := k.c.Get(context.Background(), client.ObjectKeyFromObject(&pod), &pod); !apierrors.IsNotFound(err) {
		t.Fatalf("drained Pod kept: %v", err)
	}
	k.reconcile()
	k.releaseClaims()
	if _, kept := k.claims()[leaving+"-"+v1alpha2.LocalCopiesVolumeName]; kept {
		t.Fatal("the drained slot's disk was kept")
	}
	if n := len(k.claims()); n != 3 {
		t.Fatalf("%d claims, want the 3 wanted slots'", n)
	}
}

func TestEBSKeepsTheDiskOfASlotRemovedWithoutADrain(t *testing.T) {
	k, _ := newEBSCluster(t)
	i := smallEBS()
	k.create(i)
	k.settle(6)
	// Someone deletes a Pod by hand and scales its zone to 0: its disk
	// was never drained or abandoned, so it stays.
	name := SlotName(i, "search", "c", 0)
	var pod corev1.Pod
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, &pod); err != nil {
		t.Fatal(err)
	}
	if err := k.c.Delete(context.Background(), &pod); err != nil {
		t.Fatal(err)
	}
	k.edit(func(i *v1alpha2.OpenSearchServerless) {
		i.Spec.Search.Zones = append(i.Spec.Search.Zones, v1alpha2.Zone{Name: "d", Replicas: 1})
		i.Spec.Search.Zones[1].Replicas = 0
	})
	k.settle(4)
	if _, kept := k.claims()[name+"-"+v1alpha2.LocalCopiesVolumeName]; !kept {
		t.Fatal("an undrained disk was deleted")
	}
}

func TestEBSReplacesADiskWhosePersistentVolumeIsGone(t *testing.T) {
	k, _ := newEBSCluster(t)
	i := smallEBS()
	k.create(i)
	k.settle(6)
	name := SlotName(i, "search", "c", 0)
	claimName := name + "-" + v1alpha2.LocalCopiesVolumeName
	claim := k.claims()[claimName]
	oldUID := claim.UID
	// Bound to a volume that is then gone, its Pod no longer Ready.
	claim.Spec.VolumeName = "pv-gone"
	if err := k.c.Update(context.Background(), &claim); err != nil {
		t.Fatal(err)
	}
	claim.Status.Phase = corev1.ClaimBound
	claim.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Gi")}
	if err := k.c.Status().Update(context.Background(), &claim); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, &pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions = nil
	if err := k.c.Status().Update(context.Background(), &pod); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 5; n++ {
		k.reconcile()
		k.releaseClaims()
	}
	fresh, ok := k.claims()[claimName]
	if !ok || fresh.UID == oldUID {
		t.Fatalf("disk not replaced: present %v", ok)
	}
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, &pod); err != nil {
		t.Fatalf("the slot did not come back under its name: %v", err)
	}
}

func TestEBSAdmission(t *testing.T) {
	k, _ := newEBSCluster(t)
	bad := map[string]func(*v1alpha2.OpenSearchServerless){
		"no localCopies": func(i *v1alpha2.OpenSearchServerless) { i.Spec.Storage.LocalCopies = nil },
		"page cache":     func(i *v1alpha2.OpenSearchServerless) { i.Spec.Search.PageCache = &v1alpha2.PageCache{} },
		"tiny disk":      func(i *v1alpha2.OpenSearchServerless) { i.Spec.Storage.LocalCopies.Size = resource.MustParse("1Gi") },
		"pool disk in S3 mode": func(i *v1alpha2.OpenSearchServerless) {
			s := resource.MustParse("20Gi")
			i.Spec.Storage = nil
			i.Spec.Search.LocalCopies = &v1alpha2.PoolLocalCopies{Size: &s}
		},
	}
	for name, change := range bad {
		i := smallEBS()
		i.Name = "bad"
		change(i)
		i.Namespace = "default"
		if err := k.c.Create(context.Background(), i); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	k.create(smallEBS())
	for name, change := range map[string]func(*v1alpha2.OpenSearchServerless){
		"back to S3":   func(i *v1alpha2.OpenSearchServerless) { i.Spec.Storage = &v1alpha2.Storage{Mode: v1alpha2.StorageS3} },
		"shrink":       func(i *v1alpha2.OpenSearchServerless) { i.Spec.Storage.LocalCopies.Size = resource.MustParse("50Gi") },
		"other class":  func(i *v1alpha2.OpenSearchServerless) { c := "pd"; i.Spec.Storage.LocalCopies.StorageClassName = &c },
		"storage gone": func(i *v1alpha2.OpenSearchServerless) { i.Spec.Storage = nil },
	} {
		i := k.instance()
		change(i)
		if err := k.c.Update(context.Background(), i); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	i := k.instance()
	i.Spec.Storage.LocalCopies.Size = resource.MustParse("200Gi")
	if err := k.c.Update(context.Background(), i); err != nil {
		t.Fatalf("grow refused: %v", err)
	}
	// A pool's own size can be set, then not removed: its disks would shrink.
	i = k.instance()
	big := resource.MustParse("300Gi")
	i.Spec.Search.LocalCopies = &v1alpha2.PoolLocalCopies{Size: &big}
	if err := k.c.Update(context.Background(), i); err != nil {
		t.Fatalf("pool size refused: %v", err)
	}
	i = k.instance()
	i.Spec.Search.LocalCopies = nil
	if err := k.c.Update(context.Background(), i); err == nil || !strings.Contains(err.Error(), "cannot be removed") {
		t.Fatalf("pool localCopies removed: %v", err)
	}
}
