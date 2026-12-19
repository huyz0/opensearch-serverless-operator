package rust

import (
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// persistentInstance is testInstance with a Persistent page cache on the
// search pool, of class gp3.
func persistentInstance() *v1alpha2.OpenSearchServerless {
	i := testInstance()
	class := "gp3"
	size := resource.MustParse("20Gi")
	i.Spec.Search.PageCache = &v1alpha2.PageCache{Size: &size,
		Volume: &v1alpha2.PageCacheVolume{Type: v1alpha2.PageCachePersistent, StorageClassName: &class}}
	return i
}

func slotted(p *corev1.Pod, slot int) *corev1.Pod {
	p.Labels[LabelSlot] = strconv.Itoa(slot)
	return p
}

func TestFreeSlotIsTheLowestNoPodHoldsByNameTerminatingIncluded(t *testing.T) {
	i := persistentInstance()
	named := func(slot int) *corev1.Pod {
		return pod(SlotName(i, v1alpha2.RoleSearch, "zone-b", slot), v1alpha2.RoleSearch, "zone-b", "r1", 0, 1)
	}
	free := func(pods ...*corev1.Pod) int { return freeSlot(i, v1alpha2.RoleSearch, "zone-b", pods) }
	if got := free(named(0), deleting(named(1)), named(3)); got != 2 {
		t.Fatalf("free slot %d, want 2: a terminating Pod still holds its slot", got)
	}
	if got := free(); got != 0 {
		t.Fatalf("free slot of no Pods %d, want 0", got)
	}
	// The name holds the slot, whatever the label says.
	relabelled := slotted(named(0), 7)
	if got := free(relabelled); got != 1 {
		t.Fatalf("free slot %d, want 1", got)
	}
	// Generated names, other zones' and other roles' slots, and names that
	// only look like a slot hold nothing.
	other := pod(SlotName(i, v1alpha2.RoleSearch, "zone-c", 0), v1alpha2.RoleSearch, "zone-c", "r1", 0, 1)
	ingest := pod(SlotName(i, v1alpha2.RoleIngest, "zone-b", 0), v1alpha2.RoleIngest, "zone-b", "r1", 0, 1)
	generated := pod("demo-search-x7k2q", v1alpha2.RoleSearch, "zone-b", "r1", 0, 1)
	padded := pod(SlotName(i, v1alpha2.RoleSearch, "zone-b", 0)+"0", v1alpha2.RoleSearch, "zone-b", "r1", 0, 1)
	if got := free(other, ingest, generated, padded); got != 0 {
		t.Fatalf("free slot %d, want 0", got)
	}
}

func TestASlotPodIsNamedAfterItsSlotAndMountsItsClaim(t *testing.T) {
	i := persistentInstance()
	p := NodePodInSlot(i, v1alpha2.RoleSearch, "zone-b", "rev1234567890abcd", 2)
	want := SlotName(i, v1alpha2.RoleSearch, "zone-b", 2)
	if p.Name != want || p.GenerateName != "" {
		t.Fatalf("name %q generateName %q, want %q", p.Name, p.GenerateName, want)
	}
	if p.Labels[LabelSlot] != "2" {
		t.Fatalf("slot label %q", p.Labels[LabelSlot])
	}
	var claim string
	for _, v := range p.Spec.Volumes {
		if v.Name == "cache" && v.PersistentVolumeClaim != nil {
			claim = v.PersistentVolumeClaim.ClaimName
		}
	}
	if claim != want+"-cache" {
		t.Fatalf("cache claim %q, want %q", claim, want+"-cache")
	}
	mounted := false
	for _, m := range p.Spec.Containers[0].VolumeMounts {
		mounted = mounted || (m.Name == "cache" && m.MountPath == cacheDir)
	}
	if !mounted {
		t.Fatal("the cache volume is not mounted")
	}
	if g := p.Spec.SecurityContext.FSGroupChangePolicy; g == nil || *g != corev1.FSGroupChangeOnRootMismatch {
		t.Fatalf("fsGroupChangePolicy %v, want OnRootMismatch", g)
	}
	// The data emptyDir no longer holds the tier.
	for _, v := range p.Spec.Volumes {
		if v.Name == "data" && v.EmptyDir.SizeLimit.Cmp(resource.MustParse("1Gi")) != 0 {
			t.Fatalf("data sizeLimit %s, want 1Gi", v.EmptyDir.SizeLimit)
		}
	}
}

func TestAnEmptyDirPoolKeepsItsGeneratedNameAndNoCacheVolume(t *testing.T) {
	i := persistentInstance()
	p := NodePod(i, v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd")
	if p.Name != "" || p.GenerateName == "" {
		t.Fatalf("name %q generateName %q", p.Name, p.GenerateName)
	}
	if _, ok := p.Labels[LabelSlot]; ok {
		t.Fatal("an EmptyDir Pod carries a slot")
	}
	for _, v := range p.Spec.Volumes {
		if v.Name == "cache" {
			t.Fatal("an EmptyDir Pod has a cache volume")
		}
	}
	if p.Spec.SecurityContext.FSGroupChangePolicy != nil {
		t.Fatal("an EmptyDir Pod sets fsGroupChangePolicy")
	}
}

func TestAnEphemeralPoolGetsAGenericEphemeralVolumeOfItsClass(t *testing.T) {
	i := persistentInstance()
	i.Spec.Search.PageCache.Volume.Type = v1alpha2.PageCacheEphemeral
	p := NodePod(i, v1alpha2.RoleSearch, "zone-b", "rev1234567890abcd")
	for _, v := range p.Spec.Volumes {
		if v.Name != "cache" {
			continue
		}
		if v.Ephemeral == nil {
			t.Fatal("not an ephemeral volume")
		}
		spec := v.Ephemeral.VolumeClaimTemplate.Spec
		if *spec.StorageClassName != "gp3" || spec.AccessModes[0] != corev1.ReadWriteOnce {
			t.Fatalf("class %v modes %v", spec.StorageClassName, spec.AccessModes)
		}
		return
	}
	t.Fatal("no cache volume")
}

func TestACacheVolumeHoldsTheTierWithRoomToSpare(t *testing.T) {
	i := persistentInstance()
	// 20Gi + 2Gi + 1Gi.
	if got := cacheVolumeSize(i.Spec.Search); got.Cmp(resource.MustParse("23Gi")) != 0 {
		t.Fatalf("size %s, want 23Gi", got.String())
	}
	small := resource.MustParse("100Mi")
	i.Spec.Search.PageCache.Size = &small
	if got := cacheVolumeSize(i.Spec.Search); got.Cmp(resource.MustParse("2Gi")) != 0 {
		t.Fatalf("size %s, want 2Gi (whole Gi)", got.String())
	}
}

func TestASlotClaimIsReadWriteOncePodAndOwnedByTheInstance(t *testing.T) {
	i := persistentInstance()
	c := SlotClaims(i, v1alpha2.RoleSearch, "zone-b", 1)[0]
	if c.Name != SlotClaimName(i, v1alpha2.RoleSearch, "zone-b", 1, "cache") || c.Labels[LabelSlot] != "1" || c.Labels[LabelVolume] != "cache" {
		t.Fatalf("name %q labels %v", c.Name, c.Labels)
	}
	if c.Spec.AccessModes[0] != corev1.ReadWriteOncePod || *c.Spec.StorageClassName != "gp3" {
		t.Fatalf("modes %v class %v", c.Spec.AccessModes, c.Spec.StorageClassName)
	}
	if !metav1.IsControlledBy(c, i) {
		t.Fatal("the claim is not controlled by the instance")
	}
}

func TestThePersistentPoolsNodesKeepTheirTierInTheVolume(t *testing.T) {
	i := persistentInstance()
	search := nodeSettings(i, v1alpha2.RoleSearch)
	if search["serverless.node.page_cache_keep"] != "true" || search["serverless.node.page_cache_dir"] != volumeTierDir {
		t.Fatalf("search keep %q dir %q", search["serverless.node.page_cache_keep"], search["serverless.node.page_cache_dir"])
	}
	ingest := nodeSettings(i, v1alpha2.RoleIngest)
	if _, ok := ingest["serverless.node.page_cache_keep"]; ok || ingest["serverless.node.page_cache_dir"] != pageCacheDir {
		t.Fatalf("ingest keep %q dir %q", ingest["serverless.node.page_cache_keep"], ingest["serverless.node.page_cache_dir"])
	}
}

func TestAVolumeChangesItsPoolsRevisionOnlyWhenSet(t *testing.T) {
	plain := testInstance()
	before := PoolRevisions(plain, "pins")
	empty := testInstance()
	empty.Spec.Search.PageCache = &v1alpha2.PageCache{}
	if got := PoolRevisions(empty, "pins"); got[v1alpha2.RoleSearch] != before[v1alpha2.RoleSearch] {
		t.Fatal("a page cache without a volume changed the revision")
	}
	withVolume := persistentInstance()
	after := PoolRevisions(withVolume, "pins")
	if after[v1alpha2.RoleSearch] == before[v1alpha2.RoleSearch] {
		t.Fatal("a Persistent volume did not change the search revision")
	}
	if after[v1alpha2.RoleIngest] != before[v1alpha2.RoleIngest] {
		t.Fatal("the search pool's volume changed the ingest revision")
	}
}

func claimOf(i *v1alpha2.OpenSearchServerless, role, zone string, slot int) *corev1.PersistentVolumeClaim {
	return SlotClaims(i, role, zone, slot)[0]
}

func names(claims []*corev1.PersistentVolumeClaim) []string {
	var out []string
	for _, c := range claims {
		out = append(out, c.Name)
	}
	return out
}

func TestSurplusClaimsKeepTheSlotsUpToTheSpareAndAnyAPodHolds(t *testing.T) {
	i := persistentInstance() // search zone-b, 2 replicas: slots 0, 1 and the spare 2.
	search := v1alpha2.RoleSearch
	claims := []*corev1.PersistentVolumeClaim{
		claimOf(i, search, "zone-b", 0),
		claimOf(i, search, "zone-b", 2),
		claimOf(i, search, "zone-b", 3), // overflow, held below
		claimOf(i, search, "zone-b", 4), // overflow, unheld
		claimOf(i, search, "zone-gone", 0),
	}
	holder := NodePodInSlot(i, search, "zone-b", "rev1234567890abcd", 3)
	got := names(surplusClaims(i, claims, []*corev1.Pod{holder}))
	want := []string{SlotClaimName(i, search, "zone-b", 4, "cache"), SlotClaimName(i, search, "zone-gone", 0, "cache")}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("surplus %v, want %v", got, want)
	}
}

func TestSurplusClaimsGoWhenThePoolIsNoLongerPersistent(t *testing.T) {
	i := persistentInstance()
	claims := []*corev1.PersistentVolumeClaim{claimOf(i, v1alpha2.RoleSearch, "zone-b", 0)}
	i.Spec.Search.PageCache.Volume.Type = v1alpha2.PageCacheEmptyDir
	if got := surplusClaims(i, claims, nil); len(got) != 1 {
		t.Fatalf("surplus %v, want the claim", names(got))
	}
}

func TestSurplusClaimsLeaveEphemeralAndLeavingClaimsAlone(t *testing.T) {
	i := persistentInstance()
	ephemeral := claimOf(i, v1alpha2.RoleSearch, "zone-gone", 0)
	delete(ephemeral.Labels, LabelSlot)
	leaving := claimOf(i, v1alpha2.RoleSearch, "zone-gone", 1)
	now := metav1.Now()
	leaving.DeletionTimestamp = &now
	renamed := claimOf(i, v1alpha2.RoleSearch, "zone-b", 0)
	renamed.Name = "someone-else"
	got := names(surplusClaims(i, []*corev1.PersistentVolumeClaim{ephemeral, leaving, renamed}, nil))
	if len(got) != 1 || got[0] != "someone-else" {
		t.Fatalf("surplus %v, want only the claim whose name is not its slot's", got)
	}
}

func TestAScaleDownRemovesTheHighestSlotSoItsDiskCanGo(t *testing.T) {
	g := Group{Role: v1alpha2.RoleSearch, Zone: "zone-b", MinReady: defaultMinReady}
	two := slotted(pod("two", v1alpha2.RoleSearch, "zone-b", "r", 1, 2), 2)
	zero := slotted(pod("zero", v1alpha2.RoleSearch, "zone-b", "r", 3, 4), 0)
	one := slotted(pod("one", v1alpha2.RoleSearch, "zone-b", "r", 5, 6), 1)
	if got := g.pickSurplus([]*corev1.Pod{two, zero, one}, now); got != two {
		t.Fatalf("removed %s, want two: the newest Pod is in a low slot", got.Name)
	}
	// Without slots it is the newest, as before.
	a := pod("a", v1alpha2.RoleSearch, "zone-b", "r", 1, 2)
	b := pod("b", v1alpha2.RoleSearch, "zone-b", "r", 3, 4)
	if got := g.pickSurplus([]*corev1.Pod{a, b}, now); got != b {
		t.Fatalf("removed %s, want b", got.Name)
	}
	// A Pod not serving goes first, whatever its slot.
	starting := slotted(pod("starting", v1alpha2.RoleSearch, "zone-b", "r", 7, -1), 0)
	if got := g.pickSurplus([]*corev1.Pod{two, starting}, now); got != starting {
		t.Fatalf("removed %s, want starting", got.Name)
	}
}
