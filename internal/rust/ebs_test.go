package rust

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// ebsInstance is testInstance in storage mode EBS over three zones: ingest
// in a and b, search in b and c, two Pods a zone.
func ebsInstance() *v1alpha2.OpenSearchServerless {
	i := testInstance()
	i.Spec.Ingest.Zones = []v1alpha2.Zone{{Name: "a", Replicas: 2, MinServing: 1}, {Name: "b", Replicas: 2, MinServing: 1}}
	i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "b", Replicas: 2, MinServing: 1}, {Name: "c", Replicas: 2, MinServing: 1}}
	class := "gp3"
	i.Spec.Storage = &v1alpha2.Storage{Mode: v1alpha2.StorageEBS,
		LocalCopies: &v1alpha2.LocalCopies{StorageClassName: &class, Size: resource.MustParse("100Gi")}}
	return i
}

// ebsPod is a slot's Pod, Ready since readyAt like pod.
func ebsPod(i *v1alpha2.OpenSearchServerless, role, zone string, slot int, revision string, readyAt int) *corev1.Pod {
	return slotted(pod(SlotName(i, role, zone, slot), role, zone, revision, 1, readyAt), slot)
}

// ebsFleet is every wanted slot's Pod, settled at revision.
func ebsFleet(i *v1alpha2.OpenSearchServerless, revision string) []*corev1.Pod {
	var pods []*corev1.Pod
	for _, role := range i.Spec.Roles() {
		for _, z := range i.Spec.Pool(role).Zones {
			for s := 0; s < int(z.Replicas); s++ {
				pods = append(pods, ebsPod(i, role, z.Name, s, revision, 2))
			}
		}
	}
	return pods
}

func planEBS(i *v1alpha2.OpenSearchServerless, lost map[string]bool, pods ...*corev1.Pod) Action {
	return PlanEBS(i, Groups(i, pods), Revisions{v1alpha2.RoleIngest: "new", v1alpha2.RoleSearch: "new"}, now, lost)
}

func replace(pods []*corev1.Pod, name string, with *corev1.Pod) []*corev1.Pod {
	out := make([]*corev1.Pod, 0, len(pods))
	for _, p := range pods {
		switch {
		case p.Name != name:
			out = append(out, p)
		case with != nil:
			out = append(out, with)
		}
	}
	return out
}

func TestEBSStartsAMissingSlotUnderItsOwnName(t *testing.T) {
	i := ebsInstance()
	pods := replace(ebsFleet(i, "new"), SlotName(i, "search", "c", 0), nil)
	got := planEBS(i, nil, pods...)
	expect(t, got, ActionCreate, "BelowReplicas", "")
	if got.Role != "search" || got.Zone != "c" || got.Slot != 0 {
		t.Fatalf("created %s/%s slot %d, want search/c slot 0", got.Role, got.Zone, got.Slot)
	}
}

func TestEBSWaitsForASlotsStoppingPodBeforeStartingItAgain(t *testing.T) {
	i := ebsInstance()
	name := SlotName(i, "search", "c", 0)
	pods := replace(ebsFleet(i, "new"), name, deleting(ebsPod(i, "search", "c", 0, "new", 2)))
	// The slot's disk and name are its old Pod's until that object is gone.
	expect(t, planEBS(i, nil, pods...), ActionWait, "WaitingForDrain", "")
}

func TestEBSNeverStartsASlotWhoseLostPodObjectRemains(t *testing.T) {
	i := ebsInstance()
	name := SlotName(i, "search", "c", 0)
	stuck := deleting(ebsPod(i, "search", "c", 0, "new", 2))
	stuck.DeletionTimestamp.Time = now.Add(-10 * lostAfter)
	got := planEBS(i, nil, replace(ebsFleet(i, "new"), name, stuck)...)
	if got.Kind == ActionCreate {
		t.Fatalf("created a Pod for a slot whose Pod may still hold the disk: %+v", got)
	}
}

func TestEBSRollsOnePodInPlaceAcrossTheWholeInstanceIngestFirst(t *testing.T) {
	i := ebsInstance()
	got := planEBS(i, nil, ebsFleet(i, "old")...)
	expect(t, got, ActionDelete, reasonRollInPlace, SlotName(i, "ingest", "a", 0))
	// While it stops, nothing else is touched, search groups included.
	pods := replace(ebsFleet(i, "old"), got.Pod.Name, deleting(ebsPod(i, "ingest", "a", 0, "old", 2)))
	expect(t, planEBS(i, nil, pods...), ActionWait, "WaitingForDrain", "")
	// Once gone, the same slot comes back; no surge.
	pods = replace(ebsFleet(i, "old"), got.Pod.Name, nil)
	back := planEBS(i, nil, pods...)
	expect(t, back, ActionCreate, "BelowReplicas", "")
	if back.Slot != 0 || back.Zone != "a" || back.Role != "ingest" {
		t.Fatalf("recreated %+v, want ingest/a slot 0", back)
	}
	// While it settles, no other Pod rolls.
	pods = replace(ebsFleet(i, "old"), got.Pod.Name, justReady(ebsPod(i, "ingest", "a", 0, "new", 2)))
	expect(t, planEBS(i, nil, pods...), ActionWait, "WaitingForPodToSettle", "")
	// With every Pod settled, a floor equal to the replicas (which
	// validation refuses) holds the roll instead of taking a serving node.
	i.Spec.Ingest.Zones[0].MinServing = 2
	expect(t, planEBS(i, nil, ebsFleet(i, "old")...), ActionWait, "WaitingForFloor", "")
}

func TestEBSRestartsAnOutdatedPodThatIsNotReady(t *testing.T) {
	i := ebsInstance()
	broken := ebsPod(i, "search", "b", 0, "old", -1)
	pods := replace(ebsFleet(i, "old"), broken.Name, broken)
	// Unready for long, it serves nothing, so it is restarted at the new
	// revision rather than waited for, which would hold the roll that fixes it.
	expect(t, planEBS(i, nil, pods...), ActionDelete, reasonRollNotReady, broken.Name)
	// Merely starting, it is waited for.
	broken.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	expect(t, planEBS(i, nil, pods...), ActionWait, "WaitingForPodToSettle", broken.Name)
	// While another Pod starts, it waits too: one disruption at a time.
	broken.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	starting := justReady(ebsPod(i, "ingest", "a", 0, "new", 2))
	pods = replace(pods, starting.Name, starting)
	if got := planEBS(i, nil, pods...); got.Kind == ActionDelete {
		t.Fatalf("restarted while another Pod starts: %+v", got)
	}
	pods = replace(pods, starting.Name, ebsPod(i, "ingest", "a", 0, "old", 2))
	// At the new revision it is waited for.
	broken.Labels[LabelRevision] = "new"
	expect(t, planEBS(i, nil, pods...), ActionWait, "WaitingForPodToSettle", broken.Name)
}

func TestEBSStartsAWantedSlotWhileAnotherNodeLeaves(t *testing.T) {
	i := ebsInstance()
	fleet := ebsFleet(i, "new")
	i.Spec.Search.Zones[1].Replicas = 1
	leaving := ebsPod(i, "search", "c", 1, "new", 2)
	leaving.Annotations = map[string]string{AnnotationEvacuation: evacuationRequested}
	pods := replace(replace(fleet, leaving.Name, leaving), SlotName(i, "search", "c", 0), nil)
	if len(pods) != len(fleet)-1 {
		t.Fatalf("%d Pods", len(pods))
	}
	got := planEBS(i, nil, pods...)
	if got.Kind != ActionCreate || got.Zone != "c" || got.Slot != 0 {
		t.Fatalf("got %+v, want slot 0 of search c started", got)
	}
}

func TestEBSRollsAWantedPodLeftMarkedForEvacuation(t *testing.T) {
	i := ebsInstance()
	// A scale-in undone: the slot is wanted again, and its node drained.
	kept := ebsPod(i, "search", "c", 1, "new", 2)
	kept.Annotations = map[string]string{AnnotationEvacuation: evacuationDrained}
	pods := replace(ebsFleet(i, "new"), kept.Name, kept)
	expect(t, planEBS(i, nil, pods...), ActionDelete, reasonRollInPlace, kept.Name)
}

func TestEBSRollsSearchOnlyAfterEveryWriter(t *testing.T) {
	i := ebsInstance()
	var pods []*corev1.Pod
	for _, p := range ebsFleet(i, "new") {
		if p.Labels[LabelRole] == "search" {
			p.Labels[LabelRevision] = "old"
		}
		pods = append(pods, p)
	}
	expect(t, planEBS(i, nil, pods...), ActionDelete, reasonRollInPlace, SlotName(i, "search", "b", 0))
}

func TestEBSRollKeepsTheZoneFloor(t *testing.T) {
	i := ebsInstance()
	pods := replace(ebsFleet(i, "old"), SlotName(i, "ingest", "a", 1), nil)
	pods = append(pods, ebsPod(i, "ingest", "a", 1, "new", -1))
	// The fresh Pod is not settled: the instance waits rather than take the
	// zone's last serving node.
	expect(t, planEBS(i, nil, pods...), ActionWait, "WaitingForPodToSettle", "")
}

func TestEBSEvacuatesTheHighestSlotNoLongerWantedThenRemovesIt(t *testing.T) {
	i := ebsInstance()
	pods := ebsFleet(i, "new")
	i.Spec.Search.Zones[1].Replicas = 0
	got := planEBS(i, nil, pods...)
	if got.Kind != ActionEvacuate || got.Pod.Name != SlotName(i, "search", "c", 1) {
		t.Fatalf("got %+v, want an evacuation of search c slot 1, the highest", got)
	}
	// Once one is under way it is followed, and no second one starts.
	leaving := ebsPod(i, "search", "c", 1, "new", 2)
	leaving.Annotations = map[string]string{AnnotationEvacuation: evacuationRequested}
	pods = replace(pods, leaving.Name, leaving)
	expect(t, planEBS(i, nil, pods...), ActionEvacuate, "LeavingNode", leaving.Name)
	leaving.Annotations[AnnotationEvacuation] = evacuationDrained
	expect(t, planEBS(i, nil, pods...), ActionDelete, reasonEvacuated, leaving.Name)
}

func TestEBSRemovesAnAbandonedLeavingPodWithoutEvacuating(t *testing.T) {
	i := ebsInstance()
	gone := ebsPod(i, "search", "c", 1, "new", -1)
	gone.Annotations = map[string]string{AnnotationAbandon: "true"}
	pods := replace(ebsFleet(i, "new"), gone.Name, gone)
	// While its slot is wanted the annotation means nothing.
	expect(t, planEBS(i, nil, pods...), ActionWait, "WaitingForPodToSettle", gone.Name)
	i.Spec.Search.Zones[1].Replicas = 1
	expect(t, planEBS(i, nil, pods...), ActionDelete, reasonAbandoned, gone.Name)
}

func TestEBSReplacesALostDiskBeforeAnythingElse(t *testing.T) {
	i := ebsInstance()
	victim := ebsPod(i, "search", "b", 1, "old", -1)
	pods := replace(ebsFleet(i, "old"), victim.Name, victim)
	lost := map[string]bool{SlotClaimName(i, "search", "b", 1, v1alpha2.LocalCopiesVolumeName): true}
	got := planEBS(i, lost, pods...)
	expect(t, got, ActionReplaceDisk, "Lost", victim.Name)
	if got.Slot != 1 {
		t.Fatalf("slot %d", got.Slot)
	}
}

func TestEBSReplacesLostDisksOneSlotAtATime(t *testing.T) {
	i := ebsInstance()
	other := ebsPod(i, "search", "c", 0, "new", -1)
	pods := replace(replace(ebsFleet(i, "new"), SlotName(i, "search", "b", 1), nil), other.Name, other)
	lost := map[string]bool{
		SlotClaimName(i, "search", "b", 1, v1alpha2.LocalCopiesVolumeName): true,
		SlotClaimName(i, "search", "c", 0, v1alpha2.LocalCopiesVolumeName): true,
	}
	// The first replaced slot starts again before anything else.
	got := planEBS(i, lost, pods...)
	if got.Kind != ActionCreate || got.Zone != "b" || got.Slot != 1 {
		t.Fatalf("got %+v, want slot 1 of search b started", got)
	}
	// While its new Pod starts on its new disk, the second lost disk waits.
	delete(lost, SlotClaimName(i, "search", "b", 1, v1alpha2.LocalCopiesVolumeName))
	fresh := ebsPod(i, "search", "b", 1, "new", -1)
	fresh.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	pods = append(pods, fresh)
	if got := planEBS(i, lost, pods...); got.Kind == ActionReplaceDisk {
		t.Fatalf("replaced a second disk while the first slot starts: %+v", got)
	}
	// Once it is up, the second goes.
	fresh.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(now.Add(-time.Hour))}}
	expect(t, planEBS(i, lost, pods...), ActionReplaceDisk, "Lost", other.Name)
}

func TestEBSReplacesTwoDisksLostAtOnceInTurn(t *testing.T) {
	i := ebsInstance()
	a := ebsPod(i, "search", "b", 1, "new", -1)
	b := ebsPod(i, "search", "c", 0, "new", -1)
	a.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	b.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	pods := replace(replace(ebsFleet(i, "new"), a.Name, a), b.Name, b)
	lost := map[string]bool{
		SlotClaimName(i, "search", "b", 1, v1alpha2.LocalCopiesVolumeName): true,
		SlotClaimName(i, "search", "c", 0, v1alpha2.LocalCopiesVolumeName): true,
	}
	// Neither unready Pod holds the other's replacement.
	expect(t, planEBS(i, lost, pods...), ActionReplaceDisk, "Lost", a.Name)
	// A Pod stuck unready for long does not hold it either; one starting does.
	delete(lost, SlotClaimName(i, "search", "b", 1, v1alpha2.LocalCopiesVolumeName))
	a.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	expect(t, planEBS(i, lost, pods...), ActionReplaceDisk, "Lost", b.Name)
	a.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	if got := planEBS(i, lost, pods...); got.Kind == ActionReplaceDisk {
		t.Fatalf("replaced while another Pod starts: %+v", got)
	}
}

func TestEBSReplacesALostDiskWhileAnotherPodCannotBeScheduled(t *testing.T) {
	i := ebsInstance()
	a := ebsPod(i, "search", "b", 1, "new", -1)
	a.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	// Another Pod has no node to run on: it holds no copies and is not
	// starting, so it does not hold the replacement of a disk already gone.
	stranded := ebsPod(i, "ingest", "a", 0, "new", -1)
	stranded.CreationTimestamp = metav1.NewTime(now.Add(-6 * time.Minute))
	stranded.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		LastTransitionTime: metav1.NewTime(now.Add(-6 * time.Minute))}}
	pods := replace(replace(ebsFleet(i, "new"), a.Name, a), stranded.Name, stranded)
	lost := map[string]bool{SlotClaimName(i, "search", "b", 1, v1alpha2.LocalCopiesVolumeName): true}
	expect(t, planEBS(i, lost, pods...), ActionReplaceDisk, "Lost", a.Name)
	// One waiting a short while, as for a node an autoscaler brings up,
	// still holds it.
	stranded.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-time.Minute))
	expect(t, planEBS(i, lost, pods...), ActionWait, "WaitingToReplaceLostDisk", stranded.Name)
	// A Pod scheduled and starting still holds it, and the status names it.
	stranded.Status.Conditions = nil
	got := planEBS(i, lost, pods...)
	expect(t, got, ActionWait, "WaitingToReplaceLostDisk", stranded.Name)
}

func TestEBSMovesPodsFromBeforeTheModeOneAtATime(t *testing.T) {
	i := ebsInstance()
	var pods []*corev1.Pod
	for _, p := range ebsFleet(i, "old") {
		delete(p.Labels, LabelSlot)
		p.Name = "gen-" + p.Name
		pods = append(pods, p)
	}
	// Pods without a slot are not wanted: each is evacuated and removed one
	// at a time, and a slot is started first whenever the leaving Pod's
	// zone would otherwise serve fewer than its replicas: a drained node
	// takes no new quorum log epochs, so a zone left with none holds the
	// writes that need a peer there.
	got := planEBS(i, nil, pods...)
	if got.Kind != ActionCreate || got.Reason != "BeforeLeaving" || got.Slot != 0 {
		t.Fatalf("got %+v, want a slot started before the first Pod leaves", got)
	}
	role, zone := got.Role, got.Zone
	pods = append(pods, ebsPod(i, role, zone, 0, "new", 2))
	got = planEBS(i, nil, pods...)
	if got.Kind != ActionEvacuate || got.Zone != zone || got.Role != role {
		t.Fatalf("got %+v, want a Pod of %s/%s evacuated once its slot serves", got, role, zone)
	}
	// Once it is gone, the zone's other old Pod waits for the next slot.
	pods = replace(pods, got.Pod.Name, nil)
	got = planEBS(i, nil, pods...)
	if got.Kind != ActionCreate || got.Reason != "BeforeLeaving" || got.Role != role || got.Zone != zone || got.Slot != 1 {
		t.Fatalf("got %+v, want %s/%s slot 1 started before its second old Pod leaves", got, role, zone)
	}
}

func TestEBSStartsASlotBeforeTheOnlyNodeOfAZoneLeaves(t *testing.T) {
	i := ebsInstance()
	for _, role := range i.Spec.Roles() {
		for z := range i.Spec.Pool(role).Zones {
			i.Spec.Pool(role).Zones[z].Replicas, i.Spec.Pool(role).Zones[z].MinServing = 1, 0
		}
	}
	old := ebsPod(i, "search", "c", 0, "old", 2)
	delete(old.Labels, LabelSlot)
	old.Name = "gen-" + old.Name
	pods := replace(ebsFleet(i, "new"), SlotName(i, "search", "c", 0), old)
	got := planEBS(i, nil, pods...)
	if got.Kind != ActionCreate || got.Reason != "BeforeLeaving" || got.Role != "search" || got.Zone != "c" || got.Slot != 0 {
		t.Fatalf("got %+v, want search c slot 0 started before its zone's only node leaves", got)
	}
}

func TestEBSNodeSettingsTakeTheLocalCopyDiskInsteadOfThePageCache(t *testing.T) {
	i := ebsInstance()
	got := fileSettings(t, NodeConfig(i, "search"))
	if got["serverless.node.local_copy_dir"] != localCopiesNodeDir {
		t.Fatalf("local_copy_dir %q", got["serverless.node.local_copy_dir"])
	}
	for _, key := range []string{"serverless.node.page_cache_dir", "serverless.node.page_cache_bytes", "serverless.node.page_cache_keep"} {
		if _, ok := got[key]; ok {
			t.Fatalf("%s rendered beside local copies; the node refuses both", key)
		}
	}
	if err := Validate(i); err != nil {
		t.Fatal(err)
	}
	// Outside mode EBS the branch-only keys are still refused.
	s := testInstance()
	s.Spec.NodeSettings["serverless.node.local_copy_dir"] = "/x"
	if err := Validate(s); err == nil {
		t.Fatal("local_copy_dir accepted outside mode EBS")
	}
}

func TestEBSValidation(t *testing.T) {
	for name, change := range map[string]func(*v1alpha2.OpenSearchServerless) string{
		"two zones": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "b", Replicas: 2}}
			return "at least 3 zones"
		},
		"search in one zone": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.Ingest.Zones = append(i.Spec.Ingest.Zones, v1alpha2.Zone{Name: "c", Replicas: 1})
			i.Spec.Search.Zones[1].Replicas = 0
			return "only search nodes hold copies"
		},
		"no search pool": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.Ingest.Zones = append(i.Spec.Ingest.Zones, v1alpha2.Zone{Name: "c", Replicas: 1})
			i.Spec.Search = nil
			return "the search pool has 0 Pods in 0 zones"
		},
		"more copies than search Pods": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.copies.min": {Raw: []byte(`"6"`)}}
			return "at least 6 Pods"
		},
		"as many copies as search Pods plus a writer": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.copies.min": {Raw: []byte("5")}}
			return "at least 5 Pods"
		},
		"one copy still needs two": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.Ingest.Zones = append(i.Spec.Ingest.Zones, v1alpha2.Zone{Name: "c", Replicas: 1})
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.copies.min": {Raw: []byte("1")}}
			i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "b", Replicas: 1}}
			return "needs 2 copies"
		},
		"a shrink of a pool already short": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.Ingest.Zones = append(i.Spec.Ingest.Zones, v1alpha2.Zone{Name: "c", Replicas: 1})
			i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "b", Replicas: 1}}
			i.Status.Search = &v1alpha2.PoolStatus{Zones: []v1alpha2.ZoneStatus{{Name: "b", Desired: 2}}}
			return "the search pool has 1 Pods in 1 zones"
		},
		"more zones than search zones": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.copies.min": {Raw: []byte("3")}, "serverless.copies.min_zones": {Raw: []byte("3")}}
			return "in at least 3 zones"
		},
		"a fixed setting": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.copies.holder.enabled": {Raw: []byte("false")}}
			return "follows storage.mode EBS"
		},
		"a zone at zero replicas": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.Search.Zones[1].Replicas = 0
			return "at least 3 zones"
		},
		"a floor that stops a roll": func(i *v1alpha2.OpenSearchServerless) string {
			i.Spec.Search.Zones[0].MinServing = 2
			return "minServing (2) must be below replicas (2)"
		},
		"a disk too small for its quorum log": func(i *v1alpha2.OpenSearchServerless) string {
			q := resource.MustParse("10Gi")
			i.Spec.Storage.LocalCopies.Size = resource.MustParse("11Gi")
			i.Spec.Storage.LocalCopies.QuorumLogSize = &q
			return "leaves"
		},
	} {
		t.Run(name, func(t *testing.T) {
			i := ebsInstance()
			want := change(i)
			if err := Validate(i); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("got %v, want %q", err, want)
			}
		})
	}
}

func TestEBSAllowsCopiesTheSearchPoolCanHold(t *testing.T) {
	i := ebsInstance()
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.copies.min": {Raw: []byte("3")}}
	if err := Validate(i); err != nil {
		t.Fatalf("3 copies in 2 zones on 4 search Pods in 2 zones: %v", err)
	}
}

func TestEBSKeepsReconcilingARunningPoolAlreadyShortOfHolders(t *testing.T) {
	i := ebsInstance()
	i.Spec.Ingest.Zones = append(i.Spec.Ingest.Zones, v1alpha2.Zone{Name: "c", Replicas: 1})
	i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "b", Replicas: 2}}
	i.Status.Search = &v1alpha2.PoolStatus{Zones: []v1alpha2.ZoneStatus{{Name: "b", Desired: 2}, {Name: "c", Desired: 0}}}
	if err := Validate(i); err != nil {
		t.Fatalf("a pool already short that does not shrink: %v", err)
	}
	i = ebsInstance()
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.copies.min": {Raw: []byte("9")}}
	if err := Validate(i); err != nil {
		t.Fatalf("a count the node refuses keeps the default: %v", err)
	}
}

func TestEBSDiskBudgets(t *testing.T) {
	i := ebsInstance()
	// A quarter of the smallest disk, at most the node's 64Gi default.
	if got := quorumLogBytes(i); got != 25<<30 {
		t.Fatalf("quorum log %d", got)
	}
	big := resource.MustParse("1Ti")
	i.Spec.Search.LocalCopies = &v1alpha2.PoolLocalCopies{Size: &big}
	if got := quorumLogBytes(i); got != 25<<30 {
		t.Fatalf("quorum log with a bigger search disk %d", got)
	}
	i.Spec.Storage.LocalCopies.Size = resource.MustParse("1Ti")
	if got := quorumLogBytes(i); got != 64<<30 {
		t.Fatalf("quorum log of 1Ti disks %d", got)
	}
	// What is left fits the disk with the filesystem's reserve and headroom.
	capacity := int64(1 << 40)
	if got := localCopyBytes(i, capacity); got+quorumLogBytes(i)+diskHeadroom+capacity/20 > capacity {
		t.Fatalf("budgets overfill the disk: copies %d", got)
	}
	// Once persisted, the derived cap stays when the disks change.
	i.Status.Storage = &v1alpha2.StorageStatus{Mode: v1alpha2.StorageEBS, QuorumLogBytes: 25 << 30}
	if got := quorumLogBytes(i); got != 25<<30 {
		t.Fatalf("persisted quorum log moved to %d", got)
	}
	q := resource.MustParse("8Gi")
	i.Spec.Storage.LocalCopies.QuorumLogSize = &q
	if got := quorumLogBytes(i); got != 8<<30 {
		t.Fatalf("the spec's quorum log size is %d", got)
	}
}

func TestEBSFleetReadyCountsAPoolScaledToZero(t *testing.T) {
	i := ebsInstance()
	i.Status.Ingest = &v1alpha2.PoolStatus{Desired: 4, Ready: 4, Updated: 4}
	i.Status.Search = &v1alpha2.PoolStatus{}
	if !fleetReady(i) {
		t.Fatal("a search pool at zero replicas kept the fleet from being ready")
	}
	i.Status.Ingest = &v1alpha2.PoolStatus{}
	if fleetReady(i) {
		t.Fatal("an instance with no Pod is ready")
	}
	i.Status.Ingest = &v1alpha2.PoolStatus{Desired: 4, Ready: 3, Updated: 4}
	if fleetReady(i) {
		t.Fatal("an unready Pod counted")
	}
}

func TestEBSClusterSettingsComeInTwoSteps(t *testing.T) {
	i := ebsInstance()
	first := ebsClusterSettings(i, true)
	if _, ok := first["serverless.storage.ebs.enabled"]; ok {
		t.Fatal("ebs.enabled sent before the read-at-start settings are persisted")
	}
	for _, key := range []string{"serverless.copies.holder.enabled", "serverless.wal.node_log.quorum.enabled", "serverless.wal.node_log.quorum.replica.enabled", "cluster.routing.allocation.awareness.attributes", "serverless.wal.node_log.quorum.replica.max_bytes", "serverless.lifecycle.stop_drain_millis"} {
		if _, ok := first[key]; !ok {
			t.Fatalf("%s missing", key)
		}
	}
	i.Status.Storage = &v1alpha2.StorageStatus{Mode: v1alpha2.StorageEBS}
	if _, ok := ebsClusterSettings(i, false)["serverless.storage.ebs.enabled"]; ok {
		t.Fatal("ebs.enabled sent before the Pods rolled onto the mode")
	}
	if _, ok := ebsClusterSettings(i, true)["serverless.storage.ebs.enabled"]; !ok {
		t.Fatal("ebs.enabled not sent once the fleet rolled")
	}
	// Once enabled it stays through a roll or an unready Pod: dropping it
	// would PUT null and turn the mode off under existing ebs indices.
	i.Status.Storage.Enabled = true
	if _, ok := ebsClusterSettings(i, false)["serverless.storage.ebs.enabled"]; !ok {
		t.Fatal("ebs.enabled dropped while the fleet is not ready")
	}
	// A default the spec sets is the spec's.
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.lifecycle.stop_drain_millis": {Raw: []byte("3000")}}
	if _, ok := ebsClusterSettings(i, true)["serverless.lifecycle.stop_drain_millis"]; ok {
		t.Fatal("overrode the spec's stop drain")
	}
	if got := string(wantedSettings(i)["serverless.lifecycle.stop_drain_millis"].Raw); got != "3000" {
		t.Fatalf("wanted %s", got)
	}
}

func TestEBSRevisionRollsOnceWhenTheSettingsArePersisted(t *testing.T) {
	i := ebsInstance()
	before := PoolRevisions(i, "")
	i.Status.Storage = &v1alpha2.StorageStatus{Mode: v1alpha2.StorageEBS}
	after := PoolRevisions(i, "")
	i.Status.Storage.Enabled = true
	enabled := PoolRevisions(i, "")
	if before.Combined() == after.Combined() || after.Combined() != enabled.Combined() {
		t.Fatalf("revisions %s %s %s", before.Combined(), after.Combined(), enabled.Combined())
	}
}

func TestEBSPodKeepsItsDiskAndNeverEvacuatesOnStop(t *testing.T) {
	i := ebsInstance()
	p := NodePodInSlot(i, "search", "c", "0123456789abcdef", 1)
	withLocalCopies(i, p, 1, 100<<30)
	if p.Name != SlotName(i, "search", "c", 1) {
		t.Fatalf("name %s", p.Name)
	}
	c := p.Spec.Containers[0]
	if c.Lifecycle != nil {
		t.Fatal("a preStop drain would evacuate the node at every restart")
	}
	mounted := false
	for _, m := range c.VolumeMounts {
		mounted = mounted || (m.Name == v1alpha2.LocalCopiesVolumeName && m.MountPath == localCopiesDir)
	}
	var claim string
	for _, v := range p.Spec.Volumes {
		if v.Name == v1alpha2.LocalCopiesVolumeName && v.PersistentVolumeClaim != nil {
			claim = v.PersistentVolumeClaim.ClaimName
		}
	}
	if !mounted || claim != SlotClaimName(i, "search", "c", 1, v1alpha2.LocalCopiesVolumeName) {
		t.Fatalf("mounted %v claim %q", mounted, claim)
	}
	// The node reads its zone from node.attr.zone, as podArgs passes it;
	// no legacy variable, which the node would only warn about.
	if !strings.Contains(strings.Join(c.Args, " "), "-Enode.attr.zone=c") {
		t.Fatalf("the node is not told its zone: args %v", c.Args)
	}
	for _, e := range c.Env {
		if strings.HasPrefix(e.Name, "OSS_NODE_ATTR_") {
			t.Fatalf("legacy zone variable %s set", e.Name)
		}
	}
	if !strings.Contains(strings.Join(c.Args, " "), "-Eserverless.node.local_copy_bytes=") {
		t.Fatalf("args %v", c.Args)
	}
	for _, tol := range p.Spec.Tolerations {
		if (tol.Key == corev1.TaintNodeNotReady || tol.Key == corev1.TaintNodeUnreachable) && tol.TolerationSeconds != nil {
			t.Fatalf("%s evicts after %d s; a new Pod could not take the disk", tol.Key, *tol.TolerationSeconds)
		}
	}
	if p.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] != "false" {
		t.Fatal("autoscaler may evict")
	}
}

func TestEBSClaimOutlivesTheInstanceAndIsHeldByAFinalizer(t *testing.T) {
	i := ebsInstance()
	claim := localCopiesClaim(i, "search", "c", 1)
	if len(claim.OwnerReferences) != 0 {
		t.Fatal("an owned claim goes with its instance, and with it the only copies")
	}
	if !ourLocalCopies(i, claim) {
		t.Fatal("not recognised as the instance's")
	}
	other := ebsInstance()
	other.Name = "other"
	if ourLocalCopies(other, claim) {
		t.Fatal("another instance's claim taken")
	}
	if claim.Spec.AccessModes[0] != corev1.ReadWriteOncePod {
		t.Fatalf("access %v", claim.Spec.AccessModes)
	}
}

func TestEBSPDBTakesOneNodeAtATime(t *testing.T) {
	i := ebsInstance()
	pdbs := PDBs(i)
	// The eviction API refuses a Pod that two budgets select, so mode EBS
	// renders the instance-wide budget alone.
	if len(pdbs) != 1 {
		t.Fatalf("%d budgets, want 1", len(pdbs))
	}
	only := pdbs[0]
	if only.Spec.MaxUnavailable == nil || only.Spec.MaxUnavailable.IntValue() != 1 || only.Spec.MinAvailable != nil ||
		only.Spec.Selector.MatchLabels[LabelRole] != "" || only.Spec.Selector.MatchLabels[LabelZone] != "" {
		t.Fatalf("instance-wide budget %+v", only.Spec)
	}
	if n := len(PDBs(testInstance())); n < 2 {
		t.Fatalf("mode S3 keeps a budget per role and zone, got %d", n)
	}
}

// In mode EBS a disk holds data, not a cache: a Pod waiting on a disk whose
// zone has no node keeps the disk and stays, for an operator to see.
func TestEBSStrandedPodKeepsItsDisk(t *testing.T) {
	ctx := context.Background()
	i := ebsInstance()
	now := time.Now()
	stuck := ebsPod(i, v1alpha2.RoleSearch, "b", 0, "rev1234567890abcd", 2)
	stuck.Spec.NodeName = ""
	stuck.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: "0/3 nodes are available: 3 node(s) had volume node affinity conflict.",
		LastTransitionTime: metav1.NewTime(now.Add(-time.Hour))}}
	disk := localCopiesClaim(i, v1alpha2.RoleSearch, "b", 0)
	r, _ := claimReconciler(t, nil, i, stuck, disk)
	if err := r.releaseStranded(ctx, i, []*corev1.Pod{stuck}, now); err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{stuck, disk} {
		if err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object)); err != nil {
			t.Fatalf("%s: %v", obj.GetName(), err)
		}
	}
}
