package rust

import (
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// LabelSlot is the slot of a Pod or claim of a Persistent page cache.
const LabelSlot = "serverless.opensearch.org/slot"

// LabelVolume names which of a slot's volumes a claim is.
const LabelVolume = "serverless.opensearch.org/volume"

// cacheVolumeName is the page-cache volume of a Pod and of a slot.
const cacheVolumeName = "cache"

// noSlot is the slot of a Pod whose pool keeps no disk per slot.
const noSlot = -1

// SlotName names the Pod of a role/zone slot. The Pod's name
// is its node.name, so the node in a slot keeps its id, and with it the
// shards placement gives it, across every Pod the slot runs.
func SlotName(instance *v1alpha2.OpenSearchServerless, role, zone string, slot int) string {
	return instance.Name + "-" + role + "-" + shortHash(zone) + "-" + strconv.Itoa(slot)
}

// podSlot is the slot a Pod's label says it runs in, or noSlot. The label
// only orders removals; which slots are held is read from Pod names.
func podSlot(pod *corev1.Pod) int {
	if v, ok := pod.Labels[LabelSlot]; ok {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return noSlot
}

// heldSlot is the slot a Pod of the role and zone holds by its name, or
// noSlot: the name is the slot's, whatever its labels say, so it is what
// keeps a second Pod out.
func heldSlot(instance *v1alpha2.OpenSearchServerless, role, zone string, pod *corev1.Pod) int {
	prefix := SlotName(instance, role, zone, 0)
	prefix = prefix[:len(prefix)-1]
	rest, ok := strings.CutPrefix(pod.Name, prefix)
	if !ok {
		return noSlot
	}
	n, err := strconv.Atoi(rest)
	if err != nil || n < 0 || strconv.Itoa(n) != rest {
		return noSlot
	}
	return n
}

// freeSlot is the lowest slot no Pod of the group holds. A Pod holds its
// slot until its object is gone, terminating or lost included: its process
// may still run behind a partitioned kubelet, and its disk may still be
// attached. A roll's surge Pod so takes slot replicas, the spare, and each
// later one the slot of the Pod retired before it, whose disk is warm.
func freeSlot(instance *v1alpha2.OpenSearchServerless, role, zone string, pods []*corev1.Pod) int {
	held := map[int]bool{}
	for _, pod := range pods {
		if s := heldSlot(instance, role, zone, pod); s != noSlot {
			held[s] = true
		}
	}
	slot := 0
	for held[slot] {
		slot++
	}
	return slot
}

// cacheVolumeSize is the size of a pool's page-cache volume: the tier plus a
// tenth for the filesystem (ext4 keeps 5% for root, which the node is not)
// and the tier's index, plus 1Gi, rounded up to whole Gi.
func cacheVolumeSize(pool *v1alpha2.Pool) resource.Quantity {
	const gi = int64(1 << 30)
	tier := pageCacheBytes(pool)
	want := tier + tier/10 + gi
	return *resource.NewQuantity((want+gi-1)/gi*gi, resource.BinarySI)
}

// cacheVolume is the Pod volume the page-cache tier lives in: an emptyDir
// sized for it, a generic ephemeral volume, or the slot's claim.
func cacheVolume(instance *v1alpha2.OpenSearchServerless, role, zone string, slot int) corev1.Volume {
	pool := instance.Spec.Pool(role)
	size := cacheVolumeSize(pool)
	switch pool.VolumeType() {
	case v1alpha2.PageCachePersistent:
		return corev1.Volume{Name: cacheVolumeName, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
			ClaimName: SlotClaimName(instance, role, zone, slot, cacheVolumeName)}}}
	default:
		return corev1.Volume{Name: cacheVolumeName, VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{
			VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
				ObjectMeta: objectMetaLabels(instance, map[string]string{LabelRole: role, LabelZone: zone}),
				Spec:       claimSpec(pool, size, corev1.ReadWriteOnce),
			}}}}
	}
}

// objectMetaLabels is the labels every instance object carries, plus these.
func objectMetaLabels(instance *v1alpha2.OpenSearchServerless, labels map[string]string) metav1.ObjectMeta {
	all := baseLabels(instance)
	for k, v := range labels {
		all[k] = v
	}
	return metav1.ObjectMeta{Labels: all}
}

func claimSpec(pool *v1alpha2.Pool, size resource.Quantity, mode corev1.PersistentVolumeAccessMode) corev1.PersistentVolumeClaimSpec {
	return corev1.PersistentVolumeClaimSpec{
		AccessModes:      []corev1.PersistentVolumeAccessMode{mode},
		StorageClassName: pool.StorageClassName(),
		Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: size}},
	}
}

// SlotClaimName names the claim of one volume of a slot.
func SlotClaimName(instance *v1alpha2.OpenSearchServerless, role, zone string, slot int, volume string) string {
	return SlotName(instance, role, zone, slot) + "-" + volume
}

// SlotClaim is the claim of one named volume of a role/zone slot, kept
// across the slot's Pods. ReadWriteOncePod: only one Pod at a time may use
// the slot's disk, even two on one Kubernetes node.
func SlotClaim(instance *v1alpha2.OpenSearchServerless, role, zone string, slot int, volume string, size resource.Quantity, class *string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: objectMeta(instance, SlotClaimName(instance, role, zone, slot, volume),
			map[string]string{LabelRole: role, LabelZone: zone, LabelSlot: strconv.Itoa(slot), LabelVolume: volume}),
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod},
			StorageClassName: class,
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: size}},
		},
	}
}

// SlotClaims are the claims a role/zone slot keeps, one per volume that
// outlives its Pods; none for a pool whose Pods keep nothing.
func SlotClaims(instance *v1alpha2.OpenSearchServerless, role, zone string, slot int) []*corev1.PersistentVolumeClaim {
	pool := instance.Spec.Pool(role)
	var claims []*corev1.PersistentVolumeClaim
	if pool.VolumeType() == v1alpha2.PageCachePersistent {
		claims = append(claims, SlotClaim(instance, role, zone, slot, cacheVolumeName, cacheVolumeSize(pool), pool.StorageClassName()))
	}
	return claims
}

// surplusClaims are the claims of a Persistent page cache no Pod holds and
// none will soon: of a role or zone no longer in the spec, of a pool no
// longer Persistent, or of a slot past the spare (replicas). They are
// deleted; a Pod that still mounts one keeps it until the Pod goes.
func surplusClaims(instance *v1alpha2.OpenSearchServerless, claims []*corev1.PersistentVolumeClaim, pods []*corev1.Pod) []*corev1.PersistentVolumeClaim {
	held := map[string]bool{}
	for _, pod := range pods {
		for _, v := range pod.Spec.Volumes {
			if v.PersistentVolumeClaim != nil {
				held[v.PersistentVolumeClaim.ClaimName] = true
			}
		}
	}
	var out []*corev1.PersistentVolumeClaim
	for _, claim := range claims {
		if held[claim.Name] || claim.DeletionTimestamp != nil {
			continue
		}
		slotLabel, slotted := claim.Labels[LabelSlot]
		if !slotted {
			// A generic ephemeral volume's claim: its Pod owns it.
			continue
		}
		role, zoneName := claim.Labels[LabelRole], claim.Labels[LabelZone]
		slot, err := strconv.Atoi(slotLabel)
		zone, inSpec := instance.Spec.Pool(role).Zone(zoneName)
		keep := false
		// Slots 0..replicas: the spare (replicas) is where a roll's surge
		// Pod goes. A zone scaled to zero keeps no disk.
		if err == nil && inSpec && slot >= 0 && zone.Replicas > 0 && slot <= int(zone.Replicas) {
			for _, want := range SlotClaims(instance, role, zoneName, slot) {
				keep = keep || claim.Name == want.Name
			}
		}
		if !keep {
			out = append(out, claim)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
