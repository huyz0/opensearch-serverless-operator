package rust

import (
	_ "embed"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// Storage mode EBS: every node keeps a disk of its own (the slot's
// local-copy claim) across restarts and rolls, under the same node name.
// The node keeps copies of other nodes' commits and its quorum log replica
// there (serverless.node.local_copy_dir). Design: docs/design/ebs-mode.md.

const (
	// localCopiesDir is where a Pod mounts its slot's local-copy disk. The
	// node's directory is one level down: a mount point's lost+found and
	// its root are not the node's to manage.
	localCopiesDir       = dataDir + "/local-copies"
	localCopiesNodeDir   = localCopiesDir + "/node"
	localCopiesFinalizer = "serverless.opensearch.org/local-copies"

	// AnnotationAbandon on a Pod lets the operator remove its slot without
	// evacuating it first, for a node that can never drain, such as one in
	// a zone that is gone. What its disk held is copied back from the other
	// copies by the nodes' repair, where one is left.
	AnnotationAbandon = "serverless.opensearch.org/abandon"
	// AnnotationEvacuation on a Pod records how far its evacuation is:
	// requested, then drained. The node does not persist a drain, so the
	// record lets the operator ask again after a restart, and keeps it from
	// choosing a second node to evacuate.
	AnnotationEvacuation = "serverless.opensearch.org/evacuation"
	// AnnotationReleased on a local-copy claim records why its disk may go:
	// drained or abandoned. Only a released claim is ever deleted.
	AnnotationReleased = "serverless.opensearch.org/released"

	evacuationRequested = "requested"
	evacuationDrained   = "drained"
	releasedDrained     = "drained"
	releasedAbandoned   = "abandoned"
	releasedLost        = "lost"

	// fsReserve is what a filesystem keeps of a disk: ext4 keeps 5% for
	// root, which the node does not run as.
	fsReservePercent = 5
	// diskHeadroom is left free on every disk beyond the node's budgets.
	diskHeadroom = int64(1 << 30)
	// maxQuorumLog is the node's default quorum log replica cap.
	maxQuorumLog = int64(64 << 30)
	// stopDrainMillis is how long a stopping node answers not ready before
	// it retires, so the Services drop it: in mode EBS the Pods have no
	// preStop drain, which would start an evacuation.
	stopDrainMillis = 15000
	// nodeLeftDelay is the repair's grace after a node's lease lapses. A
	// roll restarts one node in place, which must come back within it.
	nodeLeftDelay = "5m"
)

//go:embed ebs_node_settings.txt
var ebsNodeSettingsTable string

// ebsNodeSettings are node-local keys of mode EBS that the node image of
// runtime/NODE_REF does not read yet: they come with the node's EBS mode.
var ebsNodeSettings = func() map[string]bool {
	known := map[string]bool{}
	for _, line := range strings.Split(ebsNodeSettingsTable, "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			known[line] = true
		}
	}
	return known
}()

// ebsFixedSettings are the cluster settings mode EBS needs. The node reads
// all but storage.ebs.enabled at start, so they are persisted first and the
// Pods roll once; storage.ebs.enabled is refused until every live node
// serves the mode, so it is sent only after that roll.
var ebsFixedSettings = []string{
	"cluster.routing.allocation.awareness.attributes",
	"serverless.copies.holder.enabled",
	"serverless.wal.node_log.quorum.replica.enabled",
	"serverless.wal.node_log.quorum.enabled",
	"serverless.wal.node_log.quorum.replica.max_bytes",
	"serverless.storage.ebs.enabled",
}

// ebsDefaultSettings are set in mode EBS unless spec.clusterSettings sets them.
var ebsDefaultSettings = map[string]string{
	"serverless.lifecycle.stop_drain_millis":                          strconv.Itoa(stopDrainMillis),
	"cluster.routing.allocation.unassigned.node_left.delayed_timeout": strconv.Quote(nodeLeftDelay),
}

// quorumLogBytes is the node's quorum log replica cap: the spec's, else
// the one persisted with the mode, else a quarter of the smallest pool
// disk, at most the node's default.
func quorumLogBytes(instance *v1alpha2.OpenSearchServerless) int64 {
	spec := &instance.Spec
	if q := spec.Storage.LocalCopies.QuorumLogSize; q != nil {
		return q.Value()
	}
	if s := instance.Status.Storage; s != nil && s.QuorumLogBytes > 0 {
		return s.QuorumLogBytes
	}
	smallest := int64(-1)
	for _, role := range spec.Roles() {
		size := spec.LocalCopiesSize(role)
		if v := size.Value(); smallest < 0 || v < smallest {
			smallest = v
		}
	}
	return min(smallest/4, maxQuorumLog)
}

// localCopyBytes is how much of a disk of capacity bytes the node may fill
// with copies: what the filesystem leaves, less the quorum log's cap and the
// headroom.
func localCopyBytes(instance *v1alpha2.OpenSearchServerless, capacity int64) int64 {
	return capacity*(100-fsReservePercent)/100 - quorumLogBytes(instance) - diskHeadroom
}

// validateEBS checks what the API server cannot: zones, disk budgets and
// the cluster settings the mode owns.
func validateEBS(instance *v1alpha2.OpenSearchServerless) error {
	spec := &instance.Spec
	if !spec.EBS() {
		return nil
	}
	zones := map[string]bool{}
	for _, role := range spec.Roles() {
		for _, z := range spec.Pool(role).Zones {
			if z.Replicas == 0 {
				continue
			}
			zones[z.Name] = true
			if z.MinServing >= z.Replicas {
				// A roll restarts a Pod in place, with no surge, so the
				// zone serves one fewer while it does.
				return fmt.Errorf("%s zone %s: in storage.mode EBS a roll restarts each Pod in place, so minServing (%d) must be below replicas (%d)", role, z.Name, z.MinServing, z.Replicas)
			}
		}
		size := spec.LocalCopiesSize(role)
		if left := localCopyBytes(instance, size.Value()); left < 1<<30 {
			return fmt.Errorf("storage.localCopies: a %s disk of %s leaves %d bytes for copies once the filesystem, the quorum log (%d bytes) and 1Gi of headroom are taken; give it at least 1Gi", role, size.String(), left, quorumLogBytes(instance))
		}
	}
	if len(zones) < 3 {
		return fmt.Errorf("storage.mode EBS spreads copies and quorum log peers across zones and needs nodes in at least 3 zones; the pools name %d", len(zones))
	}
	if err := validateHolders(instance); err != nil {
		return err
	}
	for _, key := range ebsFixedSettings {
		if _, set := spec.ClusterSettings[key]; set {
			return fmt.Errorf("clusterSettings: %s follows storage.mode EBS and cannot be set", key)
		}
	}
	return nil
}

// validateHolders checks that the search pool can hold every commit's
// copies. Only search nodes hold copies of other nodes' commits. A commit of
// an ebs index needs serverless.copies.min copies (never fewer than 2) across
// serverless.copies.min_zones zones (at most the copies). A writer's own copy
// counts, but an evacuation asks for all of them from search nodes, so the
// pool needs that many Pods across that many zones; with fewer, writes are
// refused and an evacuation waits until more come back. An index's own
// index.serverless.copies.min is not seen here.
//
// A running instance whose search pool is already short is not stalled by
// this check, which came after it: its spec passes while the pool does not
// shrink below what the status counts.
func validateHolders(instance *v1alpha2.OpenSearchServerless) error {
	spec := &instance.Spec
	copies := max(clusterCount(spec, "serverless.copies.min", 2), ebsMinCopies)
	zonesNeeded := min(clusterCount(spec, "serverless.copies.min_zones", 2), copies)
	zones, pods := searchHolders(spec)
	if zones >= zonesNeeded && pods >= copies {
		return nil
	}
	if had := instance.Status.Search; had != nil {
		hadZones, hadPods := 0, 0
		for _, z := range had.Zones {
			if z.Desired > 0 {
				hadZones++
				hadPods += int(z.Desired)
			}
		}
		if hadZones > 0 && (hadZones < zonesNeeded || hadPods < copies) && zones >= hadZones && pods >= hadPods {
			return nil
		}
	}
	return fmt.Errorf("storage.mode EBS: only search nodes hold copies, and a commit needs %d copies in %d zones, all on search nodes while a node evacuates; the search pool has %d Pods in %d zones, so it needs Pods in at least %d zones and at least %d Pods", copies, zonesNeeded, pods, zones, zonesNeeded, copies)
}

// searchHolders counts the search pool's zones with Pods, and its Pods.
func searchHolders(spec *v1alpha2.OpenSearchServerlessSpec) (zones, pods int) {
	if spec.Search == nil {
		return 0, 0
	}
	for _, z := range spec.Search.Zones {
		if z.Replicas > 0 {
			zones++
			pods += int(z.Replicas)
		}
	}
	return zones, pods
}

// ebsMinCopies is the fewest copies the node lets an ebs index's commit
// have, whatever serverless.copies.min says.
const ebsMinCopies = 2

// clusterCount is a copy-count cluster setting of the spec, written as a
// number or a string, else def. The node refuses a value outside 1 to 8 and
// keeps the one in force, so such a value counts as def here.
func clusterCount(spec *v1alpha2.OpenSearchServerlessSpec, key string, def int) int {
	raw, ok := spec.ClusterSettings[key]
	if !ok {
		return def
	}
	text := strings.Trim(strings.TrimSpace(string(raw.Raw)), `"`)
	n, err := strconv.Atoi(text)
	if err != nil || n < 1 || n > 8 {
		return def
	}
	return n
}

// ebsClusterSettings are the cluster settings mode EBS persists: the
// read-at-start ones, and storage.ebs.enabled once the Pods have rolled onto
// them (fleetReady). Once persisted, enabled stays: ebs indices may exist,
// and a roll or an unready Pod must not turn the mode off.
func ebsClusterSettings(instance *v1alpha2.OpenSearchServerless, fleetReady bool) map[string]apiextensionsv1.JSON {
	spec := &instance.Spec
	if !spec.EBS() {
		return nil
	}
	raw := func(s string) apiextensionsv1.JSON { return apiextensionsv1.JSON{Raw: []byte(s)} }
	settings := map[string]apiextensionsv1.JSON{
		"cluster.routing.allocation.awareness.attributes":  raw(`"zone"`),
		"serverless.copies.holder.enabled":                 raw("true"),
		"serverless.wal.node_log.quorum.replica.enabled":   raw("true"),
		"serverless.wal.node_log.quorum.enabled":           raw("true"),
		"serverless.wal.node_log.quorum.replica.max_bytes": raw(strconv.FormatInt(quorumLogBytes(instance), 10)),
	}
	for key, value := range ebsDefaultSettings {
		if _, set := spec.ClusterSettings[key]; !set {
			settings[key] = raw(value)
		}
	}
	if status := instance.Status.Storage; status != nil && status.Mode == v1alpha2.StorageEBS && (status.Enabled || fleetReady) {
		settings["serverless.storage.ebs.enabled"] = raw("true")
	}
	return settings
}

// ebsSettingsPersisted is whether the read-at-start settings are on the
// cluster, which every Pod's revision follows.
func ebsSettingsPersisted(instance *v1alpha2.OpenSearchServerless) bool {
	s := instance.Status.Storage
	return instance.Spec.EBS() && s != nil && s.Mode == v1alpha2.StorageEBS
}

// fleetReady is whether every pool runs all its Pods Ready at its revision,
// which, once the settings are persisted, means every node serves mode EBS.
// A pool scaled to zero runs none and counts; the instance needs one Pod.
func fleetReady(instance *v1alpha2.OpenSearchServerless) bool {
	var desired int32
	for _, role := range instance.Spec.Roles() {
		s := instance.Status.PoolStatus(role)
		if s == nil || s.Ready != s.Desired || s.Updated != s.Desired {
			return false
		}
		desired += s.Desired
	}
	return desired > 0
}

// ebsNodeSettingsFor are a pool's node settings in mode EBS. The disk's
// byte budget depends on the slot's disk and is passed per Pod.
func ebsNodeSettingsFor(spec *v1alpha2.OpenSearchServerlessSpec) map[string]string {
	if !spec.EBS() {
		return nil
	}
	return map[string]string{"serverless.node.local_copy_dir": localCopiesNodeDir}
}

// localCopiesClaim is a slot's local-copy claim. It has no owner, so
// deleting the instance, or an operator that does not know it, never takes
// it with it, and a finalizer only this operator removes holds it until
// its slot has been drained or abandoned. A recreated instance of the same
// name takes the claims back.
func localCopiesClaim(instance *v1alpha2.OpenSearchServerless, role, zone string, slot int) *corev1.PersistentVolumeClaim {
	spec := &instance.Spec
	claim := SlotClaim(instance, role, zone, slot, v1alpha2.LocalCopiesVolumeName, spec.LocalCopiesSize(role), spec.Storage.LocalCopies.StorageClassName)
	claim.OwnerReferences = nil
	claim.Finalizers = []string{localCopiesFinalizer}
	return claim
}

// isLocalCopies is whether a claim is a local-copy disk.
func isLocalCopies(claim *corev1.PersistentVolumeClaim) bool {
	return claim.Labels[LabelVolume] == v1alpha2.LocalCopiesVolumeName
}

// ourLocalCopies is whether a local-copy claim belongs to an instance of
// this name: it has no owner, so its labels and finalizer say whose it is.
func ourLocalCopies(instance *v1alpha2.OpenSearchServerless, claim *corev1.PersistentVolumeClaim) bool {
	if !isLocalCopies(claim) || claim.Labels[LabelInstance] != instance.Name {
		return false
	}
	for _, f := range claim.Finalizers {
		if f == localCopiesFinalizer {
			return true
		}
	}
	return false
}

// withLocalCopies adds mode EBS's parts to a slot's Pod: the disk, its byte
// budget from the disk's capacity, no preStop drain (the node's own stop
// drain answers not ready without evacuating, as a preStop drain would),
// tolerations that never evict it from a node that stops answering, and
// annotations that keep autoscalers from moving it.
func withLocalCopies(instance *v1alpha2.OpenSearchServerless, pod *corev1.Pod, slot int, capacity int64) {
	claim := SlotClaimName(instance, pod.Labels[LabelRole], pod.Labels[LabelZone], slot, v1alpha2.LocalCopiesVolumeName)
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: v1alpha2.LocalCopiesVolumeName,
		VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}})
	c := &pod.Spec.Containers[0]
	c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{Name: v1alpha2.LocalCopiesVolumeName, MountPath: localCopiesDir})
	c.Args = append(c.Args, "-Eserverless.node.local_copy_bytes="+strconv.FormatInt(localCopyBytes(instance, capacity), 10))
	c.Lifecycle = nil
	onRoot := corev1.FSGroupChangeOnRootMismatch
	pod.Spec.SecurityContext.FSGroupChangePolicy = &onRoot
	var tolerations []corev1.Toleration
	for _, t := range pod.Spec.Tolerations {
		if t.Effect == corev1.TaintEffectNoExecute && (t.Key == corev1.TaintNodeNotReady || t.Key == corev1.TaintNodeUnreachable) && t.TolerationSeconds != nil {
			// A node that stops answering keeps its Pod: a new Pod could not
			// take the slot's disk while the old one may still hold it.
			t.TolerationSeconds = nil
		}
		tolerations = append(tolerations, t)
	}
	pod.Spec.Tolerations = tolerations
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] = "false"
	pod.Annotations["karpenter.sh/do-not-disrupt"] = "true"
}

// ebsPDB is mode EBS's disruption budget over every node Pod: one at a
// time, whatever its role or zone, since each node holds copies and is a
// quorum log peer of the writers.
func ebsPDB(instance *v1alpha2.OpenSearchServerless) *policyv1.PodDisruptionBudget {
	one := intstr.FromInt32(1)
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: objectMeta(instance, instance.Name+"-nodes", nil),
		Spec: policyv1.PodDisruptionBudgetSpec{MaxUnavailable: &one,
			Selector: &metav1.LabelSelector{MatchLabels: baseLabels(instance)}},
	}
}

// claimCapacity is a claim's provisioned size, or its request before it is
// bound: a disk is made at its request.
func claimCapacity(claim *corev1.PersistentVolumeClaim) int64 {
	if c, ok := claim.Status.Capacity[corev1.ResourceStorage]; ok && !c.IsZero() {
		return c.Value()
	}
	request := claim.Spec.Resources.Requests[corev1.ResourceStorage]
	return request.Value()
}
