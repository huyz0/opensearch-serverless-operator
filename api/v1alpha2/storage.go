package v1alpha2

import (
	"k8s.io/apimachinery/pkg/api/resource"
)

// Storage modes.
const (
	// StorageS3 keeps every write and segment in the bucket; node disks
	// hold only caches.
	StorageS3 = "S3"
	// StorageEBS gives every node a disk of its own that outlives its Pods,
	// so the instance can serve indices whose writes and segments live on
	// node disks (index.serverless.storage.mode: ebs). Hybrid indices, whose
	// bucket keeps every write, are still the default and still served.
	StorageEBS = "EBS"
)

// LocalCopiesVolumeName names a slot's local-copy volume and claim.
const LocalCopiesVolumeName = "local-copies"

// Storage says where the nodes keep what they hold.
//
// EBS needs a node image built with the node's EBS mode, nodes in at least
// three zones across the pools, and a StorageClass whose volumeBindingMode is
// WaitForFirstConsumer, such as gp3 on the AWS EBS CSI driver or
// pd-balanced on the GCP Persistent Disk CSI driver. Each Pod slot then
// keeps a disk of its own across restarts and rolls, under the same node
// name. The first Pods boot without the mode's cluster settings and roll once
// after they are persisted.
// +kubebuilder:validation:XValidation:rule="self.mode != 'EBS' || has(self.localCopies)",message="mode EBS needs localCopies"
// +kubebuilder:validation:XValidation:rule="self.mode == 'EBS' || !has(self.localCopies)",message="localCopies is for mode EBS"
type Storage struct {
	// Mode is S3 (the default) or EBS. It can change from S3 to EBS, not
	// back: an ebs index's only copies are on the node disks.
	// +optional
	// +kubebuilder:validation:Enum=S3;EBS
	// +kubebuilder:default=S3
	Mode string `json:"mode,omitempty"`
	// LocalCopies is each node's disk in mode EBS.
	// +optional
	LocalCopies *LocalCopies `json:"localCopies,omitempty"`
}

// LocalCopies is the disk each node keeps in mode EBS: copies of commits and
// the node's quorum log replica.
// +kubebuilder:validation:XValidation:rule="quantity(string(self.size)).compareTo(quantity('10Gi')) >= 0",message="localCopies.size is at least 10Gi"
// +kubebuilder:validation:XValidation:rule="!has(self.quorumLogSize) || quantity(string(self.quorumLogSize)).compareTo(quantity('1Gi')) >= 0",message="localCopies.quorumLogSize is at least 1Gi"
// +kubebuilder:validation:XValidation:rule="!has(self.quorumLogSize) || quantity(string(self.quorumLogSize)).isLessThan(quantity(string(self.size)))",message="localCopies.quorumLogSize must be less than size"
// +kubebuilder:validation:XValidation:rule="quantity(string(self.size)).compareTo(quantity(string(oldSelf.size))) >= 0",message="localCopies.size can grow but not shrink: its disks cannot"
// +kubebuilder:validation:XValidation:rule="has(self.storageClassName) == has(oldSelf.storageClassName) && (!has(self.storageClassName) || self.storageClassName == oldSelf.storageClassName)",message="localCopies.storageClassName cannot change: the disks hold the only copies of ebs indices"
// +kubebuilder:validation:XValidation:rule="has(self.quorumLogSize) == has(oldSelf.quorumLogSize) && (!has(self.quorumLogSize) || quantity(string(self.quorumLogSize)).compareTo(quantity(string(oldSelf.quorumLogSize))) == 0)",message="localCopies.quorumLogSize cannot change"
type LocalCopies struct {
	// StorageClassName names the disks' class. Unset, the cluster's default
	// class. It must bind WaitForFirstConsumer. Use reclaimPolicy Retain:
	// a disk deleted by mistake is then still there to bind again.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	StorageClassName *string `json:"storageClassName,omitempty"`
	// Size is each disk's size; a pool may set its own. It can grow, where
	// the class allows expansion, but not shrink.
	// +required
	Size resource.Quantity `json:"size"`
	// QuorumLogSize is the part of each disk the node's quorum log replica
	// may use. Default a quarter of the smallest pool disk when the mode is
	// first persisted, at most 64Gi, then kept (status.storage.quorumLogBytes).
	// +optional
	QuorumLogSize *resource.Quantity `json:"quorumLogSize,omitempty"`
	// ReplaceLost replaces a slot's disk once Kubernetes reports it lost:
	// its claim is in phase Lost or its PersistentVolume is gone. The slot's
	// next Pod starts on an empty disk under the same node name and copies
	// back what the lost disk held. Only those two signals count; a disk
	// that fails to attach is waited for. One slot at a time. Default true.
	// +optional
	ReplaceLost *bool `json:"replaceLost,omitempty"`
}

// PoolLocalCopies overrides the instance's local-copy disk for one pool.
// +kubebuilder:validation:XValidation:rule="!has(self.size) || quantity(string(self.size)).compareTo(quantity('10Gi')) >= 0",message="localCopies.size is at least 10Gi"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.size) || (has(self.size) && quantity(string(self.size)).compareTo(quantity(string(oldSelf.size))) >= 0)",message="a pool's localCopies.size can grow but not shrink or be removed"
type PoolLocalCopies struct {
	// Size is this pool's disk size instead of spec.storage.localCopies.size.
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
}

// StorageStatus records the storage mode the cluster has been told of.
type StorageStatus struct {
	// Mode is the mode whose cluster settings are persisted; the Pods roll
	// once when it changes.
	// +optional
	Mode string `json:"mode,omitempty"`
	// Enabled is whether serverless.storage.ebs.enabled is persisted, so
	// ebs indices may be created.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// QuorumLogBytes is the quorum log replica cap persisted with the mode,
	// kept when spec.storage.localCopies.quorumLogSize is unset so a change
	// of disk sizes does not move it.
	// +optional
	QuorumLogBytes int64 `json:"quorumLogBytes,omitempty"`
}

// StorageMode is the spec's storage mode, S3 when unset.
func (s *OpenSearchServerlessSpec) StorageMode() string {
	if s.Storage == nil || s.Storage.Mode == "" {
		return StorageS3
	}
	return s.Storage.Mode
}

// EBS is whether the instance runs in mode EBS.
func (s *OpenSearchServerlessSpec) EBS() bool {
	return s.StorageMode() == StorageEBS && s.Storage.LocalCopies != nil
}

// LocalCopiesSize is a pool's local-copy disk size in mode EBS.
func (s *OpenSearchServerlessSpec) LocalCopiesSize(role string) resource.Quantity {
	if p := s.Pool(role); p != nil && p.LocalCopies != nil && p.LocalCopies.Size != nil {
		return *p.LocalCopies.Size
	}
	if s.Storage != nil && s.Storage.LocalCopies != nil {
		return s.Storage.LocalCopies.Size
	}
	return resource.Quantity{}
}

// ReplacesLost is whether a lost local-copy disk is replaced.
func (s *OpenSearchServerlessSpec) ReplacesLost() bool {
	if s.Storage == nil || s.Storage.LocalCopies == nil || s.Storage.LocalCopies.ReplaceLost == nil {
		return true
	}
	return *s.Storage.LocalCopies.ReplaceLost
}
