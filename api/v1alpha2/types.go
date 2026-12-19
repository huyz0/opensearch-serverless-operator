// Package v1alpha2 defines the Rust-only operator API: an OpenSearchServerless
// instance runs fleets of the Rust oss-node over one S3 bucket.
// +kubebuilder:object:generate=true
// +groupName=serverless.opensearch.org
package v1alpha2

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupVersion is the API group and version of these types.
var GroupVersion = schema.GroupVersion{Group: "serverless.opensearch.org", Version: "v1alpha2"}

// AddToScheme registers the instance types with a Kubernetes scheme.
func AddToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &OpenSearchServerless{}, &OpenSearchServerlessList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

// Role names. Each is a pool of nodes started with that oss-node role.
const (
	RoleIngest = "ingest"
	RoleSearch = "search"
)

// Membership providers the node offers.
const (
	MembershipS3Lease    = "s3-lease"
	MembershipKubernetes = "kubernetes"
)

// PluginsDir is the directory each entry of spec.plugins is copied under, as
// PluginsDir/<name>, so the plugin policy can name its libraries.
const PluginsDir = "/etc/oss-plugins"

// FilesDir is the directory each entry of spec.files is mounted under, as
// FilesDir/<name>.
const FilesDir = "/etc/oss-files"

// LocalReference names an object in the instance namespace.
type LocalReference struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// SecretKeyReference names one key of a Secret in the instance namespace.
type SecretKeyReference struct {
	// +required
	SecretRef LocalReference `json:"secretRef"`
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[-._a-zA-Z0-9]+$`
	Key string `json:"key"`
}

// S3Store is the instance's durable store: an existing bucket the platform
// owns. Bucket and region cannot change once set: a changed one would point
// the running instance at another store.
// Prefix can be set, or removed, but not changed from one value to another
// in one step: a changed one would point the running instance at other
// data. The operator also refuses any value but the prefix in use on an
// instance that runs, so a wrong value is removed and the instance goes on.
// +kubebuilder:validation:XValidation:rule="self.bucket == oldSelf.bucket && self.region == oldSelf.region",message="bucket and region cannot change"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.prefix) || !has(self.prefix) || self.prefix == oldSelf.prefix",message="prefix cannot change from one value to another"
type S3Store struct {
	// Bucket is the existing bucket the instance stores everything in, under
	// its prefix.
	// +required
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`
	Bucket string `json:"bucket"`
	// Region is the bucket's region, used to sign requests.
	// +required
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9-]{0,30}[a-z0-9]$`
	Region string `json:"region"`
	// Endpoint is the S3 endpoint URL with no path, for example
	// https://s3.us-east-1.amazonaws.com. oss-node requires it.
	// +required
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^https?://[^/?#@\s]+/?$`
	Endpoint string `json:"endpoint"`
	// CredentialsSecretRef names an immutable Secret with access-key-id and
	// secret-access-key. The operator pins its UID: pointing this at a new
	// Secret rolls the Pods at once; a Secret replaced under the same name is
	// noticed within about 30 s, but the kubelet may still hand new Pods the
	// old data, so rotate by a new name.
	// +required
	CredentialsSecretRef LocalReference `json:"credentialsSecretRef"`
	// Prefix is the key prefix the instance's data lives under, ending in
	// a slash. Unset, it is the instance's own UID and a slash. Set it to
	// <old-uid>/ to bring a new instance up on the data of a deleted one,
	// after making sure nothing else still runs on that prefix. On an
	// instance that already runs, any value but the prefix in use,
	// status.store.prefix, is refused as InvalidSpec until it is removed.
	// +optional
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9][A-Za-z0-9._-]*(/[A-Za-z0-9][A-Za-z0-9._-]*)*/$`
	Prefix string `json:"prefix,omitempty"`
}

// NetworkPolicy lists who may reach an instance's Pods besides themselves.
type NetworkPolicy struct {
	// Clients may reach the client ports. Empty means any source, including
	// load balancers and host-network Pods.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	Clients []networkingv1.NetworkPolicyPeer `json:"clients,omitempty"`
	// Metrics may reach 9200 to scrape /_prometheus/metrics. 9200 serves the
	// whole API, so these peers can call it too; with security on they
	// still need credentials.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	Metrics []networkingv1.NetworkPolicyPeer `json:"metrics,omitempty"`
}

// Store selects the durable store. Only S3 is supported.
type Store struct {
	// S3 is the bucket and credentials of the store.
	// +required
	S3 S3Store `json:"s3"`
}

// Listener is an extra edge listener on its own port.
type Listener struct {
	// Port is the container port the listener binds, also exposed on the
	// role Services.
	// +required
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// EdgeTLS serves HTTPS on its own port from a kubernetes.io/tls Secret.
type EdgeTLS struct {
	// Port is the container port of the HTTPS listener, also exposed on the
	// role Services.
	// +required
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// SecretRef names a Secret with tls.crt and tls.key.
	// +required
	SecretRef LocalReference `json:"secretRef"`
	// ClientCASecretRef, when set, names a Secret with ca.crt and makes the
	// listener require client certificates signed by it.
	// +optional
	ClientCASecretRef *LocalReference `json:"clientCASecretRef,omitempty"`
	// PlainHTTP says whether the role Services also expose plain HTTP on
	// 9200. Exposed, the default, keeps it there for clients. PodOnly takes
	// it off the Services, so clients reach the instance only over TLS
	// through them (h2c, clear text too, cannot be set with it); the node still serves 9200 on its Pod IP for probes,
	// scraping and the operator's settings PUT, which then goes to a Ready
	// ingest Pod. Pair PodOnly with networkPolicy to keep other Pods off
	// 9200 too.
	// +optional
	// +kubebuilder:validation:Enum=Exposed;PodOnly
	PlainHTTP string `json:"plainHTTP,omitempty"`
}

// PlainHTTP values.
const (
	PlainHTTPExposed = "Exposed"
	PlainHTTPPodOnly = "PodOnly"
)

// Edge configures the node's listeners beyond plain HTTP on 9200 and
// transport on 9300. HTTP/3 serves QUIC over UDP with the TLS listener's
// certificate, so it needs tls.
// +kubebuilder:validation:XValidation:rule="[has(self.tls) ? self.tls.port : 0, has(self.h2c) ? self.h2c.port : 0, has(self.grpc) ? self.grpc.port : 0].filter(p, p != 0).all(p, p != 9200 && p != 9300)",message="edge ports cannot reuse 9200 or 9300"
// +kubebuilder:validation:XValidation:rule="[has(self.tls) ? self.tls.port : 0, has(self.h2c) ? self.h2c.port : 0, has(self.grpc) ? self.grpc.port : 0].filter(p, p != 0).all(p, [has(self.tls) ? self.tls.port : 0, has(self.h2c) ? self.h2c.port : 0, has(self.grpc) ? self.grpc.port : 0].filter(q, q == p).size() == 1)",message="TCP edge ports must differ"
// +kubebuilder:validation:XValidation:rule="!has(self.h3) || has(self.tls)",message="h3 needs tls for its certificate"
// +kubebuilder:validation:XValidation:rule="!has(self.h2c) || !has(self.tls) || !has(self.tls.plainHTTP) || self.tls.plainHTTP != 'PodOnly'",message="plainHTTP: PodOnly keeps clear text off the Services, so h2c cannot be set with it"
//
// The edge reserves its buffers from the node's request-body pool at start,
// and the node exits if they do not fit. gRPC reserves about
// edge_max_streams x edge_grpc_max_message x 4 on top of the stream buffers,
// so size the memory request for it or lower those node settings.
type Edge struct {
	// TLS serves HTTPS, HTTP/1.1 and HTTP/2, on its own port.
	// +optional
	TLS *EdgeTLS `json:"tls,omitempty"`
	// H2C serves clear-text HTTP/2 on its own port.
	// +optional
	H2C *Listener `json:"h2c,omitempty"`
	// GRPC serves the OpenSearch gRPC API. It uses TLS with the tls
	// listener's certificate when tls is set, and clear-text HTTP/2 otherwise.
	// +optional
	GRPC *Listener `json:"grpc,omitempty"`
	// H3 is a UDP port, so it may share its number with a TCP listener.
	// +optional
	H3 *Listener `json:"h3,omitempty"`
}

// FileMount mounts a Secret or ConfigMap read-only at FilesDir/<name>, so a
// file-valued node setting (an LDAP CA, SAML metadata, a keytab) can name a
// path under it.
// +kubebuilder:validation:XValidation:rule="has(self.secretRef) != has(self.configMapRef)",message="choose exactly one of secretRef and configMapRef"
type FileMount struct {
	// Name is the directory under /etc/oss-files the files appear in.
	// +required
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,40}[a-z0-9])?$`
	Name string `json:"name"`
	// SecretRef names the Secret whose keys become the files.
	// +optional
	SecretRef *LocalReference `json:"secretRef,omitempty"`
	// ConfigMapRef names the ConfigMap whose keys become the files.
	// +optional
	ConfigMapRef *LocalReference `json:"configMapRef,omitempty"`
}

// Security turns on the node's native security plugin.
type Security struct {
	// AdminSecretRef names a Secret with username, password and password-hash
	// (bcrypt). The node's admin user is set from username and password-hash.
	// The operator uses username and password for its own calls, such as
	// applying cluster settings.
	// +required
	AdminSecretRef LocalReference `json:"adminSecretRef"`
}

// Plugin delivers one plugin's files from a digest-pinned OCI image. The
// image keeps them, world-readable, under /plugin/, which an init container
// copies as uid 10001, regular files only, to PluginsDir/<name>/ read-only
// in the node; the image's own code never runs. The node checks each
// library against the policy's sha256 or signature before loading it.
type Plugin struct {
	// Name is the directory under /etc/oss-plugins the files appear in; a
	// pluginPolicy library path names it.
	// +required
	// +kubebuilder:validation:Pattern=`^[a-z][a-z0-9_-]{1,40}$`
	Name string `json:"name"`
	// Image is the plugin image pinned by SHA-256 digest.
	// +required
	// +kubebuilder:validation:Pattern=`^.+@sha256:[a-f0-9]{64}$`
	Image string `json:"image"`
}

// Zone is one availability zone of a pool.
// +kubebuilder:validation:XValidation:rule="!has(self.minServing) || self.minServing <= self.replicas",message="minServing cannot exceed replicas"
type Zone struct {
	// Name is the exact topology.kubernetes.io/zone value of eligible Nodes.
	// +required
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`
	Name string `json:"name"`
	// Replicas is how many node Pods the zone runs.
	// +required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	Replicas int32 `json:"replicas"`
	// MinServing is the zone's floor: the operator removes a Pod only while
	// at least this many others have been Ready for minReadySeconds, and the
	// zonal PDB holds it for voluntary evictions by others.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MinServing int32 `json:"minServing,omitempty"`
}

// PageCache sizes the node's disk page-cache tier and says where it lives.
// +kubebuilder:validation:XValidation:rule="!has(self.size) || quantity(string(self.size)).compareTo(quantity('1Mi')) >= 0",message="pageCache.size is at least 1Mi"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.volume) || oldSelf.volume.type != 'Persistent' || !has(self.volume) || self.volume.type != 'Persistent' || (has(self.size) ? quantity(string(self.size)) : quantity('1Gi')).compareTo(has(oldSelf.size) ? quantity(string(oldSelf.size)) : quantity('1Gi')) >= 0",message="a Persistent page cache can grow but not shrink: its disks cannot"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.volume) || oldSelf.volume.type != 'Persistent' || !has(self.volume) || self.volume.type != 'Persistent' || (has(self.volume.storageClassName) == has(oldSelf.volume.storageClassName) && (!has(self.volume.storageClassName) || self.volume.storageClassName == oldSelf.volume.storageClassName))",message="a Persistent page cache keeps its storageClassName; switch to EmptyDir and back to change it"
type PageCache struct {
	// Size is the tier's size: the sizeLimit of its emptyDir, or the size
	// its volume is made a little larger than. Default 1Gi.
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
	// Volume says where the tier lives. Default EmptyDir.
	// +optional
	Volume *PageCacheVolume `json:"volume,omitempty"`
}

// Page cache volume types.
const (
	PageCacheEmptyDir   = "EmptyDir"
	PageCacheEphemeral  = "Ephemeral"
	PageCachePersistent = "Persistent"
)

// PageCacheVolume is where a pool's page-cache tier lives.
//
// EmptyDir is the node's own ephemeral storage, local NVMe where the
// Kubernetes node keeps its ephemeral storage on it; the tier is emptied
// whenever a Pod starts. Ephemeral is a generic ephemeral volume from a
// StorageClass, made with each Pod and deleted with it: a local NVMe
// class (TopoLVM, OpenEBS LVM, a local static provisioner) or a network
// disk that is not kept. Persistent gives each Pod slot of a role and zone
// its own PersistentVolumeClaim, kept across restarts and rolls: the Pod
// of a slot is named after it, so it comes back with the same node id and
// the same shards, and the node keeps its tier across a clean stop
// (serverless.node.page_cache_keep), so it starts warm. Ephemeral and
// Persistent need a StorageClass whose volumeBindingMode is
// WaitForFirstConsumer, so each disk is made in the zone its Pod runs in,
// and Persistent needs a CSI driver with ReadWriteOncePod (Kubernetes 1.29
// and later). Persistent is meant for network disks (EBS, Persistent Disk,
// Hyperdisk): a local disk is lost with its node, and a slot whose Pod
// cannot schedule on its disk's node for two minutes is given a new disk.
// A slot's Pod is named <instance>-<role>-<8 hex>-<slot>; keep instance
// names to 45 characters or fewer so it fits a 63-character host name.
// +kubebuilder:validation:XValidation:rule="self.type != 'EmptyDir' || !has(self.storageClassName)",message="storageClassName is for Ephemeral and Persistent volumes"
type PageCacheVolume struct {
	// Type is EmptyDir, Ephemeral or Persistent.
	// +optional
	// +kubebuilder:validation:Enum=EmptyDir;Ephemeral;Persistent
	// +kubebuilder:default=EmptyDir
	Type string `json:"type,omitempty"`
	// StorageClassName names the class of Ephemeral and Persistent volumes.
	// Unset, the cluster's default class.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	StorageClassName *string `json:"storageClassName,omitempty"`
}

// VolumeType is the pool's page cache volume type, EmptyDir when unset.
func (p *Pool) VolumeType() string {
	if p == nil || p.PageCache == nil || p.PageCache.Volume == nil || p.PageCache.Volume.Type == "" {
		return PageCacheEmptyDir
	}
	return p.PageCache.Volume.Type
}

// StorageClassName is the pool's page cache storage class, or nil for the
// cluster's default.
func (p *Pool) StorageClassName() *string {
	if p == nil || p.PageCache == nil || p.PageCache.Volume == nil {
		return nil
	}
	return p.PageCache.Volume.StorageClassName
}

// NodeSettings are opensearch.yml keys. Values are strings; a list is written
// the way opensearch.yml's flat form takes it. A value may name a Pod
// environment variable as ${VAR}, which includes the operator's own, such as
// the S3 keys: whoever can edit the instance can already read those Secrets.
// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['node.name', 'cluster.name', 'node.attr.zone', 'network.host', 'http.host', 'http.port', 'transport.host', 'transport.port', 'serverless.node.roles', 'serverless.node.advertise_addr', 'serverless.node.base', 'serverless.node.http_addr', 'serverless.node.transport_addr', 'serverless.node.store', 'serverless.node.fs_root', 'serverless.node.memory_bytes', 'serverless.node.page_cache_dir', 'serverless.node.page_cache_bytes', 'serverless.node.page_cache_keep', 'serverless.node.plugins', 'serverless.node.plugins_dir', 'serverless.node.plugins_state_dir', 'serverless.node.security', 'serverless.node.security_admin_user', 'serverless.node.security_admin_hash', 'serverless.node.edge_tls_addr', 'serverless.node.edge_tls_cert', 'serverless.node.edge_tls_key', 'serverless.node.edge_tls_client_ca', 'serverless.node.edge_h2c_addr', 'serverless.node.edge_grpc_addr', 'serverless.node.edge_h3_addr', 'serverless.node.s3_access_key', 'serverless.node.s3_bucket', 'serverless.node.s3_endpoint', 'serverless.node.s3_region', 'serverless.node.s3_secret_key']) && !k.startsWith('path.') && !k.startsWith('force.'))",message="a key the operator sets itself cannot be overridden"
// +kubebuilder:validation:XValidation:rule="self.all(k, (!k.startsWith('serverless.') || k.startsWith('serverless.node.')) && !k.startsWith('index.'))",message="serverless.* keys outside serverless.node. and index.* keys are cluster or index settings: use clusterSettings"
// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) <= 255 && k.matches('^[A-Za-z0-9_-]+([.][A-Za-z0-9_-]+)*$'))",message="setting keys are dotted names of letters, digits, '_', '-' and '.'"
// +kubebuilder:validation:MaxProperties=256
type NodeSettings map[string]string

// SecretSettings are node settings whose values come from Secrets. They reach
// the node as environment references, never in a spec or ConfigMap.
// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['node.name', 'cluster.name', 'node.attr.zone', 'network.host', 'http.host', 'http.port', 'transport.host', 'transport.port', 'serverless.node.roles', 'serverless.node.advertise_addr', 'serverless.node.base', 'serverless.node.http_addr', 'serverless.node.transport_addr', 'serverless.node.store', 'serverless.node.fs_root', 'serverless.node.memory_bytes', 'serverless.node.page_cache_dir', 'serverless.node.page_cache_bytes', 'serverless.node.page_cache_keep', 'serverless.node.plugins', 'serverless.node.plugins_dir', 'serverless.node.plugins_state_dir', 'serverless.node.security', 'serverless.node.security_admin_user', 'serverless.node.security_admin_hash', 'serverless.node.edge_tls_addr', 'serverless.node.edge_tls_cert', 'serverless.node.edge_tls_key', 'serverless.node.edge_tls_client_ca', 'serverless.node.edge_h2c_addr', 'serverless.node.edge_grpc_addr', 'serverless.node.edge_h3_addr', 'serverless.node.s3_access_key', 'serverless.node.s3_bucket', 'serverless.node.s3_endpoint', 'serverless.node.s3_region', 'serverless.node.s3_secret_key']) && !k.startsWith('path.') && !k.startsWith('force.'))",message="a key the operator sets itself cannot be overridden"
// +kubebuilder:validation:XValidation:rule="self.all(k, (!k.startsWith('serverless.') || k.startsWith('serverless.node.')) && !k.startsWith('index.'))",message="serverless.* keys outside serverless.node. and index.* keys are cluster or index settings: use clusterSettings"
// +kubebuilder:validation:XValidation:rule="self.all(k, size(k) <= 255 && k.matches('^[A-Za-z0-9_-]+([.][A-Za-z0-9_-]+)*$'))",message="setting keys are dotted names of letters, digits, '_', '-' and '.'"
// +kubebuilder:validation:MaxProperties=64
type SecretSettings map[string]SecretKeyReference

// Pool is the nodes of one role.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.localCopies) || has(self.localCopies)",message="a pool's localCopies cannot be removed: its disks cannot shrink"
// +kubebuilder:validation:XValidation:rule="has(self.resources.requests) && 'cpu' in self.resources.requests && 'memory' in self.resources.requests && quantity(string(self.resources.requests['memory'])).compareTo(quantity('768Mi')) >= 0",message="resources must request CPU and at least 768Mi of memory"
type Pool struct {
	// Zones lists the pool's availability zones.
	// +required
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Zones []Zone `json:"zones"`
	// Resources must request CPU and at least 768Mi of memory; limits alone
	// are not enough. The node's memory budget is 75% of the memory request.
	// +required
	Resources corev1.ResourceRequirements `json:"resources"`
	// PageCache sizes the node's disk page-cache tier. Not in mode EBS: the
	// local-copy disk takes its place.
	// +optional
	PageCache *PageCache `json:"pageCache,omitempty"`
	// LocalCopies sets this pool's own local-copy disk size in mode EBS.
	// +optional
	LocalCopies *PoolLocalCopies `json:"localCopies,omitempty"`
	// NodeSettings adds opensearch.yml keys for this pool's nodes, over the
	// instance's nodeSettings.
	// +optional
	NodeSettings NodeSettings `json:"nodeSettings,omitempty"`
	// MinReadySeconds is how long a new Pod must stay Ready before it counts
	// toward the floor and the next replacement starts. Default 30, which
	// covers the node's slow-start ramp.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	MinReadySeconds *int32 `json:"minReadySeconds,omitempty"`
	// NodeSelector is added to the Pods' zone affinity.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// Tolerations are added to the Pods'. The operator adds not-ready and
	// unreachable tolerations of 60 s unless one of these already matches.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// OpenSearchServerlessSpec is the desired instance.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.storage) || oldSelf.storage.mode != 'EBS' || (has(self.storage) && self.storage.mode == 'EBS')",message="storage.mode cannot change from EBS back to S3: an ebs index's only copies are on the node disks"
// +kubebuilder:validation:XValidation:rule="!has(self.storage) || self.storage.mode != 'EBS' || ((!has(self.ingest) || !has(self.ingest.pageCache)) && (!has(self.search) || !has(self.search.pageCache)))",message="pageCache is not used in storage mode EBS: the local-copy disk takes its place"
// +kubebuilder:validation:XValidation:rule="(has(self.storage) && self.storage.mode == 'EBS') || ((!has(self.ingest) || !has(self.ingest.localCopies)) && (!has(self.search) || !has(self.search.localCopies)))",message="a pool's localCopies is for storage mode EBS"
// +kubebuilder:validation:XValidation:rule="has(self.ingest) || has(self.search)",message="at least one of ingest and search is required"
// +kubebuilder:validation:XValidation:rule="!has(self.secretSettings) || self.secretSettings.all(k, !(has(self.nodeSettings) && k in self.nodeSettings) && !(has(self.ingest) && has(self.ingest.nodeSettings) && k in self.ingest.nodeSettings) && !(has(self.search) && has(self.search.nodeSettings) && k in self.search.nodeSettings))",message="a key is either a node setting or a secret setting, not both"
type OpenSearchServerlessSpec struct {
	// Image is the oss-node image pinned by SHA-256 digest.
	// +required
	// +kubebuilder:validation:Pattern=`^.+@sha256:[a-f0-9]{64}$`
	Image string `json:"image"`
	// Store is the instance's durable store.
	// +required
	Store Store `json:"store"`
	// Membership selects how nodes find each other: s3-lease (the default,
	// leases alone) or kubernetes (EndpointSlices of a headless Service, which
	// needs an image built with the node's kubernetes feature and an ingest
	// pool). With kubernetes, the first Pods boot on s3-lease and roll once
	// after the provider's cluster settings are persisted.
	// It cannot change: the provider is persisted in the bucket's cluster
	// settings, and the operator never takes it back.
	// +optional
	// +kubebuilder:validation:Enum=s3-lease;kubernetes
	// +kubebuilder:default=s3-lease
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="membership cannot change"
	Membership string `json:"membership,omitempty"`
	// NodeSettings are opensearch.yml keys for every node. Keys the operator
	// sets itself are refused.
	// +optional
	NodeSettings NodeSettings `json:"nodeSettings,omitempty"`
	// SecretSettings are node settings whose values come from Secret keys.
	// +optional
	SecretSettings SecretSettings `json:"secretSettings,omitempty"`
	// ClusterSettings are persisted with PUT _cluster/settings, each value as
	// JSON: a string, number, boolean or list. An object is refused, because
	// the node would flatten it into keys the operator does not own, and so
	// are serverless.membership.* keys, which follow spec.membership. The
	// node accepts unknown keys, so a misspelled key is persisted as written.
	// Changing these never replaces Pods. Removing a key the operator set
	// resets it.
	// +optional
	// +kubebuilder:validation:MaxProperties=256
	ClusterSettings map[string]apiextensionsv1.JSON `json:"clusterSettings,omitempty"`
	// Edge adds listeners beyond plain HTTP on 9200.
	// +optional
	Edge *Edge `json:"edge,omitempty"`
	// Files mounts Secrets and ConfigMaps under /etc/oss-files/<name>.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	Files []FileMount `json:"files,omitempty"`
	// Security turns on the node's security plugin when present.
	// +optional
	Security *Security `json:"security,omitempty"`
	// Plugins are the images that carry native plugin libraries. Each must be
	// named by a library path in pluginPolicy.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=name
	Plugins []Plugin `json:"plugins,omitempty"`
	// PluginPolicy is the node's plugin policy, the JSON object
	// {"plugins": [...]} the node reads as serverless.node.plugins: each
	// plugin's tier, grants and routes. A native library's path lies under
	// /etc/oss-plugins/<name>/ of a plugins entry; WASM modules come from the
	// store and gRPC plugins name an endpoint, so neither needs an image.
	// Changing it replaces Pods: the node never replaces a loaded library.
	// +optional
	// +kubebuilder:validation:Type=object
	// +kubebuilder:pruning:PreserveUnknownFields
	PluginPolicy *apiextensionsv1.JSON `json:"pluginPolicy,omitempty"`
	// NetworkPolicy, when set, has the operator keep one NetworkPolicy over
	// the instance's Pods. Transport on 9300, which is signed but not
	// encrypted, is then open only to the instance's own Pods. Client ports
	// (9200 unless edge.tls.plainHTTP is PodOnly, and the edge ports) are
	// open to clients, or to any source when clients is empty; 9200 is also
	// open to the operator's Pods and to metrics. An empty networkPolicy: {}
	// only locks transport. Absent, no policy is kept.
	// +optional
	NetworkPolicy *NetworkPolicy `json:"networkPolicy,omitempty"`
	// Storage says where nodes keep what they hold: S3 (the default) or
	// EBS, a disk per node kept across restarts.
	// +optional
	Storage *Storage `json:"storage,omitempty"`
	// Ingest is the pool of ingest nodes, which own the write logs.
	// +optional
	Ingest *Pool `json:"ingest,omitempty"`
	// Search is the pool of search nodes. A working instance needs both
	// pools; one alone is accepted for tests.
	// +optional
	Search *Pool `json:"search,omitempty"`
}

// Pool returns the pool of a role, or nil.
func (s *OpenSearchServerlessSpec) Pool(role string) *Pool {
	switch role {
	case RoleIngest:
		return s.Ingest
	case RoleSearch:
		return s.Search
	}
	return nil
}

// Roles returns the roles with a pool, ingest first.
func (s *OpenSearchServerlessSpec) Roles() []string {
	var roles []string
	for _, role := range []string{RoleIngest, RoleSearch} {
		if s.Pool(role) != nil {
			roles = append(roles, role)
		}
	}
	return roles
}

// Zone returns the pool's zone of that name.
func (p *Pool) Zone(name string) (Zone, bool) {
	if p == nil {
		return Zone{}, false
	}
	for _, z := range p.Zones {
		if z.Name == name {
			return z, true
		}
	}
	return Zone{}, false
}

// ZoneStatus counts one zone's Pods.
type ZoneStatus struct {
	// Name is the zone's.
	Name string `json:"name"`
	// Desired is the zone's replicas.
	Desired int32 `json:"desired"`
	// Ready counts live Pods that are Ready.
	Ready int32 `json:"ready"`
	// Updated counts live Pods at their pool's revision.
	Updated int32 `json:"updated"`
}

// StoreStatus records where an instance's data lives.
type StoreStatus struct {
	// Prefix is the key prefix in use in the bucket.
	// +optional
	Prefix string `json:"prefix,omitempty"`
}

// PoolStatus counts one pool's Pods.
type PoolStatus struct {
	// Revision is the pool's revision: the hash of everything fixed when
	// one of its Pods starts. Pods labelled with another are rolled.
	// +optional
	Revision string `json:"revision,omitempty"`
	// Summary is Ready/Desired, as kubectl get shows it.
	// +optional
	Summary string `json:"summary,omitempty"`
	// Desired is the sum of the zones' replicas.
	Desired int32 `json:"desired"`
	// Ready counts live Pods that are Ready.
	Ready int32 `json:"ready"`
	// Updated counts live Pods at their pool's revision.
	Updated int32 `json:"updated"`
	// Zones counts each zone's Pods.
	// +optional
	// +listType=map
	// +listMapKey=name
	Zones []ZoneStatus `json:"zones,omitempty"`
}

// PoolStatus returns the status of a role's pool, or nil.
func (s *OpenSearchServerlessStatus) PoolStatus(role string) *PoolStatus {
	switch role {
	case RoleIngest:
		return s.Ingest
	case RoleSearch:
		return s.Search
	}
	return nil
}

// ClusterSettingsStatus records what the operator applied.
type ClusterSettingsStatus struct {
	// Generation is the instance generation whose clusterSettings were applied.
	// +optional
	Generation int64 `json:"generation,omitempty"`
	// Hash identifies the clusterSettings last applied, so a spec change that
	// leaves them alone sends nothing.
	// +optional
	Hash string `json:"hash,omitempty"`
	// Keys are the settings the operator owns: those it set or is about to set
	// and has not reset. They are recorded before each PUT, so a key is never
	// sent without being owned.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=512
	Keys []string `json:"keys,omitempty"`
}

// OpenSearchServerlessStatus is the observed instance.
type OpenSearchServerlessStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Revision is one hash of the pools' revisions, so it changes when any
	// pool's does. Each pool's own is in ingest.revision and search.revision.
	// +optional
	Revision string `json:"revision,omitempty"`
	// CredentialsUID is the UID of the S3 credentials Secret the current
	// revision is computed from.
	// +optional
	CredentialsUID string `json:"credentialsUID,omitempty"`
	// Ingest counts the ingest pool's Pods.
	// +optional
	Ingest *PoolStatus `json:"ingest,omitempty"`
	// Search counts the search pool's Pods.
	// +optional
	Search *PoolStatus `json:"search,omitempty"`
	// ClusterSettings records which cluster settings the operator applied.
	// +optional
	ClusterSettings *ClusterSettingsStatus `json:"clusterSettings,omitempty"`
	// Membership is the provider persisted in cluster settings, set once the
	// kubernetes provider's settings landed. Pods booted before that run the
	// s3-lease provider, so it is part of the revision: they roll once.
	// +optional
	// +kubebuilder:validation:Enum=s3-lease;kubernetes
	Membership string `json:"membership,omitempty"`
	// Store is where the instance's data lives, recorded on the first pass
	// and kept: read it before deleting an instance whose data a new one
	// may need to adopt.
	// +optional
	Store *StoreStatus `json:"store,omitempty"`
	// Storage is the storage mode the cluster settings are persisted for.
	// +optional
	Storage *StorageStatus `json:"storage,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// OpenSearchServerless runs one Rust oss-node instance.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=oss
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].status"
// +kubebuilder:printcolumn:name="Step",type=string,JSONPath=".status.conditions[?(@.type=='Progressing')].reason"
// +kubebuilder:printcolumn:name="Ingest",type=string,JSONPath=".status.ingest.summary"
// +kubebuilder:printcolumn:name="Search",type=string,JSONPath=".status.search.summary"
// +kubebuilder:printcolumn:name="Revision",type=string,JSONPath=".status.revision",priority=1
// +kubebuilder:printcolumn:name="Prefix",type=string,JSONPath=".status.store.prefix",priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type OpenSearchServerless struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OpenSearchServerlessSpec   `json:"spec,omitempty"`
	Status OpenSearchServerlessStatus `json:"status,omitempty"`
}

// OpenSearchServerlessList lists instances.
// +kubebuilder:object:root=true
type OpenSearchServerlessList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OpenSearchServerless `json:"items"`
}
