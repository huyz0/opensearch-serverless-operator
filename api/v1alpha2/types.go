// Package v1alpha2 defines the Rust-only operator API: an OpenSearchServerless
// instance runs fleets of the Rust oss-node over one S3 bucket.
// +kubebuilder:object:generate=true
// +groupName=serverless.opensearch.org
package v1alpha2

import (
	corev1 "k8s.io/api/core/v1"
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

// LocalReference names an object in the instance namespace.
type LocalReference struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// SecretKeyReference names one key of a Secret in the instance namespace.
type SecretKeyReference struct {
	SecretRef LocalReference `json:"secretRef"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Key string `json:"key"`
}

// S3Store is the instance's durable store: an existing bucket the platform owns.
type S3Store struct {
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=63
	Bucket string `json:"bucket"`
	// +kubebuilder:validation:MinLength=1
	Region string `json:"region"`
	// Endpoint is the S3 endpoint URL with no path, for example
	// https://s3.us-east-1.amazonaws.com. oss-node requires it.
	// +kubebuilder:validation:Pattern=`^https?://[^/?#@]+$`
	Endpoint string `json:"endpoint"`
	// PathStyleAccess addresses the bucket in the path rather than the host name.
	PathStyleAccess bool `json:"pathStyleAccess,omitempty"`
	// CredentialsSecretRef names an immutable Secret with access-key-id and
	// secret-access-key. The operator pins its UID; replacing it rolls Pods.
	CredentialsSecretRef LocalReference `json:"credentialsSecretRef"`
}

// Store selects the durable store. Only S3 is supported.
type Store struct {
	S3 S3Store `json:"s3"`
}

// Listener is an extra edge listener on its own port.
type Listener struct {
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// EdgeTLS serves HTTPS on its own port from a kubernetes.io/tls Secret.
type EdgeTLS struct {
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// SecretRef names a Secret with tls.crt and tls.key.
	SecretRef LocalReference `json:"secretRef"`
	// ClientCASecretRef, when set, names a Secret with ca.crt and makes the
	// listener require client certificates signed by it.
	ClientCASecretRef *LocalReference `json:"clientCASecretRef,omitempty"`
}

// Edge configures the node's listeners beyond plain HTTP on 9200 and transport on 9300.
// +kubebuilder:validation:XValidation:rule="[has(self.tls) ? self.tls.port : 0, has(self.h2c) ? self.h2c.port : 0, has(self.grpc) ? self.grpc.port : 0].filter(p, p != 0).all(p, p != 9200 && p != 9300)",message="edge ports cannot reuse 9200 or 9300"
// +kubebuilder:validation:XValidation:rule="!has(self.tls) || !has(self.h2c) || self.tls.port != self.h2c.port",message="edge ports must differ"
// +kubebuilder:validation:XValidation:rule="!has(self.tls) || !has(self.grpc) || self.tls.port != self.grpc.port",message="edge ports must differ"
// +kubebuilder:validation:XValidation:rule="!has(self.h2c) || !has(self.grpc) || self.h2c.port != self.grpc.port",message="edge ports must differ"
type Edge struct {
	TLS  *EdgeTLS  `json:"tls,omitempty"`
	H2C  *Listener `json:"h2c,omitempty"`
	GRPC *Listener `json:"grpc,omitempty"`
}

// FileMount mounts a Secret or ConfigMap read-only, so a file-valued node
// setting (an LDAP CA, SAML metadata, a keytab) can name a path under it.
// +kubebuilder:validation:XValidation:rule="has(self.secretRef) != has(self.configMapRef)",message="choose exactly one of secretRef and configMapRef"
type FileMount struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,40}[a-z0-9])?$`
	Name         string          `json:"name"`
	SecretRef    *LocalReference `json:"secretRef,omitempty"`
	ConfigMapRef *LocalReference `json:"configMapRef,omitempty"`
	// MountPath is an absolute directory outside the operator's own paths.
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9._/-]+$`
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('/var/lib/serverless') && !self.startsWith('/etc/opensearch') && !self.contains('..')",message="mountPath is reserved or not normalised"
	MountPath string `json:"mountPath"`
}

// Security turns on the node's native security plugin.
type Security struct {
	// AdminSecretRef names a Secret with username, password and password-hash
	// (bcrypt). The node's admin user is set from username and password-hash.
	// The operator uses username and password for its own calls, such as
	// applying cluster settings.
	AdminSecretRef LocalReference `json:"adminSecretRef"`
}

// Plugin installs one oss-node plugin from a digest-pinned OCI image.
type Plugin struct {
	// +kubebuilder:validation:Pattern=`^[a-z][a-z0-9_-]{1,40}$`
	Name string `json:"name"`
	// +kubebuilder:validation:Pattern=`^.+@sha256:[a-f0-9]{64}$`
	Image string `json:"image"`
}

// Zone is one availability zone of a pool.
// +kubebuilder:validation:XValidation:rule="self.minServing <= self.replicas",message="minServing cannot exceed replicas"
type Zone struct {
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	Replicas int32 `json:"replicas"`
	// MinServing is the zone's floor: the operator never removes a Pod that
	// would leave fewer Ready Pods than this, and the zonal PDB enforces it
	// for voluntary evictions by others.
	// +kubebuilder:validation:Minimum=0
	MinServing int32 `json:"minServing"`
}

// PageCache sizes the node's disk page-cache tier.
type PageCache struct {
	// Size is the tier's size and the sizeLimit of its emptyDir. Default 1Gi.
	Size *resource.Quantity `json:"size,omitempty"`
}

// Pool is the nodes of one role.
type Pool struct {
	// Zones is keyed by the exact topology.kubernetes.io/zone values of eligible Nodes.
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=16
	Zones map[string]Zone `json:"zones"`
	// Resources must request CPU and at least 768Mi of memory. The node's
	// memory budget is 75% of the memory request.
	Resources corev1.ResourceRequirements `json:"resources"`
	PageCache *PageCache                  `json:"pageCache,omitempty"`
	// NodeSettings adds opensearch.yml keys for this pool's nodes, over the
	// instance's nodeSettings.
	// +kubebuilder:validation:MaxProperties=256
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['node.name', 'cluster.name', 'node.attr.zone', 'serverless.node.roles', 'serverless.node.advertise_addr', 'serverless.node.base', 'serverless.node.http_addr', 'serverless.node.transport_addr', 'serverless.node.store', 'serverless.node.fs_root', 'serverless.node.memory_bytes', 'serverless.node.page_cache_dir', 'serverless.node.page_cache_bytes', 'serverless.node.plugins', 'serverless.node.plugins_dir', 'serverless.node.plugins_state_dir', 'serverless.node.security', 'serverless.node.security_admin_user', 'serverless.node.security_admin_hash']) && !k.startsWith('serverless.node.edge_') && !k.startsWith('serverless.node.s3_') && !k.startsWith('serverless.membership.') && !k.startsWith('path.'))",message="a key the operator sets itself cannot be overridden"
	NodeSettings map[string]string `json:"nodeSettings,omitempty"`
	// MinReadySeconds is how long a new Pod must stay Ready before it counts
	// toward the floor and the next replacement starts. Default 30, which
	// covers the node's slow-start ramp.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	MinReadySeconds *int32              `json:"minReadySeconds,omitempty"`
	NodeSelector    map[string]string   `json:"nodeSelector,omitempty"`
	Tolerations     []corev1.Toleration `json:"tolerations,omitempty"`
}

// OpenSearchServerlessSpec is the desired instance.
// +kubebuilder:validation:XValidation:rule="self.pools.all(k, k == 'ingest' || k == 'search')",message="pools are named ingest or search"
type OpenSearchServerlessSpec struct {
	// Image is the oss-node image pinned by SHA-256 digest.
	// +kubebuilder:validation:Pattern=`^.+@sha256:[a-f0-9]{64}$`
	Image string `json:"image"`
	Store Store  `json:"store"`
	// Membership selects how nodes find each other: s3-lease (the default,
	// leases alone) or kubernetes (EndpointSlices of a headless Service).
	// +kubebuilder:validation:Enum=s3-lease;kubernetes
	// +kubebuilder:default=s3-lease
	Membership string `json:"membership,omitempty"`
	// NodeSettings are opensearch.yml keys for every node. Keys the operator
	// sets itself are refused.
	// +kubebuilder:validation:MaxProperties=256
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['node.name', 'cluster.name', 'node.attr.zone', 'serverless.node.roles', 'serverless.node.advertise_addr', 'serverless.node.base', 'serverless.node.http_addr', 'serverless.node.transport_addr', 'serverless.node.store', 'serverless.node.fs_root', 'serverless.node.memory_bytes', 'serverless.node.page_cache_dir', 'serverless.node.page_cache_bytes', 'serverless.node.plugins', 'serverless.node.plugins_dir', 'serverless.node.plugins_state_dir', 'serverless.node.security', 'serverless.node.security_admin_user', 'serverless.node.security_admin_hash']) && !k.startsWith('serverless.node.edge_') && !k.startsWith('serverless.node.s3_') && !k.startsWith('serverless.membership.') && !k.startsWith('path.'))",message="a key the operator sets itself cannot be overridden"
	NodeSettings map[string]string `json:"nodeSettings,omitempty"`
	// SecretSettings are node settings whose values come from Secrets. They
	// reach the node as environment references, never in a spec or ConfigMap.
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['node.name', 'cluster.name', 'node.attr.zone', 'serverless.node.roles', 'serverless.node.advertise_addr', 'serverless.node.base', 'serverless.node.http_addr', 'serverless.node.transport_addr', 'serverless.node.store', 'serverless.node.fs_root', 'serverless.node.memory_bytes', 'serverless.node.page_cache_dir', 'serverless.node.page_cache_bytes', 'serverless.node.plugins', 'serverless.node.plugins_dir', 'serverless.node.plugins_state_dir', 'serverless.node.security', 'serverless.node.security_admin_user', 'serverless.node.security_admin_hash']) && !k.startsWith('serverless.node.edge_') && !k.startsWith('serverless.node.s3_') && !k.startsWith('serverless.membership.') && !k.startsWith('path.'))",message="a key the operator sets itself cannot be overridden"
	SecretSettings map[string]SecretKeyReference `json:"secretSettings,omitempty"`
	// ClusterSettings are persisted with PUT _cluster/settings. Changing them
	// never replaces Pods. Removing a key the operator set resets it.
	// +kubebuilder:validation:MaxProperties=256
	ClusterSettings map[string]string `json:"clusterSettings,omitempty"`
	Edge            *Edge             `json:"edge,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	Files    []FileMount `json:"files,omitempty"`
	Security *Security   `json:"security,omitempty"`
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=name
	Plugins []Plugin `json:"plugins,omitempty"`
	// Pools are keyed by role: ingest and search. Both are required for a
	// working instance; an instance with one pool is accepted for tests.
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=2
	Pools map[string]Pool `json:"pools"`
}

// ZoneStatus counts one zone's Pods.
type ZoneStatus struct {
	Desired int32 `json:"desired"`
	Ready   int32 `json:"ready"`
	Updated int32 `json:"updated"`
}

// PoolStatus counts one pool's Pods.
type PoolStatus struct {
	Desired int32                 `json:"desired"`
	Ready   int32                 `json:"ready"`
	Updated int32                 `json:"updated"`
	Zones   map[string]ZoneStatus `json:"zones,omitempty"`
}

// ClusterSettingsStatus records what the operator applied.
type ClusterSettingsStatus struct {
	// Generation is the instance generation whose clusterSettings were applied.
	Generation int64 `json:"generation,omitempty"`
	// Keys are the settings the operator owns: those it set and has not reset.
	// +kubebuilder:validation:MaxItems=256
	Keys []string `json:"keys,omitempty"`
}

// OpenSearchServerlessStatus is the observed instance.
type OpenSearchServerlessStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Revision is the hash of the rendered node configuration and image.
	Revision string `json:"revision,omitempty"`
	// CredentialsUID pins the S3 credentials Secret the Pods were created with.
	CredentialsUID  string                 `json:"credentialsUID,omitempty"`
	Pools           map[string]PoolStatus  `json:"pools,omitempty"`
	ClusterSettings *ClusterSettingsStatus `json:"clusterSettings,omitempty"`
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
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=".status.conditions[?(@.type=='Ready')].reason"
// +kubebuilder:printcolumn:name="Revision",type=string,JSONPath=".status.revision",priority=1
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
