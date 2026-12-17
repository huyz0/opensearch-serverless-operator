package controller

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha1"
	"github.com/huyz0/opensearch-serverless-operator/internal/placement"
	"github.com/huyz0/opensearch-serverless-operator/internal/workload"
)

const rustBinary = "/usr/local/bin/oss-node"
const rustDrain = "/usr/local/bin/oss-rust-drain"
const rustAccessKey = "access-key-id"
const rustSecretKey = "secret-access-key"

// rustPageCacheBytes bounds the node's disk page-cache tier in its emptyDir.
// oss-node refuses OSS_PAGE_CACHE_DIR without a size of at least 1 MiB.
const rustPageCacheBytes = int64(1 << 30)

// The early branch remains part of the existing gated Pod pipeline: the same
// ownership, admission, store pin, rate limit and scheduling checks still run.
func renderRustPod(instance *v1alpha1.OpenSearchServerless, intent *v1alpha1.PodCreationIntent, profile *placement.Resolved, domain string) (*corev1.Pod, error) {
	if err := instance.Spec.Validate(); err != nil {
		return nil, err
	}
	if intent == nil || domain != "" || intent.PeerDNS || intent.WarmupMode != "" || intent.PluginInstall != nil || intent.KeystoreUID == "" ||
		intent.PeerTLSLeafUID != "" || intent.PeerTLSTrustUID != "" || intent.PeerTLSSnapshotUID != "" ||
		instance.Status.PrimaryStore == nil || instance.Status.BasicAuthBaseline != nil || instance.Status.HTTPTLSBaseline != nil || instance.Status.PeerTLSBaseline != nil {
		return nil, fmt.Errorf("Rust requires a pinned store and S3 Secret without Java lifecycle inputs")
	}
	store := instance.Status.PrimaryStore
	endpoint, err := url.Parse(store.Endpoint)
	if err != nil || endpoint == nil || endpoint.Hostname() == "" ||
		(endpoint.Scheme != "https" && endpoint.Scheme != "http") ||
		endpoint.Path != "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" ||
		!store.PathStyleAccess {
		return nil, fmt.Errorf("Rust S3 requires an explicit HTTP(S) authority and pathStyleAccess: true")
	}
	pool := instance.Spec.Pools[intent.Role]
	cpu := pool.Resources.Requests[corev1.ResourceCPU]
	if cpu.Sign() <= 0 {
		return nil, fmt.Errorf("positive CPU request is required for Rust Pods")
	}
	memory := pool.Resources.Requests[corev1.ResourceMemory]
	bytes, ok := memory.AsInt64()
	if !ok || bytes < (768<<20) {
		return nil, fmt.Errorf("Rust requires a whole-byte memory request of at least 768Mi")
	}
	pod, err := workload.Pod(instance, workload.PodInput{
		Name: intent.Name, Role: intent.Role, Zone: intent.Zone, Fleet: intent.Fleet,
		Revision: intent.Revision, IntentKey: creationIntentKey,
		Intent: fmt.Sprintf("%s/%d", instance.UID, intent.Sequence), Command: []string{rustBinary},
	})
	if err != nil {
		return nil, err
	}
	if err := checkProfileIdentity(intent, profile); err != nil {
		return nil, err
	}
	if profile != nil {
		pod.Annotations[profileUIDAnnotation] = profile.UID
		pod.Annotations[profileVersionAnnotation] = profile.ResourceVersion
		if err := placement.Apply(pod, profile, string(instance.UID)); err != nil {
			return nil, err
		}
	}

	secret := instance.Spec.Storage.Credentials.S3SecretRef.Name
	pod.Labels["serverless.opensearch.org/runtime"] = "rust"
	pod.Annotations[keystoreUIDAnnotation] = intent.KeystoreUID // Stable historical credential-UID field.
	group, uid, grace, nonroot, escalate := int64(10001), int64(10001), int64(95), true, false
	pod.Spec.SecurityContext = &corev1.PodSecurityContext{FSGroup: &group}
	pod.Spec.TerminationGracePeriodSeconds = &grace
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "serverless-data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	c := &pod.Spec.Containers[0]
	c.SecurityContext = &corev1.SecurityContext{RunAsUser: &uid, RunAsNonRoot: &nonroot, AllowPrivilegeEscalation: &escalate}
	c.VolumeMounts = []corev1.VolumeMount{{Name: "serverless-data", MountPath: "/var/lib/serverless"}}
	c.Env = []corev1.EnvVar{
		{Name: "POD_IP", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: "status.podIP"}}},
		{Name: "OSS_ADVERTISE_ADDR", Value: "$(POD_IP):9300"},
		rustLiteral("OSS_NODE_ID", intent.Name),
		rustLiteral("OSS_CLUSTER", instance.Name),
		// Use a UID-scoped prefix even when a platform supplies the same bucket.
		rustLiteral("OSS_BASE", "operator-rust/"+string(instance.UID)+"/"),
		rustLiteral("OSS_ROLES", intent.Role),
		rustLiteral("OSS_MEMORY_BYTES", strconv.FormatInt(bytes-bytes/4, 10)),
		rustLiteral("OSS_HTTP_ADDR", "0.0.0.0:9200"),
		rustLiteral("OSS_TRANSPORT_ADDR", "0.0.0.0:9300"),
		rustLiteral("OSS_PAGE_CACHE_DIR", "/var/lib/serverless/pages"),
		rustLiteral("OSS_PAGE_CACHE_BYTES", strconv.FormatInt(rustPageCacheBytes, 10)),
		rustLiteral("OSS_STORE", "s3"),
		rustLiteral("OSS_S3_ENDPOINT", store.Endpoint),
		rustLiteral("OSS_S3_BUCKET", store.Bucket),
		rustLiteral("OSS_S3_REGION", store.Region),
		rustSecretEnv("OSS_S3_ACCESS_KEY", secret, rustAccessKey),
		rustSecretEnv("OSS_S3_SECRET_KEY", secret, rustSecretKey),
	}
	c.ReadinessProbe = &corev1.Probe{
		ProbeHandler:   corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/_serverless/ready", Port: intstr.FromInt(9200), Scheme: corev1.URISchemeHTTP}},
		TimeoutSeconds: 2, PeriodSeconds: 5, SuccessThreshold: 1, FailureThreshold: 1,
	}
	c.Lifecycle = &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{rustDrain}}}}
	// Kubernetes HTTP hooks use GET. The small launcher posts to the local
	// Rust drain endpoint so the operator need not expose it on a Service.
	return pod, validateRustPodCredentialAccess(pod, secret)
}

func rustLiteral(name, value string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, Value: strings.ReplaceAll(value, "$", "$$")}
}

func rustSecretEnv(name, secret, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: secret}, Key: key}}}
}

func (r *InstanceReconciler) resolveRustS3Secret(ctx context.Context, instance *v1alpha1.OpenSearchServerless) (string, error) {
	creds := instance.Spec.Storage.Credentials
	if r.Core == nil || creds == nil || creds.Type != "S3Secret" || creds.S3SecretRef == nil || creds.S3SecretRef.Name == "" {
		return "", fmt.Errorf("Rust requires a namespaced S3 credential Secret")
	}
	secret, err := r.Core.Secrets(instance.Namespace).Get(ctx, creds.S3SecretRef.Name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("read Rust S3 credential Secret: %w", err)
	}
	if secret.UID == "" || secret.DeletionTimestamp != nil || secret.Immutable == nil || !*secret.Immutable ||
		len(secret.Data[rustAccessKey]) == 0 || len(secret.Data[rustSecretKey]) == 0 {
		return "", fmt.Errorf("Rust S3 Secret must be live and immutable with both required keys")
	}
	return string(secret.UID), nil
}

// Only the exact two runtime env references (compared separately by admission)
// may use this Secret. Don't allow a mutator to add a sibling process or alias.
func validateRustPodCredentialAccess(pod *corev1.Pod, secret string) error {
	if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Name != "opensearch" ||
		len(pod.Spec.InitContainers) != 0 || len(pod.Spec.EphemeralContainers) != 0 || pod.Spec.HostPID ||
		(pod.Spec.ShareProcessNamespace != nil && *pod.Spec.ShareProcessNamespace) {
		return fmt.Errorf("Rust credentials require an isolated single runtime container")
	}
	c := pod.Spec.Containers[0]
	if c.SecurityContext == nil || c.SecurityContext.RunAsNonRoot == nil || !*c.SecurityContext.RunAsNonRoot ||
		c.SecurityContext.RunAsUser == nil || *c.SecurityContext.RunAsUser != 10001 ||
		c.SecurityContext.AllowPrivilegeEscalation == nil || *c.SecurityContext.AllowPrivilegeEscalation ||
		(c.SecurityContext.Privileged != nil && *c.SecurityContext.Privileged) {
		return fmt.Errorf("Rust runtime must retain its unprivileged user")
	}
	copy := pod.DeepCopy()
	copy.Spec.Containers[0].Env = nil
	return validateProtectedSecretAccess(copy, secret)
}

// Runtime and admission approval are independent of Kubernetes accepting an
// image name. With no approved development image, Rust never releases a Pod.
func (r *InstanceReconciler) requireApprovedRustRuntime(instance *v1alpha1.OpenSearchServerless) error {
	if instance.Spec.Engine() == v1alpha1.RuntimeRust &&
		(r.DevelopmentRustImage == "" || r.DevelopmentRustImage != instance.Spec.Image || !qualifiedRoleProbeImage.MatchString(instance.Spec.Image)) {
		return fmt.Errorf("Rust requires the explicitly approved development image digest")
	}
	return nil
}
