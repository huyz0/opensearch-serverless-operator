package controller

import (
	"context"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha1"
)

func rustInstanceForTest() *v1alpha1.OpenSearchServerless {
	pool := v1alpha1.Pool{
		Zones: map[string]v1alpha1.Zone{"zone-a": {Replicas: 1}},
		Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("1Gi"),
		}},
	}
	pathStyle := true
	return &v1alpha1.OpenSearchServerless{
		ObjectMeta: metav1.ObjectMeta{Name: "rust-catalog", Namespace: "default", UID: "instance-rust"},
		Spec: v1alpha1.OpenSearchServerlessSpec{
			Image:              "example.invalid/rust@sha256:" + strings.Repeat("a", 64),
			ServiceAccountName: "runtime",
			Storage: v1alpha1.Storage{Type: "s3", Bucket: "rust-isolated", Region: "us-east-1", Endpoint: "https://storage.example.invalid",
				PathStyleAccess: &pathStyle, Credentials: &v1alpha1.StorageCredentials{Type: "S3Secret", S3SecretRef: &v1alpha1.LocalReference{Name: "rust-s3"}}},
			Pools: map[string]v1alpha1.Pool{"search": pool, "ingest": pool},
		},
		Status: v1alpha1.OpenSearchServerlessStatus{PrimaryStore: &v1alpha1.PrimaryStoreStatus{
			Bucket: "rust-isolated", Region: "us-east-1", Endpoint: "https://storage.example.invalid", PathStyleAccess: true,
		}},
	}
}

func newRustTestIntent(role string) *v1alpha1.PodCreationIntent {
	return &v1alpha1.PodCreationIntent{Name: "rust-1", Role: role, Zone: "zone-a",
		Fleet: "initial", Revision: "revision", Sequence: 1, KeystoreUID: "credential-uid"}
}

func TestRustRendersBothRolesAndPreservesAdmissionBoundary(t *testing.T) {
	for _, role := range []string{"search", "ingest"} {
		t.Run(role, func(t *testing.T) {
			instance := rustInstanceForTest()
			desired, err := renderGatedPod(instance, newRustTestIntent(role), nil, "", "")
			if err != nil {
				t.Fatal(err)
			}
			container := desired.Spec.Containers[0]
			if !slices.Equal(container.Command, []string{rustBinary}) || len(container.Args) != 0 ||
				container.ReadinessProbe.HTTPGet.Path != "/_serverless/ready" ||
				!slices.Equal(container.Lifecycle.PreStop.Exec.Command, []string{rustDrain}) ||
				!hasPlacementGate(desired) || desired.Spec.TerminationGracePeriodSeconds == nil || *desired.Spec.TerminationGracePeriodSeconds < 95 {
				t.Fatalf("unexpected Rust Pod contract: %#v", container)
			}
			env := make(map[string]corev1.EnvVar)
			for _, e := range container.Env {
				env[e.Name] = e
			}
			for name, value := range map[string]string{"OSS_ROLES": role, "OSS_NODE_ID": "rust-1",
				"OSS_ADVERTISE_ADDR": "$(POD_IP):9300", "OSS_MEMORY_BYTES": "805306368",
				"OSS_BASE": "operator-rust/instance-rust/", "OSS_S3_BUCKET": "rust-isolated",
				"OSS_PAGE_CACHE_DIR": "/var/lib/serverless/pages", "OSS_PAGE_CACHE_BYTES": "1073741824"} {
				if env[name].Value != value {
					t.Errorf("%s=%q, want %q", name, env[name].Value, value)
				}
			}
			key := env["OSS_S3_SECRET_KEY"]
			if key.Value != "" || key.ValueFrom.SecretKeyRef.Name != "rust-s3" || key.ValueFrom.SecretKeyRef.Key != rustSecretKey {
				t.Fatal("storage key must be a Secret reference")
			}
			observed := desired.DeepCopy()
			observed.UID = "pod"
			if err := validateAdmittedGatedPod(desired, observed); err != nil {
				t.Fatal(err)
			}
			mutations := map[string]func(*corev1.Pod){
				"drop drain":    func(p *corev1.Pod) { p.Spec.Containers[0].Lifecycle = nil },
				"change role":   func(p *corev1.Pod) { p.Spec.Containers[0].Env[5].Value = "other" },
				"share process": func(p *corev1.Pod) { yes := true; p.Spec.ShareProcessNamespace = &yes },
				"sidecar":       func(p *corev1.Pod) { p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "added"}) },
				"read secret volume": func(p *corev1.Pod) {
					p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "leak", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "rust-s3"}}})
				},
			}
			for name, mutate := range mutations {
				bad := observed.DeepCopy()
				mutate(bad)
				if err := validateAdmittedGatedPod(desired, bad); err == nil {
					t.Errorf("admission accepted %s", name)
				}
			}
		})
	}
}

func TestRustRequiresApprovedImageAndImmutableCredentials(t *testing.T) {
	instance := rustInstanceForTest()
	immutable := true
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "rust-s3", Namespace: instance.Namespace, UID: "credential-uid"},
		Immutable:  &immutable, Data: map[string][]byte{rustAccessKey: []byte("test-access"), rustSecretKey: []byte("test-secret")},
	}
	r := &InstanceReconciler{Core: fake.NewSimpleClientset(s).CoreV1(), DevelopmentPeerDNSImage: "java", DevelopmentClusterDomain: "cluster.local"}
	if _, err := r.peerDNSDomain(instance); err == nil {
		t.Fatal("unapproved Rust digest was accepted")
	}
	r.DevelopmentRustImage = instance.Spec.Image
	if domain, err := r.peerDNSDomain(instance); domain != "" || err != nil {
		t.Fatalf("Java DNS flags should not affect Rust: %q %v", domain, err)
	}
	if got, err := r.resolveKeystore(context.Background(), instance); err != nil || got != "credential-uid" {
		t.Fatalf("unexpected credential pin %q, %v", got, err)
	}
	if err := r.checkKeystoreUID(context.Background(), instance, "replacement"); err == nil {
		t.Fatal("different Secret identity was accepted")
	}
	s.Immutable = nil
	r.Core = fake.NewSimpleClientset(s).CoreV1()
	if _, err := r.resolveKeystore(context.Background(), instance); err == nil {
		t.Fatal("mutable Secret was accepted")
	}
}

func TestRustRejectsUnsupportedInputsAndJavaRevisionDoesNotChange(t *testing.T) {
	rust := rustInstanceForTest()
	java := rust.DeepCopy()
	java.Spec.Storage.Credentials = nil
	java.Spec.RuntimeEngine = ""
	legacyRevision, err := podRevision(java, "")
	if err != nil {
		t.Fatal(err)
	}
	java.Spec.RuntimeEngine = "Java"
	explicit, err := podRevision(java, "")
	if err != nil || explicit != legacyRevision {
		t.Fatalf("explicit Java changed the existing revision: %s %s %v", explicit, legacyRevision, err)
	}
	for name, mutate := range map[string]func(*v1alpha1.OpenSearchServerless){
		"TLS":                     func(o *v1alpha1.OpenSearchServerless) { o.Spec.TLS = &v1alpha1.TLSConfig{} },
		"rollout":                 func(o *v1alpha1.OpenSearchServerless) { o.Spec.Rollout = &v1alpha1.Rollout{Strategy: "Rolling"} },
		"workload identity":       func(o *v1alpha1.OpenSearchServerless) { o.Spec.Storage.Credentials.Type = "WorkloadIdentity" },
		"legacy endpoint":         func(o *v1alpha1.OpenSearchServerless) { o.Status.PrimaryStore.Endpoint = "s3.example.invalid" },
		"virtual host addressing": func(o *v1alpha1.OpenSearchServerless) { o.Status.PrimaryStore.PathStyleAccess = false },
	} {
		bad := rust.DeepCopy()
		mutate(bad)
		if _, err := renderGatedPod(bad, newRustTestIntent("search"), nil, "", ""); err == nil {
			t.Errorf("allowed unsupported %s", name)
		}
	}
}
