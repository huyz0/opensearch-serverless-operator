//go:build envtest

package v1alpha2_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

const digest = "@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func startAPIServer(t *testing.T) client.Client {
	t.Helper()
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "generated-v1alpha2")}, ErrorIfCRDPathMissing: true}
	config, err := env.Start()
	if err != nil {
		t.Fatalf("start API server: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	scheme := runtime.NewScheme()
	if err := v1alpha2.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func validInstance(name string) *v1alpha2.OpenSearchServerless {
	return &v1alpha2.OpenSearchServerless{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1alpha2.OpenSearchServerlessSpec{
			Image: "registry.example/oss-node" + digest,
			Store: v1alpha2.Store{S3: v1alpha2.S3Store{
				Bucket: "bucket", Region: "us-east-1", Endpoint: "http://rustfs.example:9000",
				PathStyleAccess: true, CredentialsSecretRef: v1alpha2.LocalReference{Name: "s3"},
			}},
			NodeSettings:    map[string]string{"serverless.node.jobs": "4"},
			ClusterSettings: map[string]string{"serverless.search.drain.settle": "5000"},
			Edge:            &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, SecretRef: v1alpha2.LocalReference{Name: "tls"}}},
			Files:           []v1alpha2.FileMount{{Name: "ldap-ca", SecretRef: &v1alpha2.LocalReference{Name: "ldap"}, MountPath: "/etc/oss/ldap"}},
			Pools: map[string]v1alpha2.Pool{
				v1alpha2.RoleIngest: {
					Zones: map[string]v1alpha2.Zone{"zone-a": {Replicas: 2, MinServing: 1}},
					Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("1Gi"),
					}},
				},
			},
		},
	}
}

func TestAPIServerAcceptsAValidInstanceAndDefaultsMembership(t *testing.T) {
	c := startAPIServer(t)
	instance := validInstance("valid")
	if err := c.Create(context.Background(), instance); err != nil {
		t.Fatalf("create: %v", err)
	}
	if instance.Spec.Membership != v1alpha2.MembershipS3Lease {
		t.Fatalf("membership defaulted to %q", instance.Spec.Membership)
	}
	instance.Status.Revision = "r1"
	instance.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, Reason: "Progressing", Message: "m", LastTransitionTime: metav1.Now()}}
	if err := c.Status().Update(context.Background(), instance); err != nil {
		t.Fatalf("status update: %v", err)
	}
}

func TestAPIServerRefusesInvalidInstances(t *testing.T) {
	c := startAPIServer(t)
	cases := map[string]struct {
		mutate func(*v1alpha2.OpenSearchServerless)
		want   string
	}{
		"image without digest": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Image = "registry.example/oss-node:latest" }, "spec.image"},
		"operator-owned node setting": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = map[string]string{"serverless.node.roles": "search"}
		}, "cannot be overridden"},
		"operator-owned prefix in a pool": {func(i *v1alpha2.OpenSearchServerless) {
			p := i.Spec.Pools[v1alpha2.RoleIngest]
			p.NodeSettings = map[string]string{"serverless.node.s3_bucket": "other"}
			i.Spec.Pools[v1alpha2.RoleIngest] = p
		}, "cannot be overridden"},
		"operator-owned secret setting": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.SecretSettings = map[string]v1alpha2.SecretKeyReference{"serverless.membership.k8s.token_file": {SecretRef: v1alpha2.LocalReference{Name: "x"}, Key: "k"}}
		}, "cannot be overridden"},
		"unknown pool": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Pools["coordinator"] = i.Spec.Pools[v1alpha2.RoleIngest]
		}, "pools are named ingest or search"},
		"floor above replicas": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Pools[v1alpha2.RoleIngest].Zones["zone-a"] = v1alpha2.Zone{Replicas: 1, MinServing: 2}
		}, "minServing cannot exceed replicas"},
		"edge on the HTTP port": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Edge.TLS.Port = 9200 }, "cannot reuse 9200"},
		"two edge listeners on one port": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Edge.H2C = &v1alpha2.Listener{Port: 9443}
		}, "edge ports must differ"},
		"file with two sources": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Files[0].ConfigMapRef = &v1alpha2.LocalReference{Name: "c"}
		}, "exactly one of secretRef and configMapRef"},
		"file over the node's data": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Files[0].MountPath = "/var/lib/serverless/pages"
		}, "reserved"},
		"endpoint with a path": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Store.S3.Endpoint = "https://s3.example/bucket"
		}, "spec.store.s3.endpoint"},
		"unknown membership": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Membership = "zookeeper" }, "spec.membership"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			instance := validInstance(strings.ReplaceAll(name, " ", "-"))
			tc.mutate(instance)
			err := c.Create(context.Background(), instance)
			if err == nil {
				t.Fatalf("accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}
