//go:build envtest

package v1alpha2_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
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

func resources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("1Gi"),
	}}
}

func validInstance(name string) *v1alpha2.OpenSearchServerless {
	return &v1alpha2.OpenSearchServerless{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1alpha2.OpenSearchServerlessSpec{
			Image: "registry.example/oss-node" + digest,
			Store: v1alpha2.Store{S3: v1alpha2.S3Store{
				Bucket: "bucket", Region: "us-east-1", Endpoint: "http://rustfs.example:9000",
				CredentialsSecretRef: v1alpha2.LocalReference{Name: "s3"},
			}},
			NodeSettings:    v1alpha2.NodeSettings{"serverless.node.jobs": "4"},
			ClusterSettings: map[string]apiextensionsv1.JSON{"serverless.search.drain.settle": {Raw: []byte(`"5s"`)}},
			Edge:            &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, SecretRef: v1alpha2.LocalReference{Name: "tls"}}},
			Files:           []v1alpha2.FileMount{{Name: "ldap-ca", SecretRef: &v1alpha2.LocalReference{Name: "ldap"}}},
			Ingest: &v1alpha2.Pool{
				Zones:     []v1alpha2.Zone{{Name: "zone-a", Replicas: 2, MinServing: 1}},
				Resources: resources(),
			},
		},
	}
}

// fullInstance sets every field, so a rule that refuses a valid value fails here.
func fullInstance(name string) *v1alpha2.OpenSearchServerless {
	i := validInstance(name)
	min := int32(10)
	size := resource.MustParse("4Gi")
	i.Spec.Membership = v1alpha2.MembershipKubernetes
	i.Spec.NodeSettings = v1alpha2.NodeSettings{
		"serverless.node.jobs": "4", "serverless.node.edge_threads": "2", "serverless.node.edge_max_connections": "1000",
		"http.max_content_length": "100mb",
	}
	i.Spec.SecretSettings = v1alpha2.SecretSettings{"serverless.node.security_ldap_bind_password": {SecretRef: v1alpha2.LocalReference{Name: "ldap"}, Key: "password"}}
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{
		"serverless.search.drain.settle": {Raw: []byte(`"5s"`)}, "a.number": {Raw: []byte(`3`)}, "a.list": {Raw: []byte(`["x","y"]`)},
	}
	i.Spec.Store.S3.Prefix = "8c4e0f2a-old-uid/"
	i.Spec.NetworkPolicy = &v1alpha2.NetworkPolicy{
		Clients: []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "app"}}}},
		Metrics: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8"}}},
	}
	i.Spec.Edge = &v1alpha2.Edge{
		TLS: &v1alpha2.EdgeTLS{Port: 9443, SecretRef: v1alpha2.LocalReference{Name: "tls"}, ClientCASecretRef: &v1alpha2.LocalReference{Name: "ca"}, PlainHTTP: v1alpha2.PlainHTTPExposed},
		H2C: &v1alpha2.Listener{Port: 9201}, GRPC: &v1alpha2.Listener{Port: 9400}, H3: &v1alpha2.Listener{Port: 9443},
	}
	i.Spec.Files = []v1alpha2.FileMount{
		{Name: "ldap-ca", SecretRef: &v1alpha2.LocalReference{Name: "ldap"}},
		{Name: "saml", ConfigMapRef: &v1alpha2.LocalReference{Name: "saml"}},
	}
	i.Spec.Security = &v1alpha2.Security{AdminSecretRef: v1alpha2.LocalReference{Name: "admin"}}
	i.Spec.Plugins = []v1alpha2.Plugin{{Name: "my-plugin", Image: "registry.example/plugin" + digest}}
	i.Spec.PluginPolicy = &apiextensionsv1.JSON{Raw: []byte(`{"plugins":[{"id":"my-plugin","tier":"native","library":"/etc/oss-plugins/my-plugin/libp.so","sha256":"` + strings.Repeat("a", 64) + `"}]}`)}
	i.Spec.Ingest.Zones = []v1alpha2.Zone{{Name: "us-east-1a", Replicas: 2, MinServing: 1}, {Name: "us-east-1b", Replicas: 1}}
	i.Spec.Ingest.NodeSettings = v1alpha2.NodeSettings{"serverless.node.jobs": "8"}
	class := "gp3"
	i.Spec.Ingest.PageCache = &v1alpha2.PageCache{Size: &size, Volume: &v1alpha2.PageCacheVolume{Type: v1alpha2.PageCachePersistent, StorageClassName: &class}}
	i.Spec.Ingest.MinReadySeconds = &min
	i.Spec.Ingest.NodeSelector = map[string]string{"pool": "oss"}
	i.Spec.Ingest.Tolerations = []corev1.Toleration{{Key: "oss", Operator: corev1.TolerationOpExists}}
	i.Spec.Search = &v1alpha2.Pool{Zones: []v1alpha2.Zone{{Name: "us-east-1a", Replicas: 3, MinServing: 2}}, Resources: corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("768Mi")},
	}}
	return i
}

func TestAPIServerAcceptsEveryField(t *testing.T) {
	c := startAPIServer(t)
	if err := c.Create(context.Background(), fullInstance("full")); err != nil {
		t.Fatalf("create: %v", err)
	}
}

func TestAPIServerKeepsBucketRegionAndMembership(t *testing.T) {
	c := startAPIServer(t)
	instance := validInstance("immutable")
	if err := c.Create(context.Background(), instance); err != nil {
		t.Fatal(err)
	}
	instance.Spec.Store.S3.Endpoint = "https://s3.us-east-1.amazonaws.com/"
	if err := c.Update(context.Background(), instance); err != nil {
		t.Fatalf("endpoint change refused: %v", err)
	}
	instance.Spec.Store.S3.Bucket = "other"
	err := c.Update(context.Background(), instance)
	if err == nil || !strings.Contains(err.Error(), "bucket and region cannot change") {
		t.Fatalf("bucket change: %v", err)
	}
	instance.Spec.Store.S3.Bucket = "bucket"
	instance.Spec.Membership = v1alpha2.MembershipKubernetes
	err = c.Update(context.Background(), instance)
	if err == nil || !strings.Contains(err.Error(), "membership cannot change") {
		t.Fatalf("membership change: %v", err)
	}
}

func TestAPIServerLetsThePrefixBeSetOrRemovedButNotChanged(t *testing.T) {
	c := startAPIServer(t)
	instance := validInstance("prefix")
	if err := c.Create(context.Background(), instance); err != nil {
		t.Fatal(err)
	}
	instance.Spec.Store.S3.Prefix = "uid-in-use/"
	if err := c.Update(context.Background(), instance); err != nil {
		t.Fatalf("setting the prefix once refused: %v", err)
	}
	instance.Spec.Store.S3.Prefix = "other/"
	err := c.Update(context.Background(), instance)
	if err == nil || !strings.Contains(err.Error(), "prefix cannot change from one value to another") {
		t.Fatalf("prefix changed: %v", err)
	}
	// A wrong value can be taken back, then set again.
	instance.Spec.Store.S3.Prefix = ""
	if err := c.Update(context.Background(), instance); err != nil {
		t.Fatalf("removing the prefix refused: %v", err)
	}
	instance.Spec.Store.S3.Prefix = "uid-in-use/"
	if err := c.Update(context.Background(), instance); err != nil {
		t.Fatalf("setting it again refused: %v", err)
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
		"image without digest":            {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Image = "registry.example/oss-node:latest" }, "spec.image"},
		"prefix without a trailing slash": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Store.S3.Prefix = "old" }, "spec.store.s3.prefix"},
		"prefix with a dot-dot segment":   {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Store.S3.Prefix = "a/../b/" }, "spec.store.s3.prefix"},
		"prefix with a leading slash":     {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Store.S3.Prefix = "/a/" }, "spec.store.s3.prefix"},
		"PodOnly with h2c": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Edge.TLS.PlainHTTP = v1alpha2.PlainHTTPPodOnly
			i.Spec.Edge.H2C = &v1alpha2.Listener{Port: 9201}
		}, "h2c cannot be set with it"},
		"unknown plainHTTP": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Edge.TLS.PlainHTTP = "Off" }, "spec.edge.tls.plainHTTP"},
		"operator-owned node setting": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"serverless.node.roles": "search"}
		}, "cannot be overridden"},
		"stock listen address": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"http.port": "9201"}
		}, "cannot be overridden"},
		"forced key": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"force.serverless.node.s3_endpoint": "http://elsewhere"}
		}, "cannot be overridden"},
		"path setting": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"path.data": "/x"}
		}, "cannot be overridden"},
		"store setting": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"serverless.store.bucket": "other"}
		}, "use clusterSettings"},
		"edge address": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"serverless.node.edge_h3_addr": "0.0.0.0:443"}
		}, "cannot be overridden"},
		"operator-owned key in a pool": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Ingest.NodeSettings = v1alpha2.NodeSettings{"serverless.node.s3_bucket": "other"}
		}, "cannot be overridden"},
		"operator-owned secret setting": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.SecretSettings = v1alpha2.SecretSettings{"serverless.node.s3_secret_key": {SecretRef: v1alpha2.LocalReference{Name: "x"}, Key: "k"}}
		}, "cannot be overridden"},
		"membership token in a secret setting": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.SecretSettings = v1alpha2.SecretSettings{"serverless.membership.k8s.token_file": {SecretRef: v1alpha2.LocalReference{Name: "x"}, Key: "k"}}
		}, "use clusterSettings"},
		"cluster setting in node settings": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"serverless.store.get_hedge.enabled": "true"}
		}, "use clusterSettings"},
		"empty page cache": {func(i *v1alpha2.OpenSearchServerless) {
			zero := resource.MustParse("0")
			i.Spec.Ingest.PageCache = &v1alpha2.PageCache{Size: &zero}
		}, "at least 1Mi"},
		"setting key with a space": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"a b": "c"}
		}, "dotted names"},
		"key both plain and secret": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Ingest.NodeSettings = v1alpha2.NodeSettings{"serverless.node.jobs": "2"}
			i.Spec.NodeSettings = nil
			i.Spec.SecretSettings = v1alpha2.SecretSettings{"serverless.node.jobs": {SecretRef: v1alpha2.LocalReference{Name: "x"}, Key: "k"}}
		}, "not both"},
		"setting key with an empty segment": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings = v1alpha2.NodeSettings{"a..b": "c"}
		}, "dotted names"},
		"no pool": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Ingest = nil }, "at least one of ingest and search"},
		"floor above replicas": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Ingest.Zones[0] = v1alpha2.Zone{Name: "zone-a", Replicas: 1, MinServing: 2}
		}, "minServing cannot exceed replicas"},
		"zone name that is no label value": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Ingest.Zones[0].Name = "zone a" }, "name"},
		"zone listed twice": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Ingest.Zones = append(i.Spec.Ingest.Zones, i.Spec.Ingest.Zones[0])
		}, "Duplicate value"},
		"no CPU request": {func(i *v1alpha2.OpenSearchServerless) { delete(i.Spec.Ingest.Resources.Requests, corev1.ResourceCPU) }, "request CPU"},
		"too little memory": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Ingest.Resources.Requests[corev1.ResourceMemory] = resource.MustParse("512Mi")
		}, "768Mi"},
		"edge on the HTTP port": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Edge.TLS.Port = 9200 }, "cannot reuse 9200"},
		"two edge listeners on one port": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Edge.GRPC = &v1alpha2.Listener{Port: 9443}
		}, "TCP edge ports must differ"},
		"h3 without tls": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Edge = &v1alpha2.Edge{H3: &v1alpha2.Listener{Port: 9443}}
		}, "h3 needs tls"},
		"file with two sources": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Files[0].ConfigMapRef = &v1alpha2.LocalReference{Name: "c"}
		}, "exactly one of secretRef and configMapRef"},
		"file name with a dot": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Files[0].Name = ".." }, "spec.files[0].name"},
		"endpoint with a path": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Store.S3.Endpoint = "https://s3.example/bucket"
		}, "spec.store.s3.endpoint"},
		"endpoint with a space": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Store.S3.Endpoint = "https://s3.example x"
		}, "spec.store.s3.endpoint"},
		"bucket with upper case": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Store.S3.Bucket = "Bucket" }, "spec.store.s3.bucket"},
		"unknown membership":     {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Membership = "zookeeper" }, "spec.membership"},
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

func persistentCache(size, class string) *v1alpha2.PageCache {
	q := resource.MustParse(size)
	return &v1alpha2.PageCache{Size: &q, Volume: &v1alpha2.PageCacheVolume{Type: v1alpha2.PageCachePersistent, StorageClassName: &class}}
}

func TestAPIServerLetsAPersistentPageCacheGrowButNotShrinkOrChangeClass(t *testing.T) {
	c := startAPIServer(t)
	ctx := context.Background()
	instance := validInstance("kept-cache")
	instance.Spec.Ingest.PageCache = persistentCache("10Gi", "gp3")
	if err := c.Create(ctx, instance); err != nil {
		t.Fatal(err)
	}
	instance.Spec.Ingest.PageCache = persistentCache("20Gi", "gp3")
	if err := c.Update(ctx, instance); err != nil {
		t.Fatalf("growing refused: %v", err)
	}
	refused := func(cache *v1alpha2.PageCache, want string) {
		t.Helper()
		was := instance.Spec.Ingest.PageCache
		instance.Spec.Ingest.PageCache = cache
		err := c.Update(ctx, instance)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("updated: %v", err)
		}
		instance.Spec.Ingest.PageCache = was
	}
	refused(persistentCache("5Gi", "gp3"), "can grow but not shrink")
	unset := persistentCache("1Gi", "gp3")
	unset.Size = nil
	refused(unset, "can grow but not shrink")
	refused(persistentCache("20Gi", "standard"), "keeps its storageClassName")
	// Through EmptyDir, the class and the size may change.
	instance.Spec.Ingest.PageCache = &v1alpha2.PageCache{Volume: &v1alpha2.PageCacheVolume{Type: v1alpha2.PageCacheEmptyDir}}
	if err := c.Update(ctx, instance); err != nil {
		t.Fatalf("switching to EmptyDir refused: %v", err)
	}
	instance.Spec.Ingest.PageCache = persistentCache("5Gi", "standard")
	if err := c.Update(ctx, instance); err != nil {
		t.Fatalf("switching back refused: %v", err)
	}
}

func TestAPIServerRefusesAClassWhereNoClaimIsMade(t *testing.T) {
	c := startAPIServer(t)
	empty, class := "", "gp3"
	cases := map[string]struct {
		volume v1alpha2.PageCacheVolume
		want   string
	}{
		"emptydir-with-class": {v1alpha2.PageCacheVolume{Type: v1alpha2.PageCacheEmptyDir, StorageClassName: &class}, "storageClassName is for Ephemeral and Persistent volumes"},
		"empty-class":         {v1alpha2.PageCacheVolume{Type: v1alpha2.PageCacheEphemeral, StorageClassName: &empty}, "storageClassName"},
		"unknown-type":        {v1alpha2.PageCacheVolume{Type: "HostPath"}, "type"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			instance := validInstance(name)
			volume := tc.volume
			instance.Spec.Ingest.PageCache = &v1alpha2.PageCache{Volume: &volume}
			err := c.Create(context.Background(), instance)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %v does not mention %q", err, tc.want)
			}
		})
	}
}
