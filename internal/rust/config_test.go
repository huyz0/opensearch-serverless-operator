package rust

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
	"github.com/huyz0/opensearch-serverless-operator/internal/rust/lifecycle"
)

func testInstance() *v1alpha2.OpenSearchServerless {
	pool := func(zone string, memory string) *v1alpha2.Pool {
		return &v1alpha2.Pool{
			Zones: []v1alpha2.Zone{{Name: zone, Replicas: 2, MinServing: 1}},
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse(memory),
			}},
		}
	}
	return &v1alpha2.OpenSearchServerless{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "ns", UID: "uid-1"},
		Spec: v1alpha2.OpenSearchServerlessSpec{
			Image:      "registry.example/oss-node@sha256:" + strings.Repeat("a", 64),
			Membership: v1alpha2.MembershipS3Lease,
			Store: v1alpha2.Store{S3: v1alpha2.S3Store{Bucket: "bucket", Region: "us-east-1", Endpoint: "http://rustfs:9000",
				CredentialsSecretRef: v1alpha2.LocalReference{Name: "s3"}}},
			NodeSettings: v1alpha2.NodeSettings{"serverless.node.edge_threads": "4"},
			Ingest:       pool("zone-a", "2Gi"),
			Search:       pool("zone-b", "1Gi"),
		},
	}
}

// fileSettings parses the rendered file back into a map.
func fileSettings(t *testing.T, text string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, ": ")
		if !ok {
			t.Fatalf("bad line %q", line)
		}
		out[key] = strings.Trim(value, `"`)
	}
	return out
}

func TestNodeConfigRendersOwnedAndDerivedKeys(t *testing.T) {
	i := testInstance()
	i.Spec.NodeSettings["http.max_content_length"] = "100mb"
	i.Spec.Search.NodeSettings = v1alpha2.NodeSettings{"serverless.node.edge_threads": "8"}
	i.Spec.SecretSettings = v1alpha2.SecretSettings{"serverless.node.security_ldap_bind_password": {SecretRef: v1alpha2.LocalReference{Name: "ldap"}, Key: "pw"}}
	size := resource.MustParse("4Gi")
	i.Spec.Search.PageCache = &v1alpha2.PageCache{Size: &size}
	i.Spec.Edge = &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, SecretRef: v1alpha2.LocalReference{Name: "tls"}}, H3: &v1alpha2.Listener{Port: 9443}}
	ingest := fileSettings(t, NodeConfig(i, v1alpha2.RoleIngest))
	search := fileSettings(t, NodeConfig(i, v1alpha2.RoleSearch))
	want := map[string]string{
		"cluster.name": "demo", "serverless.node.roles": "ingest", "serverless.node.base": "uid-1/",
		"serverless.node.store": "s3", "serverless.node.s3_bucket": "bucket", "serverless.node.s3_access_key": "${S3_ACCESS_KEY_ID}",
		"serverless.node.memory_bytes": "1610612736", "serverless.node.page_cache_bytes": "1073741824",
		"serverless.node.edge_threads": "4", "http.max_content_length": "100mb",
		"serverless.node.security_ldap_bind_password": "${SECRET_SETTING_0}",
		"serverless.node.edge_tls_addr":               "0.0.0.0:9443", "serverless.node.edge_h3_addr": "0.0.0.0:9443",
	}
	for k, v := range want {
		if ingest[k] != v {
			t.Errorf("ingest %s = %q, want %q", k, ingest[k], v)
		}
	}
	if search["serverless.node.roles"] != "search" || search["serverless.node.edge_threads"] != "8" ||
		search["serverless.node.page_cache_bytes"] != "4294967296" || search["serverless.node.memory_bytes"] != "805306368" {
		t.Errorf("search pool overrides not rendered: %v", search)
	}
}

func TestNodeConfigQuotesValues(t *testing.T) {
	i := testInstance()
	i.Spec.NodeSettings["a.b"] = "x\"\nserverless.node.store: fs"
	text := NodeConfig(i, v1alpha2.RoleIngest)
	if strings.Contains(text, "\nserverless.node.store: fs") {
		t.Fatalf("a value broke out of its line:\n%s", text)
	}
}

func TestValidate(t *testing.T) {
	cases := map[string]struct {
		mutate func(*v1alpha2.OpenSearchServerless)
		want   string
	}{
		"valid":                {func(*v1alpha2.OpenSearchServerless) {}, ""},
		"unknown node setting": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["serverless.node.nope"] = "1" }, "not a node setting"},
		"value and group": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Search.NodeSettings = v1alpha2.NodeSettings{"foo": "1", "foo.bar": "2"}
		}, "both a value and a group"},
		"value and group with a sibling between": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Search.NodeSettings = v1alpha2.NodeSettings{"foo": "1", "foo-x": "2", "foo.bar": "3"}
		}, "both a value and a group"},
		"group over an owned key":   {func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["node.name.x"] = "1" }, "both a value and a group"},
		"value over an owned group": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["node"] = "1" }, "both a value and a group"},
		"unknown placeholder":       {func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["a.b"] = "${NOPE}" }, "defines no NOPE"},
		"unclosed placeholder":      {func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["a.b"] = "${POD_NAME" }, "not closed"},
		"placeholder with default": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.NodeSettings["a.b"] = "${NOPE:${POD_NAME}}-x"
		}, ""},
		"placeholder of a pod variable": {func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["a.b"] = "${POD_IP}" }, ""},
		"bad placeholder in a default":  {func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["a.b"] = "${NOPE:${ALSO_NOPE}}" }, "defines no ALSO_NOPE"},
		"membership in cluster settings": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"serverless.membership.poll_ms": {Raw: []byte(`500`)}}
		}, "follows spec.membership"},
		"cluster settings": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"search.max_buckets": {Raw: []byte(`100`)}}
		}, ""},
		"cluster setting given as an object": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"cluster.routing": {Raw: []byte(` {"allocation":{"enable":"none"}}`)}}
		}, "is an object"},
		"security": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Security = &v1alpha2.Security{AdminSecretRef: v1alpha2.LocalReference{Name: "admin"}}
		}, ""},
		"name with a dot":         {func(i *v1alpha2.OpenSearchServerless) { i.Name = "prod.search" }, "metadata.name"},
		"name with a digit first": {func(i *v1alpha2.OpenSearchServerless) { i.Name = "1st" }, "metadata.name"},
		"name too long":           {func(i *v1alpha2.OpenSearchServerless) { i.Name = strings.Repeat("a", 43) }, "metadata.name"},
		"longest name":            {func(i *v1alpha2.OpenSearchServerless) { i.Name = strings.Repeat("a", 42) }, ""},
		"no CPU":                  {func(i *v1alpha2.OpenSearchServerless) { delete(i.Spec.Search.Resources.Requests, corev1.ResourceCPU) }, "CPU request"},
		"kubernetes membership":   {func(i *v1alpha2.OpenSearchServerless) { i.Spec.Membership = v1alpha2.MembershipKubernetes }, ""},
		"kubernetes membership without ingest": {func(i *v1alpha2.OpenSearchServerless) {
			i.Spec.Membership, i.Spec.Ingest = v1alpha2.MembershipKubernetes, nil
		}, "needs one"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			i := testInstance()
			tc.mutate(i)
			err := Validate(i)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("error %v does not mention %q", err, tc.want)
			}
		})
	}
}

// Every serverless.node.* key the operator owns is one the pinned node reads,
// so a renamed node key shows up here rather than as a node that will not boot.
func TestOwnedNodeKeysAreNodeSettings(t *testing.T) {
	for _, key := range v1alpha2.OwnedSettingKeys {
		if strings.HasPrefix(key, "serverless.node.") && !knownNodeSettings[key] {
			t.Errorf("%s is owned but not in node_settings.txt", key)
		}
	}
	i := testInstance()
	i.Spec.Security = &v1alpha2.Security{AdminSecretRef: v1alpha2.LocalReference{Name: "admin"}}
	i.Spec.Edge = &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, SecretRef: v1alpha2.LocalReference{Name: "t"}, ClientCASecretRef: &v1alpha2.LocalReference{Name: "c"}},
		H2C: &v1alpha2.Listener{Port: 9201}, GRPC: &v1alpha2.Listener{Port: 9202}, H3: &v1alpha2.Listener{Port: 9443}}
	i.Spec.Plugins = []v1alpha2.Plugin{{Name: "p1", Image: "x@sha256:" + strings.Repeat("b", 64)}}
	i.Spec.PluginPolicy = &apiextensionsv1.JSON{Raw: []byte(`{"plugins":[]}`)}
	owned := map[string]bool{}
	for _, k := range v1alpha2.OwnedSettingKeys {
		owned[k] = true
	}
	for key := range nodeSettings(i, v1alpha2.RoleIngest) {
		if strings.HasPrefix(key, "serverless.node.") && !knownNodeSettings[key] {
			t.Errorf("rendered %s is not a node setting", key)
		}
		if key != "serverless.node.edge_threads" && !owned[key] {
			t.Errorf("rendered %s is not refused to users", key)
		}
	}
}

func TestNodePodShape(t *testing.T) {
	i := testInstance()
	i.Spec.Files = []v1alpha2.FileMount{{Name: "ldap-ca", SecretRef: &v1alpha2.LocalReference{Name: "ldap"}}}
	i.Spec.Edge = &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, SecretRef: v1alpha2.LocalReference{Name: "tls"}}, H3: &v1alpha2.Listener{Port: 9443}}
	pod := NodePod(i, v1alpha2.RoleSearch, "zone-b", "rev1234567890abcd")
	c := pod.Spec.Containers[0]
	if got := strings.Join(c.Args, " "); got != "-Enode.name=$(POD_NAME) -Eserverless.node.advertise_addr=$(POD_IP):9300 -Enode.attr.zone=zone-b" {
		t.Errorf("args %q", got)
	}
	mounted := false
	for _, m := range c.VolumeMounts {
		if m.MountPath == "/etc/oss-files/ldap-ca" && m.ReadOnly {
			mounted = true
		}
	}
	if !mounted {
		t.Errorf("file not mounted under /etc/oss-files: %v", c.VolumeMounts)
	}
	udp := false
	for _, p := range c.Ports {
		if p.Name == "h3" && p.Protocol == corev1.ProtocolUDP && p.ContainerPort == 9443 {
			udp = true
		}
	}
	if !udp {
		t.Errorf("no UDP h3 port: %v", c.Ports)
	}
	if pod.Labels[LabelZone] != "zone-b" || pod.Labels[LabelRole] != "search" || pod.Labels[LabelRevision] != "rev1234567890abcd" {
		t.Errorf("labels %v", pod.Labels)
	}
	for _, e := range c.Env {
		if strings.HasPrefix(e.Name, "OSS_") {
			t.Errorf("Pod sets deprecated %s", e.Name)
		}
	}
	if *pod.Spec.TerminationGracePeriodSeconds != 120 || pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Errorf("grace or token mount wrong")
	}
}

func TestRevisionChangesWithNodeConfigOnly(t *testing.T) {
	a := testInstance()
	base := PoolRevisions(a, "c1").Combined()
	b := testInstance()
	b.Spec.Ingest.Zones[0].Replicas = 9
	b.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"x.y": {Raw: []byte(`1`)}}
	if PoolRevisions(b, "c1").Combined() != base {
		t.Errorf("replicas or cluster settings changed the revision")
	}
	seconds := int64(30)
	tolerate := func() *v1alpha2.OpenSearchServerless {
		i := testInstance()
		s := seconds
		i.Spec.Search.Tolerations = []corev1.Toleration{{Key: "k", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &s}}
		return i
	}
	if a, b := PoolRevisions(tolerate(), "c1").Combined(), PoolRevisions(tolerate(), "c1").Combined(); a != b {
		t.Errorf("equal tolerations hash differently")
	}
	longer := tolerate()
	*longer.Spec.Search.Tolerations[0].TolerationSeconds = 60
	if PoolRevisions(longer, "c1").Combined() == PoolRevisions(tolerate(), "c1").Combined() {
		t.Errorf("tolerationSeconds is not part of the revision")
	}
	c := testInstance()
	c.Spec.NodeSettings["serverless.node.edge_threads"] = "5"
	if PoolRevisions(c, "c1").Combined() == base || PoolRevisions(a, "c2").Combined() == base {
		t.Errorf("node settings or credentials did not change the revision")
	}
}

func TestSecurityProbesThroughTheHelperWithTheAdminCredentials(t *testing.T) {
	i := testInstance()
	plain := NodePod(i, v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd").Spec.Containers[0]
	if plain.ReadinessProbe.HTTPGet == nil || plain.ReadinessProbe.Exec != nil {
		t.Fatalf("without security the probe is not HTTP: %+v", plain.ReadinessProbe)
	}
	i.Spec.Security = &v1alpha2.Security{AdminSecretRef: v1alpha2.LocalReference{Name: "admin"}}
	c := NodePod(i, v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd").Spec.Containers[0]
	if c.ReadinessProbe.HTTPGet != nil || c.ReadinessProbe.Exec == nil || strings.Join(c.ReadinessProbe.Exec.Command, " ") != lifecycle.Binary+" "+lifecycle.Ready {
		t.Fatalf("probe %+v", c.ReadinessProbe)
	}
	keys := map[string]string{}
	for _, e := range c.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil && e.ValueFrom.SecretKeyRef.Name == "admin" {
			keys[e.Name] = e.ValueFrom.SecretKeyRef.Key
		}
	}
	if keys["SECURITY_ADMIN_USER"] != "username" || keys["SECURITY_ADMIN_PASSWORD"] != "password" || keys["SECURITY_ADMIN_HASH"] != "password-hash" {
		t.Fatalf("admin env %v", keys)
	}
	settings := fileSettings(t, NodeConfig(i, v1alpha2.RoleIngest))
	if settings["serverless.node.security"] != "true" || settings["serverless.node.security_admin_hash"] != "${SECURITY_ADMIN_HASH}" {
		t.Fatalf("security keys %v", settings)
	}
}

// A Pod on a node that stops reporting is evicted after a minute, not the
// five the API server's default allows, so its replacement starts on a live
// node sooner; a pool's own toleration for the same taint wins.
func TestPodsLeaveALostNodeAfterAMinute(t *testing.T) {
	seconds := func(ts []corev1.Toleration, key string) (int64, int) {
		var got int64 = -1
		n := 0
		for _, tol := range ts {
			if tol.Key == key {
				n++
				if tol.TolerationSeconds != nil && tol.Effect == corev1.TaintEffectNoExecute && tol.Operator == corev1.TolerationOpExists {
					got = *tol.TolerationSeconds
				}
			}
		}
		return got, n
	}
	i := testInstance()
	ts := NodePod(i, v1alpha2.RoleSearch, "zone-a", "rev1234567890abcd").Spec.Tolerations
	for _, key := range []string{"node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"} {
		if got, n := seconds(ts, key); got != 60 || n != 1 {
			t.Fatalf("%s tolerated for %ds (%d tolerations), want 60s once", key, got, n)
		}
	}
	own := int64(600)
	i.Spec.Search.Tolerations = []corev1.Toleration{{Key: "node.kubernetes.io/unreachable", Operator: corev1.TolerationOpExists,
		Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &own}}
	ts = NodePod(i, v1alpha2.RoleSearch, "zone-a", "rev1234567890abcd").Spec.Tolerations
	if got, n := seconds(ts, "node.kubernetes.io/unreachable"); got != 600 || n != 1 {
		t.Fatalf("pool's unreachable toleration replaced: %ds (%d)", got, n)
	}
	if got, _ := seconds(ts, "node.kubernetes.io/not-ready"); got != 60 {
		t.Fatalf("not-ready toleration %ds with only unreachable set by the pool", got)
	}
	if len(i.Spec.Search.Tolerations) != 1 {
		t.Fatalf("the spec's tolerations were changed: %v", i.Spec.Search.Tolerations)
	}
	// A pool that tolerates every taint forever keeps that: a 60 s default
	// beside it would win, as the shortest matching toleration does.
	i.Spec.Search.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	ts = NodePod(i, v1alpha2.RoleSearch, "zone-a", "rev1234567890abcd").Spec.Tolerations
	if len(ts) != 1 {
		t.Fatalf("defaults added beside a toleration of everything: %v", ts)
	}
}

// A node that stops answering is restarted: the helper's live check passes
// on any answer, so a booting, draining or overloaded node is left alone, and
// the startup probe gives a slow boot its time before liveness counts.
func TestANodeThatStopsAnsweringIsRestarted(t *testing.T) {
	for _, security := range []bool{false, true} {
		i := testInstance()
		if security {
			i.Spec.Security = &v1alpha2.Security{AdminSecretRef: v1alpha2.LocalReference{Name: "admin"}}
		}
		c := NodePod(i, v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd").Spec.Containers[0]
		for name, probe := range map[string]*corev1.Probe{"startup": c.StartupProbe, "liveness": c.LivenessProbe} {
			if probe == nil || probe.Exec == nil || strings.Join(probe.Exec.Command, " ") != lifecycle.Binary+" "+lifecycle.Live {
				t.Fatalf("security %v: %s probe %+v", security, name, probe)
			}
		}
		if budget := c.StartupProbe.PeriodSeconds * c.StartupProbe.FailureThreshold; budget < 300 {
			t.Errorf("startup allows %ds, want at least 300", budget)
		}
		// A store outage can hold the node's request workers; liveness
		// must outlast a short one rather than restart every node at once.
		if budget := c.LivenessProbe.PeriodSeconds * c.LivenessProbe.FailureThreshold; budget < 120 {
			t.Errorf("liveness restarts after %ds of silence, want at least 120", budget)
		}
		// A silent node cannot drain: its kill skips most of the drain grace.
		if g := c.LivenessProbe.TerminationGracePeriodSeconds; g == nil || *g > 15 {
			t.Errorf("liveness kill grace %v, want at most 15s", g)
		}
		if c.LivenessProbe.TimeoutSeconds <= 4 {
			t.Errorf("liveness timeout %ds does not cover the helper's 4s call", c.LivenessProbe.TimeoutSeconds)
		}
	}
}

// A node that refuses its configuration exits after printing why; the log
// tail must become the termination message the status repeats.
func TestNodeLogTailBecomesTheTerminationMessage(t *testing.T) {
	c := NodePod(testInstance(), v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd").Spec.Containers[0]
	if c.TerminationMessagePolicy != corev1.TerminationMessageFallbackToLogsOnError {
		t.Fatalf("termination message policy %q", c.TerminationMessagePolicy)
	}
}

// templatePin is the hash of the Pod rendered for testInstance at
// podTemplateVersion. A change to NodePod that every instance gets moves the
// hash: raise podTemplateVersion, so running Pods roll onto the change, and
// then update both values here.
const (
	templatePin        = "c942209c24a97351"
	templatePinVersion = "v2"
)

func TestAPodTemplateChangeRaisesTheTemplateVersion(t *testing.T) {
	rendered, err := json.Marshal(NodePod(testInstance(), v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(rendered)
	got := hex.EncodeToString(sum[:8])
	if podTemplateVersion != templatePinVersion || got != templatePin {
		t.Fatalf("the Pod template is %s at %s, pinned %s at %s: if NodePod changed for every instance, raise podTemplateVersion; then pin both",
			got, podTemplateVersion, templatePin, templatePinVersion)
	}
}

func TestPoolRevisionsChangeOnlyWithTheirOwnPool(t *testing.T) {
	base := PoolRevisions(testInstance(), "c1")
	search := testInstance()
	search.Spec.Search.NodeSettings = v1alpha2.NodeSettings{"serverless.node.edge_threads": "7"}
	search.Spec.Search.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("3")
	got := PoolRevisions(search, "c1")
	if got[v1alpha2.RoleIngest] != base[v1alpha2.RoleIngest] || got[v1alpha2.RoleSearch] == base[v1alpha2.RoleSearch] {
		t.Errorf("a search-only change: %v, was %v", got, base)
	}
	ingest := testInstance()
	ingest.Spec.Ingest.NodeSelector = map[string]string{"pool": "writers"}
	got = PoolRevisions(ingest, "c1")
	if got[v1alpha2.RoleIngest] == base[v1alpha2.RoleIngest] || got[v1alpha2.RoleSearch] != base[v1alpha2.RoleSearch] {
		t.Errorf("an ingest-only change: %v, was %v", got, base)
	}
	image := testInstance()
	image.Spec.Image = "registry.example/oss-node@sha256:" + strings.Repeat("b", 64)
	for name, changed := range map[string]Revisions{"image": PoolRevisions(image, "c1"), "pins": PoolRevisions(testInstance(), "c2")} {
		if changed[v1alpha2.RoleIngest] == base[v1alpha2.RoleIngest] || changed[v1alpha2.RoleSearch] == base[v1alpha2.RoleSearch] {
			t.Errorf("%s did not change both pools: %v", name, changed)
		}
	}
	if base.Combined() == got.Combined() {
		t.Errorf("the combined revision did not follow a pool's")
	}
}
