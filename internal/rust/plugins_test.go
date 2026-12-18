package rust

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
	"github.com/huyz0/opensearch-serverless-operator/internal/rust/lifecycle"
)

var pluginDigest = "@sha256:" + strings.Repeat("b", 64)

func native(id, library string) string {
	return `{"id":"` + id + `","tier":"native","library":"` + library + `","sha256":"` + strings.Repeat("a", 64) + `"}`
}

func signedLib(extra string) string {
	return `{"plugins":[{"id":"p","tier":"native","library":"/etc/oss-plugins/p/l.so","signer":"` + strings.Repeat("d", 64) + `"` + extra + `}]}`
}

func TestValidatePluginPolicy(t *testing.T) {
	big := `{"plugins":[{"id":"` + strings.Repeat("w", maxPolicyBytes) + `"}]}`
	many := `{"plugins":[` + strings.TrimSuffix(strings.Repeat(`{"id":"w","tier":"wasm"},`, maxPolicyPlugins+1), ",") + `]}`
	cases := map[string]struct {
		plugins []string
		policy  string
		want    string
	}{
		"none":                        {nil, "", ""},
		"wasm needs no image":         {nil, `{"plugins":[{"id":"w","tier":"wasm","sha256":"` + strings.Repeat("c", 64) + `"}]}`, ""},
		"native from a listed image":  {[]string{"p_1"}, `{"plugins":[` + native("p", "/etc/oss-plugins/p_1/libp.so") + `]}`, ""},
		"image without a policy":      {[]string{"p"}, "", "must name each plugin"},
		"image named by no library":   {[]string{"p", "q"}, `{"plugins":[` + native("p", "/etc/oss-plugins/p/libp.so") + `]}`, "q is named by no library"},
		"library outside the plugins": {[]string{"p"}, `{"plugins":[` + native("p", "/etc/passwd") + `]}`, "must lie under"},
		"library of an unlisted name": {[]string{"p"}, `{"plugins":[` + native("p", "/etc/oss-plugins/q/libp.so") + `]}`, "must lie under"},
		"library escaping by ..":      {[]string{"p"}, `{"plugins":[` + native("p", "/etc/oss-plugins/p/../q/l.so") + `]}`, "must lie under"},
		"library is the directory":    {[]string{"p"}, `{"plugins":[` + native("p", "/etc/oss-plugins/p") + `]}`, "must lie under"},
		"library without trust":       {[]string{"p"}, `{"plugins":[{"id":"p","tier":"native","library":"/etc/oss-plugins/p/l.so"}]}`, "exactly one of"},
		"signed library":              {[]string{"p"}, signedLib(`,"signature":"` + strings.Repeat("e", 128) + `"`), ""},
		"signer without signature":    {[]string{"p"}, signedLib(""), "exactly one of"},
		"short signature":             {[]string{"p"}, signedLib(`,"signature":"ee"`), "exactly one of"},
		"sha256 and signer":           {[]string{"p"}, signedLib(`,"signature":"` + strings.Repeat("e", 128) + `","sha256":"` + strings.Repeat("a", 64) + `"`), "exactly one of"},
		"uppercase sha256":            {[]string{"p"}, `{"plugins":[{"id":"p","tier":"native","library":"/etc/oss-plugins/p/l.so","sha256":"` + strings.Repeat("A", 64) + `"}]}`, "exactly one of"},
		"library on a wasm entry":     {[]string{"p"}, `{"plugins":[{"id":"p","tier":"wasm","library":"/etc/oss-plugins/p/l.so","sha256":"` + strings.Repeat("a", 64) + `"}]}`, "only a native plugin"},
		"id too long":                 {nil, `{"plugins":[{"id":"` + strings.Repeat("i", 42) + `","tier":"wasm"}]}`, "at most 41"},
		"null value":                  {nil, `{"plugins":[{"id":"w","tier":"wasm","sha256":null}]}`, "null"},
		"null plugins":                {nil, `{"plugins":null}`, "must be"},
		"empty object":                {nil, `{}`, "must be"},
		"placeholder":                 {nil, `{"plugins":[{"id":"g","tier":"grpc","endpoint":"https://x/${S3_SECRET_ACCESS_KEY}"}]}`, "expanded"},
		"duplicate id":                {nil, `{"plugins":[{"id":"w","tier":"wasm"},{"id":"w","tier":"wasm"}]}`, "appears twice"},
		"missing id":                  {nil, `{"plugins":[{"tier":"wasm"}]}`, "needs a string id"},
		"other top-level key":         {nil, `{"plugins":[],"extra":1}`, "must be"},
		"too large":                   {nil, big, "more than the node's"},
		"too many":                    {nil, many, "more than the node's"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			spec := &v1alpha2.OpenSearchServerlessSpec{}
			for _, p := range c.plugins {
				spec.Plugins = append(spec.Plugins, v1alpha2.Plugin{Name: p, Image: "r/p" + pluginDigest})
			}
			if c.policy != "" {
				spec.PluginPolicy = &apiextensionsv1.JSON{Raw: []byte(c.policy)}
			}
			err := validatePluginPolicy(spec)
			if (c.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.want)) {
				t.Fatalf("error %v, want %q", err, c.want)
			}
		})
	}
}

// The policy reaches the node compactly, and each image's files are copied
// by the node image's helper into a volume the node mounts read-only.
func TestPluginsAreDeliveredByInitContainers(t *testing.T) {
	i := testInstance()
	plain := NodePod(i, v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd")
	if len(plain.Spec.InitContainers) != 0 || strings.Contains(NodeConfig(i, v1alpha2.RoleIngest), "serverless.node.plugins") {
		t.Fatal("plugin delivery without plugins")
	}
	i.Spec.Plugins = []v1alpha2.Plugin{{Name: "my_p", Image: "r/p" + pluginDigest}}
	i.Spec.PluginPolicy = &apiextensionsv1.JSON{Raw: []byte("{ \"plugins\": [" + native("p", "/etc/oss-plugins/my_p/l.so") + "] }")}
	if !strings.Contains(nodeSettings(i, v1alpha2.RoleIngest)["serverless.node.plugins"], `{"plugins":[{"id":"p"`) {
		t.Fatalf("policy %q", nodeSettings(i, v1alpha2.RoleIngest)["serverless.node.plugins"])
	}
	pod := NodePod(i, v1alpha2.RoleIngest, "zone-a", "rev1234567890abcd")
	env := map[string]string{}
	for _, e := range pod.Spec.Containers[0].Env {
		env[e.Name] = e.Value
	}
	if env["OSS_PLUGINS_DIR"] != pluginsDir || env["OSS_PLUGINS_STATE_DIR"] != pluginsState || !strings.HasPrefix(pluginsDir, dataDir+"/") {
		t.Fatalf("private copies not on the bounded data volume: %v", env)
	}
	inits := pod.Spec.InitContainers
	if len(inits) != 2 || inits[0].Image != i.Spec.Image || inits[1].Image != "r/p"+pluginDigest {
		t.Fatalf("init containers %+v", inits)
	}
	if got := strings.Join(inits[1].Command, " "); got != "/tools/oss-rust-drain "+lifecycle.Copy+" /plugin /out" {
		t.Fatalf("copy command %q", got)
	}
	if got := strings.Join(inits[0].Command, " "); got != lifecycle.Binary+" "+lifecycle.Copy+" "+lifecycle.Binary+" /tools" {
		t.Fatalf("tools command %q", got)
	}
	for _, c := range inits {
		if c.SecurityContext == nil || !*c.SecurityContext.ReadOnlyRootFilesystem || c.Resources.Limits.Memory().IsZero() {
			t.Fatalf("%s runs unconfined", c.Name)
		}
	}
	var mount *corev1.VolumeMount
	for n, m := range pod.Spec.Containers[0].VolumeMounts {
		if m.MountPath == "/etc/oss-plugins/my_p" {
			mount = &pod.Spec.Containers[0].VolumeMounts[n]
		}
	}
	if mount == nil || !mount.ReadOnly || mount.Name != inits[1].VolumeMounts[1].Name {
		t.Fatalf("node mount %+v", mount)
	}
}
