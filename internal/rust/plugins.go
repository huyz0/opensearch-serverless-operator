package rust

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
	"github.com/huyz0/opensearch-serverless-operator/internal/rust/lifecycle"
)

// The node's own policy bounds (crates/node/src/plugins/policy.rs): a
// policy past them is refused at start, so the operator refuses it first.
const (
	maxPolicyBytes   = 256 * 1024
	maxPolicyPlugins = 64
)

// renderedPolicy is spec.pluginPolicy as compact JSON, or "" without one.
func renderedPolicy(spec *v1alpha2.OpenSearchServerlessSpec) string {
	if spec.PluginPolicy == nil || len(spec.PluginPolicy.Raw) == 0 {
		return ""
	}
	var b bytes.Buffer
	if err := json.Compact(&b, spec.PluginPolicy.Raw); err != nil {
		return string(spec.PluginPolicy.Raw)
	}
	return b.String()
}

// validatePluginPolicy checks what the node would refuse at start and what
// only the spec can tell: the policy's size, shape and entry count, ids
// unique, each native library under a listed plugin's directory with a
// sha256 or a signature, and every listed plugin used. The rest of the
// schema is the node's to judge.
func validatePluginPolicy(spec *v1alpha2.OpenSearchServerlessSpec) error {
	policy := renderedPolicy(spec)
	if policy == "" {
		if len(spec.Plugins) > 0 {
			return fmt.Errorf("plugins: pluginPolicy must name each plugin's library")
		}
		return nil
	}
	if len(policy) > maxPolicyBytes {
		return fmt.Errorf("pluginPolicy: %d bytes, more than the node's %d", len(policy), maxPolicyBytes)
	}
	var doc struct {
		Plugins []map[string]json.RawMessage `json:"plugins"`
	}
	decoder := json.NewDecoder(strings.NewReader(policy))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&doc); err != nil {
		return fmt.Errorf("pluginPolicy: must be {\"plugins\": [...]}: %v", err)
	}
	if len(doc.Plugins) > maxPolicyPlugins {
		return fmt.Errorf("pluginPolicy: %d plugins, more than the node's %d", len(doc.Plugins), maxPolicyPlugins)
	}
	listed := map[string]bool{}
	for _, p := range spec.Plugins {
		listed[p.Name] = false
	}
	ids := map[string]bool{}
	for n, entry := range doc.Plugins {
		var id string
		if err := json.Unmarshal(entry["id"], &id); err != nil || id == "" {
			return fmt.Errorf("pluginPolicy.plugins[%d]: needs a string id", n)
		}
		if ids[id] {
			return fmt.Errorf("pluginPolicy: plugin id %q appears twice", id)
		}
		ids[id] = true
		raw, ok := entry["library"]
		if !ok {
			continue
		}
		var library string
		if err := json.Unmarshal(raw, &library); err != nil {
			return fmt.Errorf("pluginPolicy %s: library must be a string", id)
		}
		name, ok := pluginOf(library)
		if _, isListed := listed[name]; !ok || !isListed {
			return fmt.Errorf("pluginPolicy %s: library %q must lie under %s/<name>/ of a spec.plugins entry", id, library, v1alpha2.PluginsDir)
		}
		listed[name] = true
		if _, hash := entry["sha256"]; !hash {
			if _, signed := entry["signer"]; !signed {
				return fmt.Errorf("pluginPolicy %s: a library needs a sha256 or a signature", id)
			}
		}
	}
	for _, p := range spec.Plugins {
		if !listed[p.Name] {
			return fmt.Errorf("plugins: %s is named by no library in pluginPolicy", p.Name)
		}
	}
	return nil
}

// pluginOf is the plugin directory a clean absolute library path lies in.
func pluginOf(library string) (string, bool) {
	if !path.IsAbs(library) || path.Clean(library) != library {
		return "", false
	}
	rest, ok := strings.CutPrefix(library, v1alpha2.PluginsDir+"/")
	if !ok {
		return "", false
	}
	name, file, ok := strings.Cut(rest, "/")
	return name, ok && file != ""
}

// pluginVolumeLimit bounds one plugin's files, and the node's private copy
// of them; the copier stops at its own bound below it.
var pluginVolumeLimit = resource.MustParse("640Mi")

// pluginImageDir is where a plugin image keeps the files it delivers.
const pluginImageDir = "/plugin"

// pluginDelivery copies each plugin image's files into a volume the node
// mounts read-only at PluginsDir/<name>. A first init container, from the
// node image, puts the static helper in a shared volume; each plugin's init
// container then runs that helper inside the plugin image, so the image
// needs no tool and none of its code runs. The kubelet pulls each image by
// its digest. Volume and container names use the plugin's index, since a
// plugin name may hold '_'.
func pluginDelivery(spec *v1alpha2.OpenSearchServerlessSpec, security *corev1.SecurityContext) ([]corev1.Container, []corev1.Volume, []corev1.VolumeMount) {
	if len(spec.Plugins) == 0 {
		return nil, nil, nil
	}
	toolsLimit := resource.MustParse("64Mi")
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("32Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("128Mi")},
	}
	volumes := []corev1.Volume{{Name: "plugin-tools", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &toolsLimit}}}}
	inits := []corev1.Container{{
		Name: "plugin-tools", Image: spec.Image, Resources: resources, SecurityContext: security,
		Command:                  []string{lifecycle.Binary, lifecycle.Copy, lifecycle.Binary, "/tools"},
		VolumeMounts:             []corev1.VolumeMount{{Name: "plugin-tools", MountPath: "/tools"}},
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
	}}
	var mounts []corev1.VolumeMount
	for i, p := range spec.Plugins {
		name := "plugin-" + strconv.Itoa(i)
		limit := pluginVolumeLimit.DeepCopy()
		volumes = append(volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &limit}}})
		inits = append(inits, corev1.Container{
			Name: name, Image: p.Image, Resources: resources, SecurityContext: security,
			Command: []string{"/tools/" + path.Base(lifecycle.Binary), lifecycle.Copy, pluginImageDir, "/out"},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "plugin-tools", MountPath: "/tools", ReadOnly: true},
				{Name: name, MountPath: "/out"},
			},
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		})
		mounts = append(mounts, corev1.VolumeMount{Name: name, MountPath: v1alpha2.PluginsDir + "/" + p.Name, ReadOnly: true})
	}
	return inits, volumes, mounts
}
