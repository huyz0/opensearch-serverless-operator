// Package rust reconciles v1alpha2 instances: fleets of the Rust oss-node.
package rust

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
	"github.com/huyz0/opensearch-serverless-operator/internal/rust/lifecycle"
)

// Paths and ports inside a node Pod.
const (
	configDir    = "/etc/opensearch"
	dataDir      = "/var/lib/serverless"
	pageCacheDir = dataDir + "/pages"
	// cacheDir is where an Ephemeral or Persistent page-cache volume is
	// mounted; the tier is a directory in it, since the node locks and
	// empties the tier's directory and a mount point cannot be removed.
	cacheDir      = dataDir + "/cache"
	volumeTierDir = cacheDir + "/pages"
	pluginsDir    = dataDir + "/plugins"
	pluginsState  = dataDir + "/plugin-state"
	edgeTLSDir    = "/etc/oss-edge/tls"
	edgeCADir     = "/etc/oss-edge/ca"
	httpPort      = 9200
	transportPort = 9300
	nodeBinary    = "/usr/local/bin/oss-node"
	minMemory     = int64(768 << 20)
)

// Environment names the rendered file refers to with ${NAME}. None starts
// with OSS_, so the node's deprecated environment layer never reads them.
const (
	envAccessKey = "S3_ACCESS_KEY_ID"
	envSecretKey = "S3_SECRET_ACCESS_KEY"
	envAdminUser = lifecycle.EnvUser
	envAdminHash = "SECURITY_ADMIN_HASH"
	// envAdminPassword is read by the readiness and drain helper, which
	// calls the node's guarded lifecycle routes; the node never reads it.
	envAdminPassword = lifecycle.EnvPassword
)

var defaultPageCache = resource.MustParse("1Gi")

//go:embed node_settings.txt
var nodeSettingsTable string

// knownNodeSettings is the set of node-local keys the pinned oss-node reads
// from opensearch.yml. A serverless.node.* key outside it stops the node.
var knownNodeSettings = func() map[string]bool {
	known := map[string]bool{}
	for _, line := range strings.Split(nodeSettingsTable, "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			known[line] = true
		}
	}
	return known
}()

// StorePrefix is the key prefix of the instance's data in its bucket:
// spec.store.s3.prefix, or the instance's UID and a slash.
func StorePrefix(instance *v1alpha2.OpenSearchServerless) string {
	if prefix := instance.Spec.Store.S3.Prefix; prefix != "" {
		return prefix
	}
	return string(instance.UID) + "/"
}

// instanceName keeps every derived name valid: <name>-transport as a Service
// name, <name>-<role>-<10 hex> as a ConfigMap name and the name as a label.
var instanceName = regexp.MustCompile(`^[a-z]([-a-z0-9]{0,40}[a-z0-9])?$`)

// Validate reports spec errors the API server cannot check, most of which
// the node would stop at boot for: the instance name, the plugin policy,
// node setting keys the pinned oss-node does not read, a key that is both a
// value and a group, a placeholder the Pod cannot resolve, and cluster
// settings that are objects or membership keys. It repeats the CPU and
// memory request rule of the CRD for objects admitted before it.
func Validate(instance *v1alpha2.OpenSearchServerless) error {
	spec := &instance.Spec
	if !instanceName.MatchString(instance.Name) {
		return fmt.Errorf("metadata.name: %q must be a DNS label of at most 42 characters, starting with a letter, so the Service, ConfigMap and label names built from it stay valid", instance.Name)
	}
	if err := validatePluginPolicy(spec); err != nil {
		return err
	}
	if err := validateNetworkPolicy(spec.NetworkPolicy); err != nil {
		return err
	}
	if err := validateEBS(instance); err != nil {
		return err
	}
	// The API server allows setting the prefix once on a running instance;
	// only the prefix already in use keeps the running nodes on their data.
	if store := instance.Status.Store; store != nil && store.Prefix != "" && StorePrefix(instance) != store.Prefix {
		return fmt.Errorf("store.s3.prefix: %q differs from the prefix this instance already uses, %q; it can only be set to that one", StorePrefix(instance), store.Prefix)
	}
	if spec.Membership == v1alpha2.MembershipKubernetes && spec.Ingest == nil {
		return fmt.Errorf("membership: kubernetes is persisted through the ingest pool, so it needs one")
	}
	for _, key := range sortedKeys(spec.ClusterSettings) {
		if strings.HasPrefix(key, "serverless.membership.") {
			return fmt.Errorf("clusterSettings: %s follows spec.membership and cannot be set", key)
		}
		// The node flattens an object into dotted keys the operator would not
		// own, so a dropped one could never be reset.
		if raw := bytes.TrimSpace(spec.ClusterSettings[key].Raw); len(raw) > 0 && raw[0] == '{' {
			return fmt.Errorf("clusterSettings: %s is an object; write each setting as its own dotted key", key)
		}
	}
	for _, role := range spec.Roles() {
		pool := spec.Pool(role)
		cpu := pool.Resources.Requests[corev1.ResourceCPU]
		if cpu.Sign() <= 0 {
			return fmt.Errorf("%s.resources: a CPU request is required", role)
		}
		memory := pool.Resources.Requests[corev1.ResourceMemory]
		if bytes, ok := memory.AsInt64(); !ok || bytes < minMemory {
			return fmt.Errorf("%s.resources: a memory request of at least %dMi is required", role, minMemory>>20)
		}
		settings := nodeSettings(instance, role)
		for _, key := range podArgSettings {
			settings[key] = ""
		}
		keys := sortedKeys(settings)
		env := podEnvNames(spec)
		for _, key := range keys {
			if strings.HasPrefix(key, "serverless.node.") && !knownNodeSettings[key] && !(spec.EBS() && ebsNodeSettings[key]) {
				return fmt.Errorf("%s: %s is not a node setting of this oss-node; put cluster settings in clusterSettings", role, key)
			}
			// A group's members sort together, from key+"." on; keys such as
			// key+"-x" can sort between the key and them.
			if j := sort.SearchStrings(keys, key+"."); j < len(keys) && strings.HasPrefix(keys[j], key+".") {
				return fmt.Errorf("%s: %s is both a value and a group of settings (%s)", role, key, keys[j])
			}
			if err := checkPlaceholders(settings[key], env); err != nil {
				return fmt.Errorf("%s: setting %s: %w", role, key, err)
			}
		}
	}
	return nil
}

// checkPlaceholders resolves ${VAR} and ${VAR:default} the way the node does,
// against the names the Pod's environment defines.
func checkPlaceholders(value string, env map[string]bool) error {
	return placeholders(value, env, 0)
}

func placeholders(value string, env map[string]bool, depth int) error {
	if depth > 16 {
		return fmt.Errorf("placeholders nest deeper than 16 levels")
	}
	rest := value
	for {
		at := strings.Index(rest, "${")
		if at < 0 {
			return nil
		}
		inner := rest[at+2:]
		end := closingBrace(inner)
		if end < 0 {
			return fmt.Errorf("a placeholder opened by ${ is not closed")
		}
		name, def, hasDefault := strings.Cut(inner[:end], ":")
		if !env[name] {
			if !hasDefault {
				return fmt.Errorf("the Pod defines no %s for ${%s}", name, name)
			}
			if err := placeholders(def, env, depth+1); err != nil {
				return err
			}
		}
		rest = inner[end+1:]
	}
}

// closingBrace is the offset of the } that closes a placeholder whose body
// starts inner, skipping nested placeholders in its default, or -1.
func closingBrace(inner string) int {
	depth := 0
	for i := 0; i < len(inner); i++ {
		switch {
		case inner[i] == '$' && i+1 < len(inner) && inner[i+1] == '{':
			depth++
			i++
		case inner[i] == '}' && depth == 0:
			return i
		case inner[i] == '}':
			depth--
		}
	}
	return -1
}

// pageCacheBytes is the size of a pool's disk page-cache tier.
func pageCacheBytes(pool *v1alpha2.Pool) int64 {
	size := defaultPageCache
	if pool.PageCache != nil && pool.PageCache.Size != nil {
		size = *pool.PageCache.Size
	}
	bytes, _ := size.AsInt64()
	return bytes
}

// tierDir is where a pool's nodes keep their page-cache tier.
func tierDir(pool *v1alpha2.Pool) string {
	if pool.VolumeType() == v1alpha2.PageCacheEmptyDir {
		return pageCacheDir
	}
	return volumeTierDir
}

// memoryBytes is the node's memory budget: 75% of the Pod's memory request.
func memoryBytes(pool *v1alpha2.Pool) int64 {
	memory := pool.Resources.Requests[corev1.ResourceMemory]
	bytes, _ := memory.AsInt64()
	return bytes - bytes/4
}

// secretSettingEnv names the environment variable that carries a secret setting.
func secretSettingEnv(index int) string { return "SECRET_SETTING_" + strconv.Itoa(index) }

// nodeSettings is a pool's opensearch.yml as a map. Values the operator owns
// are set last, so they win if the same key appears twice. Pod-specific values
// (node.name, the advertise address and the zone) are passed with -E instead,
// and included here only so Validate sees every key the node will.
func nodeSettings(instance *v1alpha2.OpenSearchServerless, role string) map[string]string {
	spec := &instance.Spec
	pool := spec.Pool(role)
	settings := map[string]string{}
	for k, v := range spec.NodeSettings {
		settings[k] = v
	}
	for k, v := range pool.NodeSettings {
		settings[k] = v
	}
	for i, key := range sortedKeys(spec.SecretSettings) {
		settings[key] = "${" + secretSettingEnv(i) + "}"
	}
	s3 := spec.Store.S3
	owned := map[string]string{
		"cluster.name":                     instance.Name,
		"serverless.node.roles":            role,
		"serverless.node.base":             StorePrefix(instance),
		"serverless.node.http_addr":        "0.0.0.0:" + strconv.Itoa(httpPort),
		"serverless.node.transport_addr":   "0.0.0.0:" + strconv.Itoa(transportPort),
		"serverless.node.store":            "s3",
		"serverless.node.s3_endpoint":      s3.Endpoint,
		"serverless.node.s3_bucket":        s3.Bucket,
		"serverless.node.s3_region":        s3.Region,
		"serverless.node.s3_access_key":    "${" + envAccessKey + "}",
		"serverless.node.s3_secret_key":    "${" + envSecretKey + "}",
		"serverless.node.memory_bytes":     strconv.FormatInt(memoryBytes(pool), 10),
		"serverless.node.page_cache_dir":   tierDir(pool),
		"serverless.node.page_cache_bytes": strconv.FormatInt(pageCacheBytes(pool), 10),
	}
	if spec.EBS() {
		// The node refuses a page cache beside local copies: the local-copy
		// disk takes its place.
		delete(owned, "serverless.node.page_cache_dir")
		delete(owned, "serverless.node.page_cache_bytes")
		for k, v := range ebsNodeSettingsFor(spec) {
			owned[k] = v
		}
	} else if pool.VolumeType() == v1alpha2.PageCachePersistent {
		// The slot's disk outlives the Pod: the node saves its tier when it
		// stops cleanly and loads it when the slot's next Pod starts.
		owned["serverless.node.page_cache_keep"] = "true"
	}
	if edge := spec.Edge; edge != nil {
		if edge.TLS != nil {
			owned["serverless.node.edge_tls_addr"] = "0.0.0.0:" + strconv.Itoa(int(edge.TLS.Port))
			owned["serverless.node.edge_tls_cert"] = edgeTLSDir + "/tls.crt"
			owned["serverless.node.edge_tls_key"] = edgeTLSDir + "/tls.key"
			if edge.TLS.ClientCASecretRef != nil {
				owned["serverless.node.edge_tls_client_ca"] = edgeCADir + "/ca.crt"
			}
		}
		if edge.H2C != nil {
			owned["serverless.node.edge_h2c_addr"] = "0.0.0.0:" + strconv.Itoa(int(edge.H2C.Port))
		}
		if edge.GRPC != nil {
			owned["serverless.node.edge_grpc_addr"] = "0.0.0.0:" + strconv.Itoa(int(edge.GRPC.Port))
		}
		if edge.H3 != nil {
			owned["serverless.node.edge_h3_addr"] = "0.0.0.0:" + strconv.Itoa(int(edge.H3.Port))
		}
	}
	if spec.Security != nil {
		owned["serverless.node.security"] = "true"
		owned["serverless.node.security_admin_user"] = "${" + envAdminUser + "}"
		owned["serverless.node.security_admin_hash"] = "${" + envAdminHash + "}"
	}
	if policy := renderedPolicy(spec); policy != "" {
		// Its directories reach the node as environment (podEnv).
		owned["serverless.node.plugins"] = policy
	}
	for k, v := range owned {
		settings[k] = v
	}
	return settings
}

// podArgSettings are the settings each Pod passes with -E.
var podArgSettings = []string{"node.name", "serverless.node.advertise_addr", "node.attr.zone"}

// NodeConfig renders a pool's opensearch.yml.
func NodeConfig(instance *v1alpha2.OpenSearchServerless, role string) string {
	settings := nodeSettings(instance, role)
	var b strings.Builder
	b.WriteString("# Rendered by the OpenSearch Serverless operator. Do not edit.\n")
	for _, key := range sortedKeys(settings) {
		fmt.Fprintf(&b, "%s: %s\n", key, strconv.Quote(settings[key]))
	}
	return b.String()
}

// podTemplateVersion is raised when NodePod changes for every instance.
const podTemplateVersion = "v2"

// Revisions maps each role to its pool's revision.
type Revisions map[string]string

// PoolRevisions hashes, per pool, everything that is fixed when a Pod
// starts: the inputs every pool shares (the image, the pinned Secret UIDs,
// membership, secret settings, files, TLS, security and plugins) and the
// pool's own rendered file and Pod template inputs. A change to one pool
// alone rolls only that pool; a shared change rolls both. Cluster settings
// and replica counts are not part of it. The leading template version
// changes when NodePod changes what every Pod gets, such as a new probe, so
// running Pods roll onto it.
func PoolRevisions(instance *v1alpha2.OpenSearchServerless, pinnedUIDs string) Revisions {
	shared := sharedRevisionInputs(instance, pinnedUIDs)
	revisions := Revisions{}
	for _, role := range instance.Spec.Roles() {
		pool := instance.Spec.Pool(role)
		parts := []string{shared, "pool", role, NodeConfig(instance, role), jsonOf(pool.Resources), jsonOf(pool.NodeSelector), jsonOf(pool.Tolerations)}
		if pool.VolumeType() != v1alpha2.PageCacheEmptyDir {
			// Only when not EmptyDir, so an instance without one, or one
			// naming the default, keeps its revision.
			parts = append(parts, "volume", jsonOf(pool.PageCache.Volume))
		}
		revisions[role] = hashOf(parts...)
	}
	return revisions
}

// Combined is one hash of every pool's revision, for status.revision: it
// changes whenever any pool's does.
func (r Revisions) Combined() string {
	var parts []string
	for _, role := range sortedKeys(r) {
		parts = append(parts, role, r[role])
	}
	return hashOf(parts...)
}

// sharedRevisionInputs are the revision inputs every pool has in common.
func sharedRevisionInputs(instance *v1alpha2.OpenSearchServerless, pinnedUIDs string) string {
	spec := &instance.Spec
	parts := []string{podTemplateVersion, spec.Image, pinnedUIDs, spec.Membership}
	if spec.Membership == v1alpha2.MembershipKubernetes && instance.Status.Membership == spec.Membership {
		parts = append(parts, "membership-persisted")
	}
	if ebsSettingsPersisted(instance) {
		// Mode EBS's read-at-start settings are on the cluster: the Pods
		// roll once onto them.
		parts = append(parts, "ebs-persisted")
	}
	for i, key := range sortedKeys(spec.SecretSettings) {
		ref := spec.SecretSettings[key]
		parts = append(parts, "secret", strconv.Itoa(i), key, ref.SecretRef.Name, ref.Key)
	}
	for _, f := range spec.Files {
		parts = append(parts, "file", f.Name, refName(f.SecretRef), refName(f.ConfigMapRef))
	}
	if spec.Edge != nil && spec.Edge.TLS != nil {
		parts = append(parts, "tls", spec.Edge.TLS.SecretRef.Name, refName(spec.Edge.TLS.ClientCASecretRef))
	}
	if spec.Security != nil {
		parts = append(parts, "security", spec.Security.AdminSecretRef.Name)
	}
	for _, p := range spec.Plugins {
		parts = append(parts, "plugin", p.Name, p.Image)
	}
	return hashOf(parts...)
}

// hashOf is the first 16 hex digits of the SHA-256 of the parts, each
// followed by a zero byte so that no two lists of parts collide.
func hashOf(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// jsonOf is a value's JSON encoding, stable for equal values: maps encode
// with sorted keys and pointers by what they point at.
func jsonOf(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func refName(ref *v1alpha2.LocalReference) string {
	if ref == nil {
		return ""
	}
	return ref.Name
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
