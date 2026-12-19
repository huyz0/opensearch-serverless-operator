package rust

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// ConditionClusterSettings reports whether spec.clusterSettings is persisted.
const ConditionClusterSettings = "ClusterSettingsApplied"

// settingsRetry is how soon a failed or waiting apply is tried again.
const settingsRetry = 30 * time.Second

// settingsClient sends PUT _cluster/settings to a node. admin is nil when
// the node runs without security. Only HTTPSettings and the tests' fake
// implement it.
type settingsClient interface {
	PutClusterSettings(ctx context.Context, baseURL string, admin *adminCredentials, body []byte) error
}

// HTTPSettings is the settings client used in a cluster. It talks to the
// in-cluster Service directly: no proxy, no redirects, a 10 s bound.
type HTTPSettings struct {
	// Client replaces that default HTTP client when set.
	Client *http.Client
}

func defaultSettingsClient() *http.Client {
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{Proxy: nil, MaxIdleConns: 4, IdleConnTimeout: 90 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

var settingsHTTP = defaultSettingsClient()

// PutClusterSettings sends the body and refuses any answer but 200.
func (h HTTPSettings) PutClusterSettings(ctx context.Context, baseURL string, admin *adminCredentials, body []byte) error {
	client := h.Client
	if client == nil {
		client = settingsHTTP
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/_cluster/settings", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if admin != nil {
		req.SetBasicAuth(admin.user, admin.password)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		// The node's error body names the refused key; keep a bounded part.
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("PUT _cluster/settings answered %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}
	// Drain a bounded answer so the connection is reused.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return nil
}

// membershipSettings are the cluster settings the kubernetes membership
// provider needs. The node reads them once at start, so Pods booted before
// they were persisted run the s3-lease provider until they roll.
func membershipSettings(instance *v1alpha2.OpenSearchServerless) map[string]apiextensionsv1.JSON {
	if instance.Spec.Membership != v1alpha2.MembershipKubernetes {
		return nil
	}
	quoted := func(s string) apiextensionsv1.JSON {
		raw, _ := json.Marshal(s) // a string always marshals
		return apiextensionsv1.JSON{Raw: raw}
	}
	return map[string]apiextensionsv1.JSON{
		"serverless.membership.provider":           quoted(v1alpha2.MembershipKubernetes),
		"serverless.membership.kubernetes.service": quoted(PeerServiceName(instance)),
		// node.name is the Pod name.
		"serverless.membership.kubernetes.pod_name_is_node_id": {Raw: []byte("true")},
	}
}

// wantedSettings are the cluster settings the operator persists: the spec's
// and, with kubernetes membership, the provider's. The spec cannot name a
// serverless.membership.* key, so the two never overlap.
func wantedSettings(instance *v1alpha2.OpenSearchServerless) map[string]apiextensionsv1.JSON {
	membership := membershipSettings(instance)
	ebs := ebsClusterSettings(instance, fleetReady(instance))
	if membership == nil && ebs == nil {
		return instance.Spec.ClusterSettings
	}
	wanted := make(map[string]apiextensionsv1.JSON, len(instance.Spec.ClusterSettings)+len(membership)+len(ebs))
	for k, v := range instance.Spec.ClusterSettings {
		wanted[k] = v
	}
	for k, v := range membership {
		wanted[k] = v
	}
	for k, v := range ebs {
		wanted[k] = v
	}
	return wanted
}

// clusterSettingsBody is the persistent update that makes the cluster match
// wanted: every wanted key with its value, and null for each key the operator
// set before that wanted no longer names. It returns the keys the operator
// owns once the update is applied.
func clusterSettingsBody(wanted map[string]apiextensionsv1.JSON, owned []string) ([]byte, []string) {
	persistent := map[string]json.RawMessage{}
	keys := make([]string, 0, len(wanted))
	for key, value := range wanted {
		persistent[key] = json.RawMessage(value.Raw)
		keys = append(keys, key)
	}
	for _, key := range owned {
		if _, kept := wanted[key]; !kept {
			persistent[key] = json.RawMessage("null")
		}
	}
	sort.Strings(keys)
	body, err := json.Marshal(map[string]any{"persistent": persistent})
	if err != nil {
		panic(err)
	}
	return body, keys
}

// settingsHash identifies a set of cluster settings.
func settingsHash(wanted map[string]apiextensionsv1.JSON) string {
	h := sha256.New()
	for _, key := range sortedKeys(wanted) {
		h.Write([]byte(key))
		h.Write([]byte{0})
		h.Write(wanted[key].Raw)
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// applyClusterSettings persists spec.clusterSettings through the ingest
// Service once they differ from what was applied, after an ingest Pod is
// ready. Before the PUT it records every key it is about to set as owned, so
// a key is never on the cluster without the operator knowing to reset it. It
// never blocks Pods: a failure is a condition and a retry.
func (r *Reconciler) applyClusterSettings(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod, admin *adminCredentials) (time.Duration, error) {
	applied := instance.Status.ClusterSettings
	if applied == nil {
		applied = &v1alpha2.ClusterSettingsStatus{}
	}
	wanted := wantedSettings(instance)
	hash := settingsHash(wanted)
	upToDate := applied.Hash == hash
	for _, key := range applied.Keys {
		if _, kept := wanted[key]; !kept {
			upToDate = false
		}
	}
	if upToDate {
		return 0, nil
	}
	if len(wanted) == 0 && len(applied.Keys) == 0 {
		instance.Status.ClusterSettings = &v1alpha2.ClusterSettingsStatus{Generation: instance.Generation, Hash: hash}
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionTrue, "NothingToApply", "spec.clusterSettings is empty")
		return 0, nil
	}
	if instance.Spec.Ingest == nil {
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionFalse, "NoIngestPool", "cluster settings are applied through the ingest pool")
		return 0, nil
	}
	var readyIngest []*corev1.Pod
	for _, pod := range pods {
		if _, ok := readySince(pod); ok && pod.Labels[LabelRole] == v1alpha2.RoleIngest {
			readyIngest = append(readyIngest, pod)
		}
	}
	if len(readyIngest) == 0 {
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionFalse, "WaitingForIngest", "waiting for a ready ingest Pod")
		return settingsRetry, nil
	}
	var last time.Time
	r.memo.with(instance, func(im *instanceMemo) { last = im.settingsFailedAt })
	if !last.IsZero() && r.Now().Sub(last) < settingsRetry {
		return settingsRetry - r.Now().Sub(last), nil
	}
	url := settingsURL(instance, readyIngest, r.Now())
	if url == "" {
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionFalse, "WaitingForIngest", "waiting for a ready ingest Pod with an IP")
		return settingsRetry, nil
	}
	body, keys := clusterSettingsBody(wanted, applied.Keys)
	// Own the union first: the old keys, which this PUT may reset, and the
	// new ones, which it sets. A status write that fails here sends nothing.
	union := map[string]bool{}
	for _, k := range append(append([]string{}, applied.Keys...), keys...) {
		union[k] = true
	}
	if len(union) > maxOwnedKeys {
		// Failed attempts left more owned keys than status holds next to the
		// new ones: reset the ones the spec dropped first, setting nothing.
		var kept []string
		for _, k := range applied.Keys {
			if _, ok := wanted[k]; ok {
				kept = append(kept, k)
			}
		}
		resetBody, _ := clusterSettingsBody(nil, droppedKeys(applied.Keys, wanted))
		if err := r.Settings.PutClusterSettings(ctx, url, admin, resetBody); err != nil {
			r.settingsFailed(instance, err)
			return settingsRetry, nil
		}
		instance.Status.ClusterSettings = &v1alpha2.ClusterSettingsStatus{Generation: applied.Generation, Hash: applied.Hash, Keys: kept}
		return progressRequeue, nil
	}
	// The hash is cleared too: until this PUT is known to have landed, what
	// the cluster holds is unknown, so a spec reverted meanwhile is sent again.
	if pending := sortedKeys(union); applied.Hash != "" || strings.Join(pending, "\x00") != strings.Join(applied.Keys, "\x00") {
		previous := instance.Status.ClusterSettings
		instance.Status.ClusterSettings = &v1alpha2.ClusterSettingsStatus{Generation: applied.Generation, Keys: pending}
		if err := r.Status().Update(ctx, instance); err != nil {
			instance.Status.ClusterSettings = previous
			return 0, err
		}
	}
	if err := r.Settings.PutClusterSettings(ctx, url, admin, body); err != nil {
		r.settingsFailed(instance, err)
		return settingsRetry, nil
	}
	r.memo.with(instance, func(im *instanceMemo) { im.settingsFailedAt = time.Time{} })
	instance.Status.ClusterSettings = &v1alpha2.ClusterSettingsStatus{Generation: instance.Generation, Hash: hash, Keys: keys}
	if membershipSettings(instance) != nil {
		// The provider is persisted: the Pods roll once onto it.
		instance.Status.Membership = instance.Spec.Membership
	}
	if instance.Spec.EBS() {
		// The read-at-start settings are persisted: the Pods roll once onto
		// them; storage.ebs.enabled follows once they have.
		_, enabled := wanted["serverless.storage.ebs.enabled"]
		instance.Status.Storage = &v1alpha2.StorageStatus{Mode: v1alpha2.StorageEBS, Enabled: enabled, QuorumLogBytes: quorumLogBytes(instance)}
	}
	r.setCondition(instance, ConditionClusterSettings, metav1.ConditionTrue, "Applied",
		fmt.Sprintf("%d settings persisted at generation %d", len(keys), instance.Generation))
	return 0, nil
}

// maxOwnedKeys is status.clusterSettings.keys' cap: the spec's 256 keys
// and as many owned ones waiting for a reset.
const maxOwnedKeys = 512

// settingsFailed reports a failed PUT and holds the next attempt for
// settingsRetry, however often the instance is reconciled meanwhile.
func (r *Reconciler) settingsFailed(instance *v1alpha2.OpenSearchServerless, err error) {
	now := r.Now()
	r.memo.with(instance, func(im *instanceMemo) { im.settingsFailedAt = now })
	r.setCondition(instance, ConditionClusterSettings, metav1.ConditionFalse, "ApplyFailed", err.Error())
}

// droppedKeys are the owned keys the spec no longer names.
func droppedKeys(owned []string, spec map[string]apiextensionsv1.JSON) []string {
	var dropped []string
	for _, k := range owned {
		if _, ok := spec[k]; !ok {
			dropped = append(dropped, k)
		}
	}
	return dropped
}

// settingsURL is where the settings PUT goes: the ingest Service, or, when
// plain HTTP is off the Services, a Ready ingest Pod with an IP ("" if none). The Pod changes with
// each retry period, so one Pod that keeps failing does not stall the PUT.
func settingsURL(instance *v1alpha2.OpenSearchServerless, readyIngest []*corev1.Pod, now time.Time) string {
	if !plainHTTPPodOnly(instance) {
		return fmt.Sprintf("http://%s.%s.svc:%d", RoleServiceName(instance, v1alpha2.RoleIngest), instance.Namespace, httpPort)
	}
	var addressed []*corev1.Pod
	for _, pod := range readyIngest {
		if pod.Status.PodIP != "" {
			addressed = append(addressed, pod)
		}
	}
	if len(addressed) == 0 {
		return ""
	}
	sort.Slice(addressed, func(i, j int) bool { return addressed[i].Name < addressed[j].Name })
	pod := addressed[int(now.Unix()/int64(settingsRetry/time.Second))%len(addressed)]
	return "http://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(httpPort))
}
