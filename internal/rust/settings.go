package rust

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// ConditionClusterSettings reports whether spec.clusterSettings is persisted.
const ConditionClusterSettings = "ClusterSettingsApplied"

// settingsRetry is how soon a failed or waiting apply is tried again.
const settingsRetry = 30 * time.Second

// SettingsClient sends PUT _cluster/settings to a node.
type SettingsClient interface {
	PutClusterSettings(ctx context.Context, baseURL string, body []byte) error
}

// HTTPSettings is the SettingsClient used in a cluster.
type HTTPSettings struct{ Client *http.Client }

// PutClusterSettings sends the body and refuses any answer but 200.
func (h HTTPSettings) PutClusterSettings(ctx context.Context, baseURL string, body []byte) error {
	client := h.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/_cluster/settings", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// The node's error body names the refused key; keep a bounded part.
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("PUT _cluster/settings answered %d: %s", resp.StatusCode, bytes.TrimSpace(msg))
	}
	return nil
}

// clusterSettingsBody is the persistent update that makes the cluster match
// the spec: every spec key with its value, and null for each key the operator
// set before that the spec no longer names. It returns the keys the operator
// owns once the update is applied.
func clusterSettingsBody(spec *v1alpha2.OpenSearchServerlessSpec, owned []string) ([]byte, []string) {
	persistent := map[string]json.RawMessage{}
	keys := make([]string, 0, len(spec.ClusterSettings))
	for key, value := range spec.ClusterSettings {
		persistent[key] = json.RawMessage(value.Raw)
		keys = append(keys, key)
	}
	for _, key := range owned {
		if _, kept := spec.ClusterSettings[key]; !kept {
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

// applyClusterSettings persists spec.clusterSettings once per generation,
// through the ingest Service, after an ingest Pod is ready. It never blocks
// Pods: a failure is a condition and a retry.
func (r *Reconciler) applyClusterSettings(ctx context.Context, instance *v1alpha2.OpenSearchServerless, pods []*corev1.Pod) time.Duration {
	applied := instance.Status.ClusterSettings
	var owned []string
	if applied != nil {
		owned = applied.Keys
		if applied.Generation == instance.Generation {
			return 0
		}
	}
	if len(instance.Spec.ClusterSettings) == 0 && len(owned) == 0 {
		instance.Status.ClusterSettings = &v1alpha2.ClusterSettingsStatus{Generation: instance.Generation}
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionTrue, "NothingToApply", "spec.clusterSettings is empty")
		return 0
	}
	if instance.Spec.Ingest == nil {
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionFalse, "NoIngestPool", "cluster settings are applied through the ingest pool")
		return 0
	}
	ready := false
	for _, pod := range pods {
		if _, ok := readySince(pod); ok && pod.Labels[LabelRole] == v1alpha2.RoleIngest {
			ready = true
			break
		}
	}
	if !ready {
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionFalse, "WaitingForIngest", "waiting for a ready ingest Pod")
		return settingsRetry
	}
	body, keys := clusterSettingsBody(&instance.Spec, owned)
	url := fmt.Sprintf("http://%s.%s.svc:%d", RoleServiceName(instance, v1alpha2.RoleIngest), instance.Namespace, httpPort)
	if err := r.Settings.PutClusterSettings(ctx, url, body); err != nil {
		r.setCondition(instance, ConditionClusterSettings, metav1.ConditionFalse, "ApplyFailed", err.Error())
		return settingsRetry
	}
	instance.Status.ClusterSettings = &v1alpha2.ClusterSettingsStatus{Generation: instance.Generation, Keys: keys}
	r.setCondition(instance, ConditionClusterSettings, metav1.ConditionTrue, "Applied",
		fmt.Sprintf("%d settings persisted at generation %d", len(keys), instance.Generation))
	return 0
}
