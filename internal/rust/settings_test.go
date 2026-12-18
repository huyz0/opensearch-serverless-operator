package rust

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

func TestClusterSettingsBodySetsSpecKeysAndResetsDroppedOnes(t *testing.T) {
	wanted := map[string]apiextensionsv1.JSON{
		"search.max_buckets": {Raw: []byte(`20000`)}, "a.list": {Raw: []byte(`["x","y"]`)},
	}
	body, keys := clusterSettingsBody(wanted, []string{"search.max_buckets", "old.key"})
	want := `{"persistent":{"a.list":["x","y"],"old.key":null,"search.max_buckets":20000}}`
	if string(body) != want {
		t.Fatalf("body %s, want %s", body, want)
	}
	if strings.Join(keys, ",") != "a.list,search.max_buckets" {
		t.Fatalf("owned keys %v", keys)
	}
}

func TestHTTPSettingsSendsAPutAndReportsRefusals(t *testing.T) {
	var got string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = r.Method + " " + r.URL.Path + " " + r.Header.Get("Content-Type") + " " + string(b)
		if strings.Contains(string(b), "bad") {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"unknown setting [bad]"}`))
		}
	}))
	defer server.Close()
	if err := (HTTPSettings{}).PutClusterSettings(context.Background(), server.URL, nil, []byte(`{"persistent":{}}`)); err != nil {
		t.Fatal(err)
	}
	if got != `PUT /_cluster/settings application/json {"persistent":{}}` {
		t.Fatalf("sent %q", got)
	}
	err := (HTTPSettings{}).PutClusterSettings(context.Background(), server.URL, nil, []byte(`{"persistent":{"bad":1}}`))
	if err == nil || !strings.Contains(err.Error(), "400") || !strings.Contains(err.Error(), "unknown setting [bad]") {
		t.Fatalf("refusal: %v", err)
	}
}

func TestHTTPSettingsNeitherFollowsRedirectsNorUsesAProxy(t *testing.T) {
	followed := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/elsewhere" {
			followed = true
			return
		}
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	err := (HTTPSettings{}).PutClusterSettings(context.Background(), server.URL, nil, []byte(`{}`))
	if err == nil || !strings.Contains(err.Error(), "307") || followed {
		t.Fatalf("redirect followed=%v err=%v", followed, err)
	}
	if settingsHTTP.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("the settings client reads the proxy environment")
	}
}

func TestHTTPSettingsSendsTheAdminCredentials(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, ok := r.BasicAuth(); !ok || user != "admin" || password != "pw" {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer server.Close()
	if err := (HTTPSettings{}).PutClusterSettings(context.Background(), server.URL, &adminCredentials{user: "admin", password: "pw"}, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := (HTTPSettings{}).PutClusterSettings(context.Background(), server.URL, nil, []byte(`{}`)); err == nil {
		t.Fatal("no credentials accepted by a guarded node")
	}
}

// Kubernetes membership adds the provider's settings to what is persisted;
// s3-lease adds nothing, so its hash is what the spec alone gives.
func TestWantedSettingsAddTheKubernetesProvider(t *testing.T) {
	i := &v1alpha2.OpenSearchServerless{}
	i.Name = "demo"
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"a.b": {Raw: []byte(`1`)}}
	i.Spec.Membership = v1alpha2.MembershipS3Lease
	// The hash an s3-lease instance had before kubernetes membership existed.
	if got := wantedSettings(i); len(got) != 1 || settingsHash(got) != "5f29b12d3ad4314c" {
		t.Fatalf("s3-lease wants %v", got)
	}
	i.Spec.Membership = v1alpha2.MembershipKubernetes
	body, keys := clusterSettingsBody(wantedSettings(i), nil)
	want := `{"persistent":{"a.b":1,"serverless.membership.kubernetes.pod_name_is_node_id":true,"serverless.membership.kubernetes.service":"demo-transport","serverless.membership.provider":"kubernetes"}}`
	if string(body) != want || len(keys) != 4 {
		t.Fatalf("body %s keys %v", body, keys)
	}
	if len(i.Spec.ClusterSettings) != 1 {
		t.Fatal("the spec's map was changed")
	}
}
