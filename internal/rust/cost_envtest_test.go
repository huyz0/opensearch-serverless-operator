//go:build envtest

package rust

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// apiMeter counts the operator's requests to the API server by verb and
// resource, and the bytes it reads back.
type apiMeter struct {
	mu     sync.Mutex
	counts map[string]int
	bytes  atomic.Int64
}

func (m *apiMeter) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripper(func(req *http.Request) (*http.Response, error) {
		resp, err := rt.RoundTrip(req)
		if err != nil {
			return resp, err
		}
		key := requestKind(req)
		m.mu.Lock()
		m.counts[key]++
		m.mu.Unlock()
		if !strings.HasPrefix(key, "WATCH") {
			resp.Body = &countingBody{ReadCloser: resp.Body, n: &m.bytes}
		}
		return resp, nil
	})
}

func (m *apiMeter) reset() {
	m.mu.Lock()
	m.counts = map[string]int{}
	m.mu.Unlock()
	m.bytes.Store(0)
}

func (m *apiMeter) snapshot() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int{}
	for k, v := range m.counts {
		out[k] = v
	}
	return out
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type countingBody struct {
	io.ReadCloser
	n *atomic.Int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n.Add(int64(n))
	return n, err
}

// requestKind is "VERB resource", with GET split into LIST, GET and WATCH.
func requestKind(req *http.Request) string {
	parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	// /api/v1/namespaces/ns/<resource>[/name[/sub]] or /apis/g/v/namespaces/ns/...
	resource, named := "", false
	for i := 0; i < len(parts); i++ {
		if parts[i] == "namespaces" && i+2 < len(parts) {
			resource = parts[i+2]
			named = i+3 < len(parts)
			if i+4 < len(parts) {
				resource += "/" + parts[i+4]
			}
			break
		}
	}
	if resource == "" {
		resource = parts[len(parts)-1]
	}
	verb := req.Method
	if verb == http.MethodGet {
		switch {
		case req.URL.Query().Get("watch") == "true":
			verb = "WATCH"
		case !named:
			verb = "LIST"
		}
	}
	return verb + " " + resource
}

// startManager runs the operator as main does, against envtest, with every
// request metered.
func startManager(t *testing.T, workers int) (*apiMeter, client.Client, *fakeSettings) {
	t.Helper()
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "generated-v1alpha2")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start API server: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha2.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	test, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	meter := &apiMeter{counts: map[string]int{}}
	operatorConfig := rest.CopyConfig(cfg)
	operatorConfig.WrapTransport = meter.wrap
	mgr, err := ctrl.NewManager(operatorConfig, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  CacheOptions("default"),
		Controller:             config.Controller{SkipNameValidation: ptr(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	settings := &fakeSettings{}
	if err := (&Reconciler{Client: mgr.GetClient(), Settings: settings, Workers: workers}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = mgr.Start(ctx) }()
	immutable := true
	if err := test.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: "default"}, Immutable: &immutable,
		Data: map[string][]byte{"access-key-id": []byte("a"), "secret-access-key": []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	return meter, test, settings
}

func ptr[T any](v T) *T { return &v }

// reconcilePasses is how many passes the controller has run, from its
// controller-runtime metric.
func reconcilePasses(t *testing.T) float64 {
	t.Helper()
	families, err := crmetrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	total := 0.0
	for _, f := range families {
		if f.GetName() != "controller_runtime_reconcile_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

// readyEveryPod marks each Pod without conditions Ready a minute ago, as a
// kubelet would, and returns how many it marked.
func readyEveryPod(t *testing.T, c client.Client) int {
	t.Helper()
	var list corev1.PodList
	if err := c.List(context.Background(), &list, client.InNamespace("default")); err != nil {
		t.Fatal(err)
	}
	marked := 0
	for i := range list.Items {
		p := &list.Items[i]
		if len(p.Status.Conditions) > 0 || p.DeletionTimestamp != nil {
			continue
		}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute))}}
		if err := c.Status().Update(context.Background(), p); err != nil {
			t.Fatal(err)
		}
		marked++
	}
	return marked
}

func allReady(t *testing.T, c client.Client, n int) bool {
	t.Helper()
	var list v1alpha2.OpenSearchServerlessList
	if err := c.List(context.Background(), &list, client.InNamespace("default")); err != nil {
		t.Fatal(err)
	}
	ready := 0
	for _, i := range list.Items {
		if c := meta.FindStatusCondition(i.Status.Conditions, ConditionReady); c != nil && c.Status == metav1.ConditionTrue {
			ready++
		}
	}
	return ready == n
}

// quiet waits until the operator has sent nothing for a second.
func quiet(meter *apiMeter) {
	last, still := -1, 0
	for still < 4 {
		time.Sleep(250 * time.Millisecond)
		total := 0
		for _, v := range meter.snapshot() {
			total += v
		}
		if total == last {
			still++
		} else {
			last, still = total, 0
		}
	}
}

func report(t *testing.T, what string, meter *apiMeter) map[string]int {
	counts := meter.snapshot()
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "  %-40s %d\n", k, counts[k])
	}
	t.Logf("%s: %d bytes read\n%s", what, meter.bytes.Load(), b.String())
	return counts
}

// TestOperatorAPICost boots instances under a real manager and meters what
// the operator asks of the API server while kubelets update Pod status, the
// traffic every running fleet produces.
func TestOperatorAPICost(t *testing.T) {
	const instances = 10
	meter, c, _ := startManager(t, 4)
	ctx := context.Background()
	for n := 0; n < instances; n++ {
		i := smallInstance()
		i.Name, i.Namespace = fmt.Sprintf("demo-%d", n), "default"
		if err := c.Create(ctx, i); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(2 * time.Minute)
	for !allReady(t, c, instances) {
		if time.Now().After(deadline) {
			t.Fatal("instances never became Ready")
		}
		readyEveryPod(t, c)
		time.Sleep(200 * time.Millisecond)
	}
	quiet(meter)
	boot := report(t, "boot", meter)
	// Booting records one event per Pod created and one Ready per instance,
	// plus at most the settings condition's; nothing per pass.
	if events := boot["POST events"] + boot["PATCH events"]; events > instances*5 {
		t.Errorf("boot recorded %d events for %d instances; want at most %d", events, instances, instances*5)
	}

	// Kubelet status churn: each Pod's status changes three times.
	meter.reset()
	passesBefore := reconcilePasses(t)
	var list corev1.PodList
	if err := c.List(ctx, &list, client.InNamespace("default")); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 3; round++ {
		for i := range list.Items {
			p := &list.Items[i]
			if err := c.Get(ctx, client.ObjectKeyFromObject(p), p); err != nil {
				t.Fatal(err)
			}
			p.Status.Conditions = append(p.Status.Conditions[:1], corev1.PodCondition{Type: corev1.ContainersReady, Status: corev1.ConditionTrue,
				LastProbeTime: metav1.NewTime(time.Now().Add(time.Duration(round) * time.Second))})
			if err := c.Status().Update(ctx, p); err != nil {
				t.Fatal(err)
			}
		}
	}
	quiet(meter)
	counts := report(t, fmt.Sprintf("status churn (%d Pod updates)", 3*len(list.Items)), meter)
	passes := int(reconcilePasses(t) - passesBefore)
	t.Logf("%d passes; pods LIST per Pod update: %.2f", passes, float64(counts["LIST pods"])/float64(3*len(list.Items)))
	// The churn must have woken the operator, or no request proves nothing.
	if passes < instances {
		t.Fatalf("only %d passes for %d Pod updates", passes, 3*len(list.Items))
	}
	// Every pass plans from the cache once it shows the operator's own
	// changes, and the pinned Secrets are re-read at most every recheckEvery.
	if counts["LIST pods"] != 0 {
		t.Errorf("status churn listed Pods %d times; want 0", counts["LIST pods"])
	}
	if events := counts["POST events"] + counts["PATCH events"]; events != 0 {
		t.Errorf("status churn recorded %d events; want 0", events)
	}
	if counts["GET secrets"] > instances {
		t.Errorf("status churn read Secrets %d times; want at most one per instance", counts["GET secrets"])
	}
}
