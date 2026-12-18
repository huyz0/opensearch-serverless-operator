//go:build e2e

// Package e2e injects failures into a running instance on a kind cluster and
// checks that the operator and the nodes recover: Pods and processes killed,
// a node and a zone lost, owned objects deleted, the store and the transport
// partitioned. A writer runs throughout; every write the node acknowledged
// must be readable at the end.
//
// The cluster comes from .github/workflows/smoke.yaml: kind with workers
// labelled zone-a, zone-a and zone-b, the operator and CRD installed, Chaos
// Mesh installed, and RustFS in a container on the kind network.
package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

const (
	namespace = "oss-system"
	instance  = "chaos"
	// The NodePorts kind maps to the runner, see smoke.yaml.
	ingestPort = 30920
	searchPort = 30921
	index      = "chaos"
)

// env reads a required environment variable.
func env(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		t.Fatalf("%s is not set", name)
	}
	return v
}

type suite struct {
	t        *testing.T
	c        client.Client
	auth     [2]string
	results  []string
	writer   *writer
	cluster  string
	rustfs   string
	rustfsIP string
}

func newSuite(t *testing.T) *suite {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha2.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	config, err := ctrl.GetConfig()
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return &suite{t: t, c: c, cluster: env(t, "KIND_CLUSTER"), rustfs: env(t, "RUSTFS_CONTAINER"), rustfsIP: env(t, "RUSTFS_IP")}
}

// install creates the Secrets, the instance and NodePort Services in front
// of its ingest and search Pods, and waits for Ready.
func (s *suite) install() {
	t := s.t
	t.Helper()
	ctx := context.Background()
	password := randomPassword(t)
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	s.auth = [2]string{"admin", password}
	// A rerun replaces the earlier run's instance and Services.
	old := &v1alpha2.OpenSearchServerless{ObjectMeta: metav1.ObjectMeta{Name: instance, Namespace: namespace}}
	_ = s.c.Delete(ctx, old)
	s.eventually("earlier instance gone", 3*time.Minute, func() bool {
		return apierrors.IsNotFound(s.c.Get(ctx, client.ObjectKeyFromObject(old), old))
	})
	for _, role := range []string{v1alpha2.RoleIngest, v1alpha2.RoleSearch} {
		_ = s.c.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "chaos-" + role + "-nodeport", Namespace: namespace}})
	}
	run := fmt.Sprint(time.Now().Unix())
	immutable := true
	secrets := []*corev1.Secret{
		{ObjectMeta: metav1.ObjectMeta{Name: "chaos-s3-" + run, Namespace: namespace}, Immutable: &immutable,
			StringData: map[string]string{"access-key-id": env(t, "S3_ACCESS_KEY"), "secret-access-key": env(t, "S3_SECRET_KEY")}},
		{ObjectMeta: metav1.ObjectMeta{Name: "chaos-admin-" + run, Namespace: namespace}, Immutable: &immutable,
			StringData: map[string]string{"username": "admin", "password": password, "password-hash": string(hash)}},
	}
	for _, secret := range secrets {
		if err := s.c.Create(ctx, secret); err != nil {
			t.Fatal(err)
		}
	}
	zone := func(name string) v1alpha2.Zone { return v1alpha2.Zone{Name: name, Replicas: 1, MinServing: 1} }
	resources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("768Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
	}
	minReady := int32(10)
	i := &v1alpha2.OpenSearchServerless{
		ObjectMeta: metav1.ObjectMeta{Name: instance, Namespace: namespace},
		Spec: v1alpha2.OpenSearchServerlessSpec{
			Image: env(t, "NODE_IMAGE"),
			Store: v1alpha2.Store{S3: v1alpha2.S3Store{Bucket: env(t, "CHAOS_BUCKET"), Region: "us-east-1", Endpoint: env(t, "S3_ENDPOINT"),
				CredentialsSecretRef: v1alpha2.LocalReference{Name: secrets[0].Name}}},
			Security:     &v1alpha2.Security{AdminSecretRef: v1alpha2.LocalReference{Name: secrets[1].Name}},
			NodeSettings: map[string]string{},
			Ingest:       &v1alpha2.Pool{Zones: []v1alpha2.Zone{zone("zone-a"), zone("zone-b")}, Resources: resources, MinReadySeconds: &minReady},
			Search:       &v1alpha2.Pool{Zones: []v1alpha2.Zone{zone("zone-a"), zone("zone-b")}, Resources: resources, MinReadySeconds: &minReady},
		},
	}
	if err := s.c.Create(ctx, i); err != nil {
		t.Fatal(err)
	}
	for role, port := range map[string]int32{v1alpha2.RoleIngest: ingestPort, v1alpha2.RoleSearch: searchPort} {
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "chaos-" + role + "-nodeport", Namespace: namespace},
			Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeNodePort,
				Selector: map[string]string{"serverless.opensearch.org/instance": instance, "serverless.opensearch.org/role": role},
				Ports:    []corev1.ServicePort{{Port: 9200, TargetPort: intstr.FromInt32(9200), NodePort: port}}}}
		if err := s.c.Create(ctx, svc); err != nil {
			t.Fatal(err)
		}
	}
	s.waitReady("install", 15*time.Minute)
}

func randomPassword(t *testing.T) string {
	b := make([]byte, 18)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return strings.NewReplacer("+", "a", "/", "b", "=", "").Replace(base64.StdEncoding.EncodeToString(b))
}

func (s *suite) instance() *v1alpha2.OpenSearchServerless {
	s.t.Helper()
	var i v1alpha2.OpenSearchServerless
	if err := s.c.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: instance}, &i); err != nil {
		s.t.Fatal(err)
	}
	return &i
}

func (s *suite) condition(kind string) *metav1.Condition {
	return meta.FindStatusCondition(s.instance().Status.Conditions, kind)
}

// eventually polls check every two seconds until it passes or within runs
// out, and returns how long it took.
func (s *suite) eventually(what string, within time.Duration, check func() bool) time.Duration {
	s.t.Helper()
	start := time.Now()
	for time.Since(start) < within {
		if check() {
			return time.Since(start)
		}
		time.Sleep(2 * time.Second)
	}
	s.dump()
	s.t.Fatalf("%s: not within %s", what, within)
	return 0
}

// waitReady waits until the instance is Ready at a settled revision and
// both client ports answer a search.
func (s *suite) waitReady(what string, within time.Duration) time.Duration {
	s.t.Helper()
	return s.eventually(what+": Ready", within, func() bool {
		c := s.condition("Ready")
		return c != nil && c.Status == metav1.ConditionTrue && s.answers(ingestPort) && s.answers(searchPort)
	})
}

func (s *suite) answers(port int) bool {
	code, _ := s.request(port, http.MethodGet, "/"+index+"/_search?size=0", nil)
	return code == http.StatusOK || code == http.StatusNotFound
}

var httpClient = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}

func (s *suite) request(port int, method, path string, body []byte) (int, []byte) {
	request, err := http.NewRequest(method, fmt.Sprintf("http://127.0.0.1:%d%s", port, path), bytes.NewReader(body))
	if err != nil {
		return 0, nil
	}
	request.SetBasicAuth(s.auth[0], s.auth[1])
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := httpClient.Do(request)
	if err != nil {
		return 0, nil
	}
	defer response.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	return response.StatusCode, out
}

// record adds one row to the results table.
func (s *suite) record(scenario, measure string, took time.Duration) {
	row := fmt.Sprintf("| %s | %s | %.0f s |", scenario, measure, took.Seconds())
	s.results = append(s.results, row)
	s.t.Log(row)
}

// summary writes the results table to the job summary when there is one.
func (s *suite) summary() {
	table := "| Scenario | Measured | Time |\n|---|---|---|\n" + strings.Join(s.results, "\n") + "\n"
	if s.writer != nil {
		table += fmt.Sprintf("\nWrites: %d acknowledged, %d failed or timed out, %d acknowledged writes missing at the end.\n",
			s.writer.acked(), s.writer.failed(), s.writer.missing)
	}
	fmt.Println(table)
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		if f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			_, _ = f.WriteString("### Failure scenarios\n\n" + table)
			_ = f.Close()
		}
	}
}

// dump prints the instance, its Pods and recent events for a failure.
func (s *suite) dump() {
	for _, args := range [][]string{
		{"get", "nodes", "-o", "wide", "--show-labels"},
		{"-n", namespace, "get", "oss,pods,svc", "-o", "wide"},
		{"-n", namespace, "get", "oss", instance, "-o", "yaml"},
		{"-n", namespace, "get", "events", "--sort-by=.lastTimestamp"},
		{"-n", namespace, "logs", "deploy/oss-operator", "--tail=100"},
	} {
		out, _ := exec.Command("kubectl", args...).CombinedOutput()
		s.t.Logf("kubectl %s\n%s", strings.Join(args, " "), out)
	}
}

// pods are the instance's live Pods of a role, in a zone when zone is set.
func (s *suite) pods(role, zone string) []corev1.Pod {
	s.t.Helper()
	var list corev1.PodList
	labels := client.MatchingLabels{"serverless.opensearch.org/instance": instance, "serverless.opensearch.org/role": role}
	if zone != "" {
		labels["serverless.opensearch.org/zone"] = zone
	}
	if err := s.c.List(context.Background(), &list, client.InNamespace(namespace), labels); err != nil {
		s.t.Fatal(err)
	}
	var live []corev1.Pod
	for _, p := range list.Items {
		if p.DeletionTimestamp == nil {
			live = append(live, p)
		}
	}
	return live
}

// restarts is the node container's restart count of a Pod, -1 when unknown.
func restarts(p corev1.Pod) int32 {
	for _, c := range p.Status.ContainerStatuses {
		if c.Name == "oss-node" {
			return c.RestartCount
		}
	}
	return -1
}

// restartCounts maps every live instance Pod to its node restart count.
func (s *suite) restartCounts() map[string]int32 {
	counts := map[string]int32{}
	for _, role := range []string{v1alpha2.RoleIngest, v1alpha2.RoleSearch} {
		for _, p := range s.pods(role, "") {
			counts[p.Name] = restarts(p)
		}
	}
	return counts
}

// noRestarts fails when a Pod in before restarted its node since.
func (s *suite) noRestarts(scenario string, before map[string]int32) {
	s.t.Helper()
	for name, after := range s.restartCounts() {
		if n, ok := before[name]; ok && after > n {
			s.t.Errorf("%s: Pod %s restarted its node (%d to %d)", scenario, name, n, after)
		}
	}
}

func (s *suite) onePod(role, zone string) corev1.Pod {
	s.t.Helper()
	pods := s.pods(role, zone)
	if len(pods) == 0 {
		s.t.Fatalf("no %s Pod in %s", role, zone)
	}
	return pods[0]
}

// docker runs a docker command on the runner.
func (s *suite) docker(args ...string) string {
	s.t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		s.t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// chaos applies a Chaos Mesh experiment and removes it when the scenario ends.
func (s *suite) chaos(kind, name string, spec map[string]any) {
	s.t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "chaos-mesh.org/v1alpha1", "kind": kind,
		"metadata": map[string]any{"name": name, "namespace": namespace},
		"spec":     spec,
	}}
	if err := s.c.Create(context.Background(), u); err != nil {
		s.t.Fatalf("create %s %s: %v", kind, name, err)
	}
	s.t.Cleanup(func() { _ = s.c.Delete(context.Background(), u) })
}

// selector picks the instance's Pods of a role, and of a zone when set, for
// a Chaos Mesh experiment.
func selector(role, zone string) map[string]any {
	labels := map[string]any{"serverless.opensearch.org/instance": instance, "serverless.opensearch.org/role": role}
	if zone != "" {
		labels["serverless.opensearch.org/zone"] = zone
	}
	return map[string]any{"namespaces": []any{namespace}, "labelSelectors": labels}
}

// writer writes one new document every 200 ms through the ingest port and
// remembers which writes the node acknowledged.
type writer struct {
	s       *suite
	mu      sync.Mutex
	next    int
	ok      []int
	fails   int
	lastOK  time.Time
	stop    chan struct{}
	done    chan struct{}
	missing int
}

func (s *suite) startWriter() {
	w := &writer{s: s, stop: make(chan struct{}), done: make(chan struct{})}
	s.writer = w
	go func() {
		defer close(w.done)
		for {
			select {
			case <-w.stop:
				return
			case <-time.After(200 * time.Millisecond):
			}
			w.mu.Lock()
			w.next++
			id := w.next
			w.mu.Unlock()
			code, _ := s.request(ingestPort, http.MethodPut, fmt.Sprintf("/%s/_doc/%d", index, id), []byte(fmt.Sprintf(`{"n":%d}`, id)))
			w.mu.Lock()
			if code == http.StatusCreated || code == http.StatusOK {
				w.ok = append(w.ok, id)
				w.lastOK = time.Now()
			} else {
				w.fails++
			}
			w.mu.Unlock()
		}
	}()
}

func (w *writer) acked() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.ok)
}

func (w *writer) failed() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.fails
}

// writesResume waits for a write acknowledged after now.
func (s *suite) writesResume(scenario string, from time.Time, within time.Duration) {
	s.t.Helper()
	s.eventually(scenario+": writes resume", within, func() bool {
		s.writer.mu.Lock()
		defer s.writer.mu.Unlock()
		return s.writer.lastOK.After(from)
	})
	s.record(scenario, "writes acknowledged again", time.Since(from))
}

// verify stops the writer, waits until search counts at least every
// acknowledged write, and reads each one back.
func (s *suite) verify() {
	s.t.Helper()
	close(s.writer.stop)
	<-s.writer.done
	acked := len(s.writer.ok)
	s.eventually("search counts every acknowledged write", 3*time.Minute, func() bool {
		code, body := s.request(searchPort, http.MethodGet, "/"+index+"/_count", nil)
		var count struct{ Count int }
		return code == http.StatusOK && json.Unmarshal(body, &count) == nil && count.Count >= acked
	})
	for _, id := range s.writer.ok {
		var code int
		for attempt := 0; attempt < 10; attempt++ {
			code, _ = s.request(searchPort, http.MethodGet, fmt.Sprintf("/%s/_doc/%d", index, id), nil)
			if code == http.StatusOK {
				break
			}
			time.Sleep(time.Second)
		}
		if code != http.StatusOK {
			s.writer.missing++
			s.t.Errorf("acknowledged write %d is not readable: %d", id, code)
		}
	}
}
