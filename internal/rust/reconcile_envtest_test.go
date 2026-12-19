//go:build envtest

package rust

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"errors"
	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
)

// fakeSettings records each PUT _cluster/settings and fails while fail is set.
type fakeSettings struct {
	mu           sync.Mutex
	urls, bodies []string
	admins       []*adminCredentials
	fail         error
	// during runs inside a PUT, as a user editing the spec meanwhile would.
	during func()
}

func (f *fakeSettings) PutClusterSettings(_ context.Context, url string, admin *adminCredentials, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.admins = append(f.admins, admin)
	f.urls = append(f.urls, url)
	f.bodies = append(f.bodies, string(body))
	if f.during != nil {
		f.during()
		f.during = nil
	}
	return f.fail
}

type cluster struct {
	settings *fakeSettings
	t        *testing.T
	c        client.Client
	r        *Reconciler
	now      time.Time
	key      client.ObjectKey
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "generated-v1alpha2")}, ErrorIfCRDPathMissing: true}
	config, err := env.Start()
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
	c, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	k := &cluster{t: t, c: c, now: time.Now()}
	k.settings = &fakeSettings{}
	k.r = &Reconciler{Client: c, Direct: c, Settings: k.settings, Now: func() time.Time { return k.now }}
	immutable := true
	if err := c.Create(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: "default"}, Immutable: &immutable,
		Data: map[string][]byte{"access-key-id": []byte("a"), "secret-access-key": []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	return k
}

func (k *cluster) create(i *v1alpha2.OpenSearchServerless) {
	k.t.Helper()
	i.Namespace, i.UID = "default", ""
	if err := k.c.Create(context.Background(), i); err != nil {
		k.t.Fatalf("create instance: %v", err)
	}
	k.key = client.ObjectKeyFromObject(i)
}

func (k *cluster) reconcile() ctrl.Result {
	k.t.Helper()
	result, err := k.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: k.key})
	if err != nil {
		k.t.Fatalf("reconcile: %v", err)
	}
	return result
}

func (k *cluster) instance() *v1alpha2.OpenSearchServerless {
	k.t.Helper()
	var i v1alpha2.OpenSearchServerless
	if err := k.c.Get(context.Background(), k.key, &i); err != nil {
		k.t.Fatal(err)
	}
	return &i
}

func (k *cluster) pods() []corev1.Pod {
	k.t.Helper()
	var list corev1.PodList
	if err := k.c.List(context.Background(), &list, client.InNamespace("default")); err != nil {
		k.t.Fatal(err)
	}
	var live []corev1.Pod
	for _, p := range list.Items {
		if p.DeletionTimestamp == nil {
			live = append(live, p)
		}
	}
	return live
}

// readyAll marks every Pod Ready since the given time, as the kubelet would.
func (k *cluster) readyAll(since time.Time) {
	k.t.Helper()
	for _, p := range k.pods() {
		if len(p.Status.Conditions) > 0 {
			continue
		}
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(since)}}
		if err := k.c.Status().Update(context.Background(), &p); err != nil {
			k.t.Fatal(err)
		}
	}
}

func smallInstance() *v1alpha2.OpenSearchServerless {
	i := testInstance()
	i.Spec.Ingest.Zones[0].Replicas = 1
	i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "zone-a", Replicas: 2, MinServing: 1}}
	return i
}

func TestReconcileCreatesAnInstanceAndReportsReady(t *testing.T) {
	k := newCluster(t)
	k.create(smallInstance())
	for step := 0; step < 3; step++ {
		k.reconcile()
	}
	if n := len(k.pods()); n != 3 {
		t.Fatalf("%d Pods after three steps, want 3", n)
	}
	var cms corev1.ConfigMapList
	if err := k.c.List(context.Background(), &cms, client.InNamespace("default")); err != nil {
		t.Fatal(err)
	}
	rendered := 0
	for _, cm := range cms.Items {
		if strings.Contains(cm.Data["opensearch.yml"], "serverless.node.s3_bucket") {
			rendered++
		}
	}
	if rendered != 2 {
		t.Fatalf("%d rendered ConfigMaps, want one per pool", rendered)
	}
	var svc corev1.Service
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "demo-transport"}, &svc); err != nil || !svc.Spec.PublishNotReadyAddresses {
		t.Fatalf("transport Service: %v", err)
	}
	var pdbs policyv1.PodDisruptionBudgetList
	if err := k.c.List(context.Background(), &pdbs, client.InNamespace("default")); err != nil || len(pdbs.Items) != 2 {
		t.Fatalf("PDBs %d: %v", len(pdbs.Items), err)
	}
	// Every Pod exists and none is Ready: nothing to do but wait.
	k.reconcile()
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionProgressing); c == nil || c.Reason != "WaitingForPods" {
		t.Fatalf("Progressing while Pods start: %+v", c)
	}
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("Ready before any Pod is ready: %+v", c)
	}
	// A Pod whose node keeps refusing its configuration says why.
	crashing := k.pods()[0]
	crashing.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "oss-node", RestartCount: 2,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2, Reason: "Error",
			Message: "starting\nopensearch-serverless node: configuration: refused"}}}}
	if err := k.c.Status().Update(context.Background(), &crashing); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	want := "Pod " + crashing.Name + " restarted 2 times, last exit 2: opensearch-serverless node: configuration: refused"
	for _, kind := range []string{ConditionProgressing, ConditionReady} {
		if c := meta.FindStatusCondition(k.instance().Status.Conditions, kind); c == nil || !strings.Contains(c.Message, want) {
			t.Fatalf("%s does not say why the Pod restarts: %+v", kind, c)
		}
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	got := k.instance()
	if c := meta.FindStatusCondition(got.Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("not Ready: %+v", got.Status.Conditions)
	}
	if got.Status.Search == nil || got.Status.Search.Ready != 2 || len(got.Status.Search.Zones) != 1 || got.Status.Search.Zones[0].Name != "zone-a" {
		t.Fatalf("search status %+v", got.Status.Search)
	}
}

func TestReconcileRollsANodeSettingChangeOnePodAtATime(t *testing.T) {
	k := newCluster(t)
	k.create(smallInstance())
	for step := 0; step < 3; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	old := k.instance().Status.Revision

	i := k.instance()
	i.Spec.NodeSettings["serverless.node.edge_threads"] = "6"
	if err := k.c.Update(context.Background(), i); err != nil {
		t.Fatal(err)
	}
	maxPods := 0
	for step := 0; step < 40; step++ {
		k.reconcile()
		if n := len(k.pods()); n > maxPods {
			maxPods = n
		}
		k.now = k.now.Add(time.Minute)
		k.readyAll(k.now)
		k.now = k.now.Add(time.Minute)
	}
	if maxPods > 4 {
		t.Fatalf("%d Pods at once; a rollout surges one", maxPods)
	}
	got := k.instance()
	if got.Status.Revision == old {
		t.Fatal("revision did not change")
	}
	for _, p := range k.pods() {
		if p.Labels[LabelRevision] != got.Status.PoolStatus(p.Labels[LabelRole]).Revision {
			t.Fatalf("Pod %s still at %s", p.Name, p.Labels[LabelRevision])
		}
	}
	if len(k.pods()) != 3 {
		t.Fatalf("%d Pods after the rollout, want 3", len(k.pods()))
	}
}

func TestReconcileReportsAnInvalidSpecAndCreatesNothing(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.NodeSettings["serverless.node.no_such_key"] = "1"
	k.create(i)
	k.reconcile()
	c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady)
	if c == nil || c.Reason != "InvalidSpec" || !strings.Contains(c.Message, "no_such_key") {
		t.Fatalf("condition %+v", c)
	}
	if len(k.pods()) != 0 {
		t.Fatal("created Pods for an invalid spec")
	}
}

func TestReconcileRefusesAMutableCredentialsSecret(t *testing.T) {
	k := newCluster(t)
	if err := k.c.Create(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mutable", Namespace: "default"},
		Data: map[string][]byte{"access-key-id": []byte("a"), "secret-access-key": []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	i := smallInstance()
	i.Spec.Store.S3.CredentialsSecretRef.Name = "mutable"
	k.create(i)
	k.reconcile()
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Reason != "CredentialsUnavailable" {
		t.Fatalf("condition %+v", c)
	}
	if len(k.pods()) != 0 {
		t.Fatal("created Pods without pinned credentials")
	}
}

func TestReconcileRemovesTheBudgetOfARemovedZone(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.Search.Zones = append(i.Spec.Search.Zones, v1alpha2.Zone{Name: "zone-c", Replicas: 0})
	k.create(i)
	k.reconcile()
	var before policyv1.PodDisruptionBudgetList
	_ = k.c.List(context.Background(), &before, client.InNamespace("default"))
	i = k.instance()
	i.Spec.Search.Zones = i.Spec.Search.Zones[:1]
	if err := k.c.Update(context.Background(), i); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	var after policyv1.PodDisruptionBudgetList
	_ = k.c.List(context.Background(), &after, client.InNamespace("default"))
	if len(before.Items) != 3 || len(after.Items) != 2 {
		t.Fatalf("PDBs %d then %d, want 3 then 2", len(before.Items), len(after.Items))
	}
}

func TestReconcileRefusesAConfigMapItDidNotRender(t *testing.T) {
	k := newCluster(t)
	k.create(smallInstance())
	k.reconcile()
	name := ConfigMapName(k.instance(), v1alpha2.RoleIngest, k.instance().Status.PoolStatus(v1alpha2.RoleIngest).Revision)
	var cm corev1.ConfigMap
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, &cm); err != nil {
		t.Fatal(err)
	}
	if err := k.c.Delete(context.Background(), &cm); err != nil {
		t.Fatal(err)
	}
	foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}, Data: map[string]string{"opensearch.yml": "serverless.node.store: fs\n"}}
	if err := k.c.Create(context.Background(), foreign); err != nil {
		t.Fatal(err)
	}
	if _, err := k.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: k.key}); err == nil || !strings.Contains(err.Error(), "not this instance's rendered file") {
		t.Fatalf("foreign ConfigMap accepted: %v", err)
	}
}

func TestReconcilePersistsClusterSettingsOncePerGeneration(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"search.max_buckets": {Raw: []byte(`20000`)}, "a.b": {Raw: []byte(`"x"`)}}
	k.create(i)
	for step := 0; step < 4; step++ {
		k.reconcile()
	}
	if len(k.settings.bodies) != 0 {
		t.Fatalf("applied before an ingest Pod was ready: %v", k.settings.bodies)
	}
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionClusterSettings); c == nil || c.Reason != "WaitingForIngest" {
		t.Fatalf("condition %+v", c)
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.settings.fail = errors.New("connection refused")
	k.reconcile()
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionClusterSettings); c == nil || c.Reason != "ApplyFailed" {
		t.Fatalf("condition after a failure %+v", c)
	}
	k.settings.fail = nil
	// Passes within 30 s of the failure send nothing, however many there are.
	k.reconcile()
	k.reconcile()
	if len(k.settings.bodies) != 1 {
		t.Fatalf("%d PUTs within 30 s of a failure", len(k.settings.bodies))
	}
	k.now = k.now.Add(31 * time.Second)
	k.reconcile()
	k.reconcile()
	if len(k.settings.bodies) != 2 {
		t.Fatalf("%d PUTs, want the failed one and one success", len(k.settings.bodies))
	}
	if want := `{"persistent":{"a.b":"x","search.max_buckets":20000}}`; k.settings.bodies[1] != want || k.settings.urls[1] != "http://demo-ingest.default.svc:9200" {
		t.Fatalf("sent %s to %s", k.settings.bodies[1], k.settings.urls[1])
	}
	got := k.instance()
	if got.Status.ClusterSettings == nil || got.Status.ClusterSettings.Generation != got.Generation || strings.Join(got.Status.ClusterSettings.Keys, ",") != "a.b,search.max_buckets" {
		t.Fatalf("status %+v", got.Status.ClusterSettings)
	}
	revision := got.Status.Revision

	got.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"search.max_buckets": {Raw: []byte(`30000`)}}
	if err := k.c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	if want := `{"persistent":{"a.b":null,"search.max_buckets":30000}}`; k.settings.bodies[len(k.settings.bodies)-1] != want {
		t.Fatalf("sent %s, want %s", k.settings.bodies[len(k.settings.bodies)-1], want)
	}
	after := k.instance()
	if strings.Join(after.Status.ClusterSettings.Keys, ",") != "search.max_buckets" {
		t.Fatalf("owned keys %v", after.Status.ClusterSettings.Keys)
	}
	if after.Status.Revision != revision {
		t.Fatal("a cluster settings change rolled the Pods")
	}
}

// readyWithSettings brings an instance with the given cluster settings to
// Ready with them applied.
func readyWithSettings(t *testing.T, settings map[string]string) *cluster {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{}
	for key, v := range settings {
		i.Spec.ClusterSettings[key] = apiextensionsv1.JSON{Raw: []byte(v)}
	}
	k.create(i)
	for step := 0; step < 4; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	return k
}

func (k *cluster) edit(change func(*v1alpha2.OpenSearchServerless)) {
	k.t.Helper()
	i := k.instance()
	change(i)
	if err := k.c.Update(context.Background(), i); err != nil {
		k.t.Fatal(err)
	}
}

func (k *cluster) lastBody() string {
	if len(k.settings.bodies) == 0 {
		return ""
	}
	return k.settings.bodies[len(k.settings.bodies)-1]
}

func TestReconcileSendsNothingForAnUnrelatedSpecChange(t *testing.T) {
	k := readyWithSettings(t, map[string]string{"a.b": `1`})
	sent := len(k.settings.bodies)
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.Search.Zones[0].Replicas = 3 })
	for step := 0; step < 3; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	if len(k.settings.bodies) != sent {
		t.Fatalf("a replica change sent %d PUTs", len(k.settings.bodies)-sent)
	}
}

func TestReconcileResetsEveryOwnedKeyWhenTheSpecEmpties(t *testing.T) {
	k := readyWithSettings(t, map[string]string{"a.b": `1`, "c.d": `"x"`})
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.ClusterSettings = nil })
	k.reconcile()
	if want := `{"persistent":{"a.b":null,"c.d":null}}`; k.lastBody() != want {
		t.Fatalf("sent %s, want %s", k.lastBody(), want)
	}
	if got := k.instance().Status.ClusterSettings; len(got.Keys) != 0 {
		t.Fatalf("still owns %v", got.Keys)
	}
}

// A key sent in a pass whose final status write is lost is still owned, so
// dropping it later resets it.
func TestReconcileOwnsAKeyBeforeSendingIt(t *testing.T) {
	k := readyWithSettings(t, map[string]string{"a.b": `1`})
	k.edit(func(i *v1alpha2.OpenSearchServerless) {
		i.Spec.ClusterSettings["typo.key"] = apiextensionsv1.JSON{Raw: []byte(`2`)}
	})
	// The user edits the spec again while the PUT is in flight, so the pass's
	// final status write conflicts and is dropped.
	k.settings.during = func() {
		k.edit(func(i *v1alpha2.OpenSearchServerless) { delete(i.Spec.ClusterSettings, "typo.key") })
	}
	k.reconcile()
	if !strings.Contains(k.lastBody(), `"typo.key":2`) {
		t.Fatalf("typo.key was not sent: %s", k.lastBody())
	}
	k.reconcile()
	if want := `{"persistent":{"a.b":1,"typo.key":null}}`; k.lastBody() != want {
		t.Fatalf("sent %s, want %s", k.lastBody(), want)
	}
	if keys := k.instance().Status.ClusterSettings.Keys; strings.Join(keys, ",") != "a.b" {
		t.Fatalf("owns %v", keys)
	}
}

func manyKeys(prefix string, n int) map[string]apiextensionsv1.JSON {
	m := map[string]apiextensionsv1.JSON{}
	for i := 0; i < n; i++ {
		m[fmt.Sprintf("%s.k%03d", prefix, i)] = apiextensionsv1.JSON{Raw: []byte(`1`)}
	}
	return m
}

// Failed attempts can leave more owned keys than status holds next to a new
// spec; the dropped ones are reset first, and the new ones applied after.
func TestReconcileResetsDroppedKeysFirstWhenOwnedKeysWouldOverflow(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.ClusterSettings = manyKeys("a", 256)
	k.create(i)
	for step := 0; step < 4; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.ClusterSettings = manyKeys("b", 256) })
	k.settings.fail = errors.New("refused")
	k.reconcile()
	if n := len(k.instance().Status.ClusterSettings.Keys); n != 512 {
		t.Fatalf("owns %d keys after a failed swap, want 512", n)
	}
	k.settings.fail = nil
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.ClusterSettings = manyKeys("c", 256) })
	k.now = k.now.Add(31 * time.Second)
	sent := len(k.settings.bodies)
	k.reconcile()
	k.reconcile()
	bodies := k.settings.bodies[sent:]
	if len(bodies) != 2 || strings.Contains(bodies[0], `"c.k000"`) || !strings.Contains(bodies[0], `"a.k000":null`) ||
		!strings.Contains(bodies[0], `"b.k255":null`) || !strings.Contains(bodies[1], `"c.k000":1`) {
		t.Fatalf("sent %d bodies: %.200v", len(bodies), bodies)
	}
	got := k.instance().Status.ClusterSettings
	if len(got.Keys) != 256 || got.Keys[0] != "c.k000" {
		t.Fatalf("owns %d keys starting %v", len(got.Keys), got.Keys[:1])
	}
}

// A PUT whose outcome is unknown (a timeout after the node wrote it) leaves
// the cluster possibly at the new value, so reverting the spec sends again.
func TestReconcileResendsARevertedSpecAfterAnUnknownOutcome(t *testing.T) {
	k := readyWithSettings(t, map[string]string{"k.k": `1`})
	k.edit(func(i *v1alpha2.OpenSearchServerless) {
		i.Spec.ClusterSettings["k.k"] = apiextensionsv1.JSON{Raw: []byte(`2`)}
	})
	k.settings.fail = errors.New("timeout")
	k.reconcile()
	k.settings.fail = nil
	k.edit(func(i *v1alpha2.OpenSearchServerless) {
		i.Spec.ClusterSettings["k.k"] = apiextensionsv1.JSON{Raw: []byte(`1`)}
	})
	k.now = k.now.Add(31 * time.Second)
	sent := len(k.settings.bodies)
	k.reconcile()
	if len(k.settings.bodies) != sent+1 || k.lastBody() != `{"persistent":{"k.k":1}}` {
		t.Fatalf("after reverting sent %d: %s", len(k.settings.bodies)-sent, k.lastBody())
	}
}

func (k *cluster) secret(name string, immutable bool, data map[string]string) *corev1.Secret {
	k.t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}, Immutable: &immutable, StringData: data}
	if err := k.c.Create(context.Background(), secret); err != nil {
		k.t.Fatal(err)
	}
	return secret
}

func TestReconcileRunsSecurityWithAPinnedAdminSecret(t *testing.T) {
	k := newCluster(t)
	hash, err := bcrypt.GenerateFromPassword([]byte("pw"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	admin := map[string]string{"username": "admin", "password": "pw", "password-hash": string(hash)}
	k.secret("admin-mutable", false, admin)
	k.secret("admin-nohash", true, map[string]string{"username": "admin", "password": "pw"})
	k.secret("admin-wrong", true, map[string]string{"username": "admin", "password": "other", "password-hash": string(hash)})
	i := smallInstance()
	i.Spec.Security = &v1alpha2.Security{AdminSecretRef: v1alpha2.LocalReference{Name: "admin-mutable"}}
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"a.b": {Raw: []byte(`1`)}}
	k.create(i)
	for _, refused := range []struct{ name, message string }{
		{"admin-mutable", "admin Secret admin-mutable must be immutable"},
		{"admin-nohash", "admin Secret admin-nohash needs password-hash"},
		{"admin-wrong", "admin Secret admin-wrong: password does not match password-hash"},
	} {
		k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.Security.AdminSecretRef.Name = refused.name })
		k.reconcile()
		if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Reason != "CredentialsUnavailable" || c.Message != refused.message {
			t.Fatalf("%s: condition %+v", refused.name, c)
		}
		if pods := k.pods(); len(pods) != 0 {
			t.Fatalf("%s: %d Pods created", refused.name, len(pods))
		}
	}
	k.secret("admin", true, admin)
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.Security.AdminSecretRef.Name = "admin" })
	for step := 0; step < 4; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	if len(k.settings.admins) != 1 || k.settings.admins[0] == nil || k.settings.admins[0].user != "admin" || k.settings.admins[0].password != "pw" {
		t.Fatalf("settings PUT credentials %+v", k.settings.admins)
	}
	first := k.instance().Status.Revision
	// Replacing the Secret under the same name rolls the Pods, which read it at start.
	if err := k.c.Delete(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "admin", Namespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	k.secret("admin", true, admin)
	k.now = k.now.Add(recheckEvery) // Secrets are re-read every recheckEvery
	k.reconcile()
	if k.instance().Status.Revision == first {
		t.Fatal("a replaced admin Secret did not change the revision")
	}
}

// Kubernetes membership: the node's access exists before any Pod, the first
// Pods boot on the default provider, the provider's settings are persisted
// through a ready ingest Pod, and then every Pod rolls once onto it.
func TestReconcileRollsOnceOntoKubernetesMembership(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.Membership = v1alpha2.MembershipKubernetes
	k.create(i)
	k.reconcile()
	ctx := context.Background()
	key := client.ObjectKey{Namespace: "default", Name: "demo-node"}
	var role rbacv1.Role
	if err := k.c.Get(ctx, key, &role); err != nil || len(role.Rules) != 1 || role.Rules[0].Resources[0] != "endpointslices" {
		t.Fatalf("Role %+v: %v", role.Rules, err)
	}
	var binding rbacv1.RoleBinding
	if err := k.c.Get(ctx, key, &binding); err != nil || binding.Subjects[0].Name != "demo-node" {
		t.Fatalf("RoleBinding: %v", err)
	}
	if err := k.c.Get(ctx, key, &corev1.ServiceAccount{}); err != nil {
		t.Fatalf("ServiceAccount: %v", err)
	}
	for step := 0; step < 4; step++ {
		k.reconcile()
	}
	first := k.instance().Status.Revision
	pods := k.pods()
	if len(pods) != 3 || pods[0].Spec.ServiceAccountName != "demo-node" || !*pods[0].Spec.AutomountServiceAccountToken {
		t.Fatalf("%d Pods, account %q", len(pods), pods[0].Spec.ServiceAccountName)
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	if len(k.settings.bodies) != 1 || !strings.Contains(k.settings.bodies[0], `"serverless.membership.provider":"kubernetes"`) ||
		!strings.Contains(k.settings.bodies[0], `"serverless.membership.kubernetes.service":"demo-transport"`) {
		t.Fatalf("settings PUTs %v", k.settings.bodies)
	}
	// The next pass computes the revision with the provider persisted.
	k.reconcile()
	got := k.instance()
	if got.Status.Membership != v1alpha2.MembershipKubernetes || got.Status.Revision == first {
		t.Fatalf("membership %q, revision %s (was %s)", got.Status.Membership, got.Status.Revision, first)
	}
	if c := meta.FindStatusCondition(got.Status.Conditions, ConditionProgressing); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("no roll onto the provider: %+v", c)
	}
	// Drive the roll: new Pods turn ready, old ones go. It ends once, with
	// every Pod at one revision and no further PUT.
	settled := false
	for step := 0; step < 60 && !settled; step++ {
		k.reconcile()
		k.readyAll(k.now.Add(-time.Minute))
		c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionProgressing)
		settled = c != nil && c.Status == metav1.ConditionFalse
	}
	final := k.instance().Status.Revision
	if !settled || final != got.Status.Revision {
		t.Fatalf("roll settled %v at %s, want %s", settled, final, got.Status.Revision)
	}
	for _, p := range k.pods() {
		if p.Labels[LabelRevision] != k.instance().Status.PoolStatus(p.Labels[LabelRole]).Revision {
			t.Fatalf("Pod %s at %s after the roll", p.Name, p.Labels[LabelRevision])
		}
	}
	if len(k.settings.bodies) != 1 {
		t.Fatalf("%d settings PUTs", len(k.settings.bodies))
	}
	// Access deleted out of band comes back within recheckEvery.
	if err := k.c.Delete(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "demo-node", Namespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	k.now = k.now.Add(recheckEvery)
	k.reconcile()
	if err := k.c.Get(ctx, key, &corev1.ServiceAccount{}); err != nil {
		t.Fatalf("ServiceAccount not recreated: %v", err)
	}
}

// A Role of the same name that is not this instance's is refused, not used.
func TestReconcileRefusesAForeignMembershipRole(t *testing.T) {
	k := newCluster(t)
	if err := k.c.Create(context.Background(), &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "demo-node", Namespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	i := smallInstance()
	i.Spec.Membership = v1alpha2.MembershipKubernetes
	k.create(i)
	if _, err := k.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: k.key}); err == nil || !strings.Contains(err.Error(), "not this instance's") {
		t.Fatalf("error %v", err)
	}
	if len(k.pods()) != 0 {
		t.Fatal("Pods created without membership access")
	}
}

// readyInstance is smallInstance created, reconciled to its three Pods, and
// Ready.
func readyInstance(t *testing.T) *cluster {
	t.Helper()
	k := newCluster(t)
	k.create(smallInstance())
	for step := 0; step < 3; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("not Ready: %+v", k.instance().Status.Conditions)
	}
	return k
}

func TestReconcileRecreatesWhatSomeoneDeleted(t *testing.T) {
	k := readyInstance(t)
	ctx := context.Background()
	objects := []client.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: ConfigMapName(k.instance(), v1alpha2.RoleIngest, k.instance().Status.PoolStatus(v1alpha2.RoleIngest).Revision)}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "demo-search"}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "demo-transport"}},
		&policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: PDBName(k.instance(), v1alpha2.RoleSearch, "zone-a")}},
	}
	for _, o := range objects {
		if err := k.c.Delete(ctx, o); err != nil {
			t.Fatalf("delete %s: %v", o.GetName(), err)
		}
	}
	victim := k.pods()[0]
	if err := k.c.Delete(ctx, &victim); err != nil {
		t.Fatal(err)
	}
	// Someone points the ingest Service at nothing.
	var svc corev1.Service
	if err := k.c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "demo-ingest"}, &svc); err != nil {
		t.Fatal(err)
	}
	want := svc.Spec.Selector
	svc.Spec.Selector = map[string]string{"app": "nothing"}
	if err := k.c.Update(ctx, &svc); err != nil {
		t.Fatal(err)
	}

	k.reconcile()
	for _, o := range objects {
		if err := k.c.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil {
			t.Fatalf("%s not recreated: %v", o.GetName(), err)
		}
	}
	if err := k.c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "demo-ingest"}, &svc); err != nil || !equalStrings(svc.Spec.Selector, want) {
		t.Fatalf("ingest Service selector %v, want %v (%v)", svc.Spec.Selector, want, err)
	}
	if n := len(k.pods()); n != 3 {
		t.Fatalf("%d Pods after the deleted one was replaced, want 3", n)
	}
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("Ready while a replacement starts: %+v", c)
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("not Ready again: %+v", c)
	}
}

// roll changes a node setting and reconciles step by step, marking new Pods
// Ready as the kubelet would, except those mark refuses; after each step
// the operator may restart, as a new Reconciler.
func (k *cluster) roll(steps int, restartAt int, skip func(corev1.Pod) bool) {
	k.t.Helper()
	k.rollWith(func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["serverless.node.edge_threads"] = "6" }, steps, restartAt, skip)
}

// rollWith is roll with a change of the caller's.
func (k *cluster) rollWith(change func(*v1alpha2.OpenSearchServerless), steps int, restartAt int, skip func(corev1.Pod) bool) {
	k.t.Helper()
	k.edit(change)
	for step := 0; step < steps; step++ {
		if step == restartAt {
			k.r = &Reconciler{Client: k.c, Direct: k.c, Settings: k.settings, Now: func() time.Time { return k.now }}
		}
		k.reconcile()
		k.now = k.now.Add(time.Minute)
		for _, p := range k.pods() {
			if len(p.Status.Conditions) > 0 || (skip != nil && skip(p)) {
				continue
			}
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(k.now)}}
			if err := k.c.Status().Update(context.Background(), &p); err != nil {
				k.t.Fatal(err)
			}
		}
		k.now = k.now.Add(time.Minute)
	}
}

// A node dies with a Pod on it: the Pod is evicted but never finishes
// terminating, because no kubelet is left to confirm it. The operator
// replaces it, and a later rollout, with the operator restarted halfway,
// still completes instead of waiting for that Pod forever.
func TestReconcileRollsPastAPodLostWithItsNodeAcrossAnOperatorRestart(t *testing.T) {
	k := readyInstance(t)
	ctx := context.Background()
	var lostPod corev1.Pod
	for _, p := range k.pods() {
		if p.Labels[LabelRole] == v1alpha2.RoleSearch {
			lostPod = p
			break
		}
	}
	lostPod.Finalizers = []string{"test.serverless.opensearch.org/kubelet-gone"}
	if err := k.c.Update(ctx, &lostPod); err != nil {
		t.Fatal(err)
	}
	if err := k.c.Delete(ctx, &lostPod); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	if n := len(k.pods()); n != 3 {
		t.Fatalf("%d live Pods after the loss, want a replacement and 3", n)
	}
	k.roll(40, 7, nil)
	got := k.instance()
	if c := meta.FindStatusCondition(got.Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("rollout did not finish: %+v", c)
	}
	for _, p := range k.pods() {
		if p.Labels[LabelRevision] != got.Status.PoolStatus(p.Labels[LabelRole]).Revision {
			t.Fatalf("Pod %s still at %s", p.Name, p.Labels[LabelRevision])
		}
	}
	if err := k.c.Get(ctx, client.ObjectKeyFromObject(&lostPod), &lostPod); err != nil || lostPod.DeletionTimestamp == nil {
		t.Fatalf("the lost Pod should still be terminating: %v", err)
	}
}

// A zone loses its nodes: its Pods cannot be scheduled. The instance reports
// Degraded and why, and a rollout still completes everywhere else, also in
// the groups after the dead one.
func TestReconcileRollsTheLiveZoneWhileAnotherHasNoNode(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.Search.Zones = []v1alpha2.Zone{{Name: "zone-a", Replicas: 1, MinServing: 1}, {Name: "zone-b", Replicas: 1, MinServing: 1}}
	k.create(i)
	for step := 0; step < 4; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	k.reconcile()
	ctx := context.Background()
	// zone-a, first in the rollout order after ingest, loses its search
	// nodes: its Pod is gone and no search Pod can be scheduled there.
	deadZone := func(p corev1.Pod) bool {
		return p.Labels[LabelZone] == "zone-a" && p.Labels[LabelRole] == v1alpha2.RoleSearch
	}
	for _, p := range k.pods() {
		if deadZone(p) {
			if err := k.c.Delete(ctx, &p); err != nil {
				t.Fatal(err)
			}
		}
	}
	noNode := func() {
		for _, p := range k.pods() {
			if deadZone(p) && len(p.Status.Conditions) == 0 {
				p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
					Message: "0/2 nodes are available: 2 node(s) didn't match Pod's node affinity/selector."}}
				if err := k.c.Status().Update(ctx, &p); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	k.reconcile()
	noNode()
	k.reconcile()
	got := k.instance()
	if c := meta.FindStatusCondition(got.Status.Conditions, ConditionDegraded); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "search in zone-a") {
		t.Fatalf("Degraded %+v", c)
	}
	if c := meta.FindStatusCondition(got.Status.Conditions, ConditionReady); c == nil || !strings.Contains(c.Message, "cannot be scheduled") {
		t.Fatalf("Ready does not say why zone-a waits: %+v", c)
	}
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["serverless.node.edge_threads"] = "6" })
	var revisions *v1alpha2.OpenSearchServerlessStatus
	for step := 0; step < 40; step++ {
		k.reconcile()
		noNode()
		k.now = k.now.Add(time.Minute)
		for _, p := range k.pods() {
			if deadZone(p) || len(p.Status.Conditions) > 0 {
				continue
			}
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(k.now)}}
			if err := k.c.Status().Update(ctx, &p); err != nil {
				t.Fatal(err)
			}
		}
		k.now = k.now.Add(time.Minute)
		revisions = &k.instance().Status
	}
	created := map[string]bool{}
	for _, p := range k.pods() {
		if deadZone(p) {
			created[p.Name] = true
		}
	}
	// A few more passes change nothing in the dead zone: no surge is
	// deleted and made again.
	for step := 0; step < 5; step++ {
		k.reconcile()
		noNode()
		k.now = k.now.Add(time.Minute)
	}
	dead := 0
	for _, p := range k.pods() {
		if deadZone(p) {
			dead++
			if !created[p.Name] {
				t.Fatalf("dead zone Pod %s was made after the rollout settled", p.Name)
			}
		}
	}
	if dead != 1 {
		t.Fatalf("%d Pods in the dead zone, want its one replica", dead)
	}
	for _, p := range k.pods() {
		if !deadZone(p) && p.Labels[LabelRevision] != revisions.PoolStatus(p.Labels[LabelRole]).Revision {
			t.Fatalf("Pod %s in %s still at %s while zone-a's search nodes are down", p.Name, p.Labels[LabelZone], p.Labels[LabelRevision])
		}
	}
}

func TestReconcileForgetsADeletedInstance(t *testing.T) {
	k := readyInstance(t)
	if k.r.memo.size() != 1 {
		t.Fatalf("remembered %d instances; want 1", k.r.memo.size())
	}
	// No finalizer: the instance is gone before any pass sees it deleting.
	if err := k.c.Delete(context.Background(), k.instance()); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	if k.r.memo.size() != 0 {
		t.Fatalf("remembered %d instances after deletion; want 0", k.r.memo.size())
	}
}

func TestReconcileForgetsAnInstanceRecreatedUnderItsName(t *testing.T) {
	k := readyInstance(t)
	if err := k.c.Delete(context.Background(), k.instance()); err != nil {
		t.Fatal(err)
	}
	k.create(smallInstance())
	// envtest runs no garbage collector, so the old instance's Services are
	// still there and the pass stops at them, after reading the Secrets.
	_, _ = k.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: k.key})
	if k.r.memo.size() != 1 {
		t.Fatalf("remembered %d instances; want only the new one", k.r.memo.size())
	}
}

func TestReconcileKeepsLabelsOtherToolsAdd(t *testing.T) {
	k := readyInstance(t)
	ctx := context.Background()
	objects := []client.Object{
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "demo-ingest"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: ConfigMapName(k.instance(), v1alpha2.RoleIngest, k.instance().Status.PoolStatus(v1alpha2.RoleIngest).Revision)}},
		&policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: PDBName(k.instance(), v1alpha2.RoleSearch, "zone-a")}},
	}
	versions := map[string]string{}
	for _, o := range objects {
		if err := k.c.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil {
			t.Fatal(err)
		}
		labels := o.GetLabels()
		labels["team.example/owner"] = "search"
		o.SetLabels(labels)
		if err := k.c.Update(ctx, o); err != nil {
			t.Fatal(err)
		}
		versions[o.GetName()] = o.GetResourceVersion()
	}
	k.reconcile()
	for _, o := range objects {
		if err := k.c.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil {
			t.Fatal(err)
		}
		if o.GetLabels()["team.example/owner"] != "search" || o.GetResourceVersion() != versions[o.GetName()] {
			t.Fatalf("%T %s: labels %v rewritten", o, o.GetName(), o.GetLabels())
		}
	}
}

func TestReconcilePutsBackAnEditedMembershipGrant(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.Membership = v1alpha2.MembershipKubernetes
	k.create(i)
	k.reconcile()
	ctx := context.Background()
	key := client.ObjectKey{Namespace: "default", Name: "demo-node"}
	var role rbacv1.Role
	if err := k.c.Get(ctx, key, &role); err != nil {
		t.Fatal(err)
	}
	want := role.Rules
	role.Rules = []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get"}}}
	if err := k.c.Update(ctx, &role); err != nil {
		t.Fatal(err)
	}
	var binding rbacv1.RoleBinding
	if err := k.c.Get(ctx, key, &binding); err != nil {
		t.Fatal(err)
	}
	binding.Subjects = nil
	if err := k.c.Update(ctx, &binding); err != nil {
		t.Fatal(err)
	}
	k.now = k.now.Add(recheckEvery)
	k.reconcile()
	if err := k.c.Get(ctx, key, &role); err != nil || !reflect.DeepEqual(role.Rules, want) {
		t.Fatalf("Role rules %v not restored: %v", role.Rules, err)
	}
	if err := k.c.Get(ctx, key, &binding); err != nil || len(binding.Subjects) != 1 {
		t.Fatalf("RoleBinding subjects %v not restored: %v", binding.Subjects, err)
	}
}

func TestReconcileRebindsAMembershipBindingPointedElsewhere(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.Membership = v1alpha2.MembershipKubernetes
	k.create(i)
	k.reconcile()
	ctx := context.Background()
	key := client.ObjectKey{Namespace: "default", Name: "demo-node"}
	var binding rbacv1.RoleBinding
	if err := k.c.Get(ctx, key, &binding); err != nil {
		t.Fatal(err)
	}
	want, oldUID := binding.RoleRef, binding.UID
	if err := k.c.Delete(ctx, &binding); err != nil {
		t.Fatal(err)
	}
	elsewhere := binding.DeepCopy()
	elsewhere.ResourceVersion, elsewhere.UID = "", ""
	elsewhere.RoleRef.Name = "someone-else"
	if err := k.c.Create(ctx, elsewhere); err != nil {
		t.Fatal(err)
	}
	k.now = k.now.Add(recheckEvery)
	k.reconcile()
	if err := k.c.Get(ctx, key, &binding); err != nil {
		t.Fatal(err)
	}
	if binding.RoleRef != want || binding.UID == oldUID || binding.UID == elsewhere.UID {
		t.Fatalf("RoleBinding roleRef %v (uid %s) not rebound to %v", binding.RoleRef, binding.UID, want)
	}
}

// A search-only change rolls the readers only: no writer drains, and the
// ingest pool's ConfigMap stays while the search pool gets a new one.
func TestReconcileRollsOnlyThePoolThatChanged(t *testing.T) {
	k := readyInstance(t)
	before := k.instance().Status
	writers := map[string]bool{}
	for _, p := range k.pods() {
		if p.Labels[LabelRole] == v1alpha2.RoleIngest {
			writers[p.Name] = true
		}
	}
	k.rollWith(func(i *v1alpha2.OpenSearchServerless) {
		i.Spec.Search.NodeSettings = v1alpha2.NodeSettings{"serverless.node.edge_threads": "6"}
	}, 20, -1, nil)
	got := k.instance()
	if c := meta.FindStatusCondition(got.Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("rollout did not finish: %+v", c)
	}
	if got.Status.Ingest.Revision != before.Ingest.Revision || got.Status.Search.Revision == before.Search.Revision || got.Status.Revision == before.Revision {
		t.Fatalf("revisions %s/%s/%s, were %s/%s/%s", got.Status.Revision, got.Status.Ingest.Revision, got.Status.Search.Revision,
			before.Revision, before.Ingest.Revision, before.Search.Revision)
	}
	for _, p := range k.pods() {
		role := p.Labels[LabelRole]
		if role == v1alpha2.RoleIngest && !writers[p.Name] {
			t.Fatalf("writer %s was replaced by a search-only change", p.Name)
		}
		if p.Labels[LabelRevision] != got.Status.PoolStatus(role).Revision {
			t.Fatalf("Pod %s at %s, want its pool's %s", p.Name, p.Labels[LabelRevision], got.Status.PoolStatus(role).Revision)
		}
	}
	// The old search file is collected; each pool keeps its current one.
	var cms corev1.ConfigMapList
	if err := k.c.List(context.Background(), &cms, client.InNamespace("default")); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		ConfigMapName(got, v1alpha2.RoleIngest, got.Status.Ingest.Revision): true,
		ConfigMapName(got, v1alpha2.RoleSearch, got.Status.Search.Revision): true,
	}
	rendered := 0
	for _, cm := range cms.Items {
		if _, ok := cm.Data["opensearch.yml"]; !ok {
			continue
		}
		rendered++
		if !want[cm.Name] {
			t.Fatalf("ConfigMap %s kept after the roll; want only %v", cm.Name, want)
		}
	}
	if rendered != 2 {
		t.Fatalf("%d rendered ConfigMaps, want one per pool", rendered)
	}
}
