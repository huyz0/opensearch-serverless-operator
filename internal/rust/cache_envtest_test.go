//go:build envtest

package rust

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// operatorCache stands in for the manager's cache: it hides owned kinds
// without the instance label, as CacheOptions does, and, while frozen,
// serves the Pods it held when frozen, as a cache that has not caught up
// would.
type operatorCache struct {
	client.Client
	frozen []corev1.Pod
	stale  bool
}

func (c *operatorCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	read := obj.DeepCopyObject().(client.Object)
	if err := c.Client.Get(ctx, key, read, opts...); err != nil {
		return err
	}
	if hidden(read) {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "hidden"}, key.Name)
	}
	reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(read).Elem())
	return nil
}

func (c *operatorCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if pods, ok := list.(*corev1.PodList); ok && c.stale {
		pods.Items = append([]corev1.Pod{}, c.frozen...)
		return nil
	}
	if err := c.Client.List(ctx, list, opts...); err != nil {
		return err
	}
	items, err := meta.ExtractList(list)
	if err != nil {
		return err
	}
	var kept []runtime.Object
	for _, item := range items {
		if !hidden(item.(client.Object)) {
			kept = append(kept, item)
		}
	}
	return meta.SetList(list, kept)
}

// hidden is an owned kind the label-filtered cache does not hold.
func hidden(obj client.Object) bool {
	switch obj.(type) {
	case *corev1.Pod, *corev1.ConfigMap, *corev1.Service, *policyv1.PodDisruptionBudget:
		_, labelled := obj.GetLabels()[LabelUID]
		return !labelled
	}
	return false
}

// freeze makes the cache serve the instance's Pods as they are now.
func (c *operatorCache) freeze(t *testing.T) {
	t.Helper()
	var list corev1.PodList
	if err := c.Client.List(context.Background(), &list, client.InNamespace("default")); err != nil {
		t.Fatal(err)
	}
	c.frozen, c.stale = list.Items, true
}

func cachedCluster(t *testing.T) (*cluster, *operatorCache) {
	k := newCluster(t)
	cache := &operatorCache{Client: k.c}
	k.r = &Reconciler{Client: cache, Direct: k.c, Settings: k.settings, Now: func() time.Time { return k.now }}
	return k, cache
}

func TestReconcileNeverCreatesTwiceWhileTheCacheLags(t *testing.T) {
	k, cache := cachedCluster(t)
	k.create(smallInstance())
	cache.freeze(t) // no Pods, and it never catches up within these passes
	for step := 0; step < 6; step++ {
		k.reconcile()
	}
	if n := len(k.pods()); n != 3 {
		t.Fatalf("%d Pods for 3 replicas", n)
	}
}

// The cache stays behind for minutes, as after a broken watch: every pass
// still plans each change from a direct read.
func TestReconcileNeverCreatesTwiceWhileTheCacheStaysBehind(t *testing.T) {
	k, cache := cachedCluster(t)
	k.create(smallInstance())
	cache.freeze(t)
	for step := 0; step < 8; step++ {
		k.reconcile()
		k.now = k.now.Add(time.Minute)
	}
	if n := len(k.pods()); n != 3 {
		t.Fatalf("%d Pods for 3 replicas", n)
	}
}

func TestReconcileRestoresTheLabelsTheCacheSelects(t *testing.T) {
	k, _ := cachedCluster(t)
	k.create(smallInstance())
	k.reconcile()
	ctx := context.Background()
	name := PDBName(k.instance(), v1alpha2.RoleSearch, "zone-a")
	var pdb policyv1.PodDisruptionBudget
	if err := k.c.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, &pdb); err != nil {
		t.Fatal(err)
	}
	pdb.Labels = nil
	if err := k.c.Update(ctx, &pdb); err != nil {
		t.Fatal(err)
	}
	cmName := ConfigMapName(k.instance(), v1alpha2.RoleSearch, k.instance().Status.PoolStatus(v1alpha2.RoleSearch).Revision)
	var cm corev1.ConfigMap
	if err := k.c.Get(ctx, client.ObjectKey{Namespace: "default", Name: cmName}, &cm); err != nil {
		t.Fatal(err)
	}
	cm.Labels = nil
	if err := k.c.Update(ctx, &cm); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	if err := k.c.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, &pdb); err != nil || pdb.Labels[LabelUID] == "" {
		t.Fatalf("PDB labels not restored: %v %v", pdb.Labels, err)
	}
	if err := k.c.Get(ctx, client.ObjectKey{Namespace: "default", Name: cmName}, &cm); err != nil || cm.Labels[LabelUID] == "" {
		t.Fatalf("ConfigMap labels not restored: %v %v", cm.Labels, err)
	}
}

func TestReconcileRefusesAForeignObjectTheCacheCannotSee(t *testing.T) {
	k, _ := cachedCluster(t)
	i := smallInstance()
	// Someone else's Service, without the operator's label, holds the name.
	if err := k.c.Create(context.Background(), &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "demo-ingest", Namespace: "default"},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Port: 80}}}}); err != nil {
		t.Fatal(err)
	}
	k.create(i)
	_, err := k.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: k.key})
	if err == nil || !strings.Contains(err.Error(), "not owned by this instance") {
		t.Fatalf("reconcile: %v; want a refusal of the foreign Service", err)

	}
}

func TestReconcileNoticesAReplacedSecretWithinTheRecheck(t *testing.T) {
	k := readyInstance(t)
	revision := k.instance().Status.Revision
	ctx := context.Background()
	if err := k.c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	k.secret("s3", true, map[string]string{"access-key-id": "c", "secret-access-key": "d"})
	k.reconcile()
	if k.instance().Status.Revision != revision {
		t.Fatal("re-read the Secrets before the recheck")
	}
	k.now = k.now.Add(recheckEvery + time.Second)
	k.reconcile()
	if k.instance().Status.Revision == revision {
		t.Fatal("the replaced Secret did not change the revision after the recheck")
	}
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionProgressing); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("no roll onto the new Secret: %+v", c)
	}
}

func TestReconcileReReadsSecretsOnASpecChange(t *testing.T) {
	k := readyInstance(t)
	k.secret("s3-new", true, map[string]string{"access-key-id": "c", "secret-access-key": "d"})
	revision := k.instance().Status.Revision
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.Store.S3.CredentialsSecretRef.Name = "s3-new" })
	k.reconcile()
	got := k.instance()
	if got.Status.Revision == revision {
		t.Fatal("a new credentials Secret name did not change the revision")
	}
	var secret corev1.Secret
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "s3-new"}, &secret); err != nil {
		t.Fatal(err)
	}
	if got.Status.CredentialsUID != string(secret.UID) {
		t.Fatalf("credentials UID %s; want the new Secret's %s", got.Status.CredentialsUID, secret.UID)
	}
}
