//go:build envtest

package rust

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

func TestReconcileRecordsThePrefixAndAdoptsADeletedInstancesData(t *testing.T) {
	k := readyInstance(t)
	first := k.instance()
	old := string(first.UID) + "/"
	if first.Status.Store == nil || first.Status.Store.Prefix != old {
		t.Fatalf("status.store %+v, want the UID prefix", first.Status.Store)
	}
	// A second instance on the same data, created while the first runs,
	// is refused and gets nothing.
	second := smallInstance()
	second.Name = "again"
	second.Spec.Store.S3.Prefix = old
	k.create(second)
	k.reconcile()
	c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady)
	if c == nil || c.Reason != "PrefixInUse" || !strings.Contains(c.Message, "instance demo already uses") {
		t.Fatalf("condition %+v", c)
	}
	for _, p := range k.pods() {
		if p.Labels[LabelInstance] == "again" {
			t.Fatal("created a Pod on data another instance runs")
		}
	}
	// Once the first is gone, the second waits for its Pods to stop (the
	// test API server has no garbage collector, so they stay until removed),
	// then runs on its data.
	if err := k.c.Delete(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	c = meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady)
	if c == nil || c.Reason != "PrefixInUse" || !strings.Contains(c.Message, "is still stopping") {
		t.Fatalf("adopted while the old Pods run: %+v", c)
	}
	for _, p := range k.pods() {
		if p.Labels[LabelInstance] == "demo" {
			if err := k.c.Delete(context.Background(), &p, client.GracePeriodSeconds(0)); err != nil {
				t.Fatal(err)
			}
		}
	}
	k.reconcile()
	got := k.instance()
	if got.Status.Store == nil || got.Status.Store.Prefix != old {
		t.Fatalf("status.store %+v", got.Status.Store)
	}
	for _, role := range got.Spec.Roles() {
		if base := fileSettings(t, NodeConfig(got, role))["serverless.node.base"]; base != old {
			t.Fatalf("%s runs on %q, not the old prefix", role, base)
		}
	}
}

func TestReconcileRefusesAPrefixSetLaterToOtherDataUntilItIsRemoved(t *testing.T) {
	k := readyInstance(t)
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.Store.S3.Prefix = "someone-else/" })
	k.reconcile()
	c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady)
	if c == nil || c.Reason != "InvalidSpec" || !strings.Contains(c.Message, "already uses") {
		t.Fatalf("condition %+v", c)
	}
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.Store.S3.Prefix = "" })
	k.reconcile()
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("not Ready again after removing the prefix: %+v", c)
	}
}

func (k *cluster) policy() (*networkingv1.NetworkPolicy, error) {
	var p networkingv1.NetworkPolicy
	err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "demo-nodes"}, &p)
	return &p, err
}

func TestReconcileKeepsTheNetworkPolicyOnlyWhileAsked(t *testing.T) {
	k := readyInstance(t)
	if _, err := k.policy(); err == nil {
		t.Fatal("a policy without networkPolicy")
	}
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.NetworkPolicy = &v1alpha2.NetworkPolicy{} })
	k.reconcile()
	p, err := k.policy()
	if err != nil || len(p.Spec.Ingress) != 3 || !metav1.IsControlledBy(p, k.instance()) {
		t.Fatalf("policy %+v: %v", p, err)
	}
	// An edited policy is put back.
	p.Spec.Ingress = nil
	if err := k.c.Update(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	if p, _ = k.policy(); len(p.Spec.Ingress) != 3 {
		t.Fatalf("edited policy kept: %+v", p.Spec)
	}
	if n := len(k.pods()); n != 3 {
		t.Fatalf("the policy changed the Pods: %d", n)
	}
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.NetworkPolicy = nil })
	k.reconcile()
	if _, err := k.policy(); err == nil {
		t.Fatal("policy kept after networkPolicy was removed")
	}
}

func TestReconcileSendsSettingsToAPodWhenPlainHTTPIsOffTheServices(t *testing.T) {
	k := newCluster(t)
	i := smallInstance()
	i.Spec.Edge = &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, SecretRef: v1alpha2.LocalReference{Name: "tls"}, PlainHTTP: v1alpha2.PlainHTTPPodOnly}}
	i.Spec.ClusterSettings = map[string]apiextensionsv1.JSON{"a.b": {Raw: []byte(`1`)}}
	k.create(i)
	for step := 0; step < 3; step++ {
		k.reconcile()
	}
	k.readyAll(k.now.Add(-time.Minute))
	for n, p := range k.pods() {
		p.Status.PodIP = fmt.Sprintf("10.1.0.%d", n+1)
		if err := k.c.Status().Update(context.Background(), &p); err != nil {
			t.Fatal(err)
		}
	}
	k.reconcile()
	if len(k.settings.urls) != 1 {
		t.Fatalf("settings PUTs: %v", k.settings.urls)
	}
	if url := k.settings.urls[0]; !strings.HasPrefix(url, "http://10.1.0.") || !strings.HasSuffix(url, ":9200") {
		t.Fatalf("settings PUT went to %q, not a Pod", url)
	}
	var svc corev1.Service
	if err := k.c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "demo-ingest"}, &svc); err != nil {
		t.Fatal(err)
	}
	for _, port := range svc.Spec.Ports {
		if port.Port == httpPort {
			t.Fatalf("9200 still on the Service: %+v", svc.Spec.Ports)
		}
	}
}
