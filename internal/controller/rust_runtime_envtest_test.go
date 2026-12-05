//go:build envtest

package controller

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha1"
)

func TestRustDefaultAndJavaContinuityOnAPIServer(t *testing.T) {
	environment := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "generated-dev")}, ErrorIfCRDPathMissing: true}
	environment.ControlPlane.GetAPIServer().Configure().Set("advertise-address", "127.0.0.1")
	config, err := environment.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := environment.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kube, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	core, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rust := rustInstanceForTest()
	java := rust.DeepCopy()
	store := rust.Status.PrimaryStore
	for _, obj := range []*v1alpha1.OpenSearchServerless{rust, java} {
		obj.UID = ""
		obj.Status = v1alpha1.OpenSearchServerlessStatus{}
	}
	mixed := rust.DeepCopy()
	mixed.Name = "invalid-rust-credentials"
	mixed.Spec.Storage.Credentials.KeystoreSecretRef = &v1alpha1.LocalReference{Name: "java-keystore"}
	if err := kube.Create(ctx, mixed, client.DryRunAll); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "select only an S3 Secret reference for S3Secret") {
		t.Fatalf("API server did not reject mixed Rust credentials with the Rust-specific message: %v", err)
	}
	java.Name = "legacy-java"
	java.Spec.Storage.Credentials = nil
	for _, obj := range []*v1alpha1.OpenSearchServerless{rust, java} {
		if err := kube.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		updated := obj.DeepCopy()
		if obj.Spec.Engine() == v1alpha1.RuntimeRust {
			updated.Spec.RuntimeEngine = "Java"
			updated.Spec.Storage.Credentials = nil
		} else {
			updated.Spec.Storage.Credentials = rust.Spec.Storage.Credentials.DeepCopy()
		}
		if err := kube.Update(ctx, updated); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "runtime engine cannot change") {
			t.Errorf("API server did not reject an engine switch for %s: %v", obj.Name, err)
		}
	}
	if rust.Spec.Engine() != v1alpha1.RuntimeRust || java.Spec.Engine() != "Java" {
		t.Fatal("default engine selection does not preserve legacy Java")
	}
	if _, err := core.CoreV1().ServiceAccounts(rust.Namespace).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: rust.Spec.ServiceAccountName}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	rust.Status.PrimaryStore = store
	pod, err := renderGatedPod(rust, newRustTestIntent("search"), nil, "", "")
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := core.CoreV1().Pods(rust.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := validateAdmittedGatedPod(pod, admitted); err != nil {
		t.Fatalf("API server defaulting broke the Rust launch contract: %v", err)
	}

	// Exercise normal reconciliation and release on a separate new instance.
	// envtest provides a real API server but does not run kubelet or schedule.
	live := rustInstanceForTest()
	live.Name, live.UID = "reconciled-rust", ""
	live.Status = v1alpha1.OpenSearchServerlessStatus{}
	if err := kube.Create(ctx, live); err != nil {
		t.Fatal(err)
	}
	immutable := true
	if _, err := core.CoreV1().Secrets(live.Namespace).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "rust-s3"}, Immutable: &immutable,
		Data: map[string][]byte{rustAccessKey: []byte("fixture-key"), rustSecretKey: []byte("fixture-secret")},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	reconciler := &InstanceReconciler{Client: kube, Core: core.CoreV1(), Policy: core.PolicyV1(),
		DevelopmentRustImage: live.Spec.Image, DevelopmentGatedPods: true, DevelopmentReleaseGates: true,
		DevelopmentPendingTimeout: time.Minute, DevelopmentReleaseWindow: 10 * time.Minute, DevelopmentReleaseLimit: 4}
	key := types.NamespacedName{Namespace: live.Namespace, Name: live.Name}
	for attempt := 0; attempt < 25; attempt++ {
		if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("Rust reconcile attempt %d: %v", attempt, err)
		}
		// envtest has no disruption-budget controller. Record its usual
		// generation acknowledgment without fabricating any healthy Pods.
		budgets := core.PolicyV1().PodDisruptionBudgets(live.Namespace)
		observed, err := budgets.List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for i := range observed.Items {
			budget := &observed.Items[i]
			if owner := metav1.GetControllerOf(budget); owner != nil && owner.UID == live.UID &&
				budget.Status.ObservedGeneration != budget.Generation {
				budget.Status.ObservedGeneration = budget.Generation
				if _, err := budgets.UpdateStatus(ctx, budget, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		list, err := core.CoreV1().Pods(live.Namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "serverless.opensearch.org/instance-uid=" + string(live.UID),
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range list.Items {
			if !hasPlacementGate(&item) {
				if item.Spec.Containers[0].Command[0] != rustBinary {
					t.Fatal("operator released a non-Rust launcher")
				}
				for _, suffix := range []string{"-index", "-search"} {
					if _, err := core.CoreV1().Services(live.Namespace).Get(ctx, live.Name+suffix, metav1.GetOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				return
			}
		}
	}
	t.Fatal("operator never released the Rust placement gate")
}
