package rust

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CacheOptions is the manager cache for one watched namespace. The kinds
// the operator owns are cached only when they carry its instance label,
// which every read of them selects on too, so other workloads' Pods,
// ConfigMaps and Services in the namespace cost the operator no memory and
// wake no pass.
func CacheOptions(namespace string) cache.Options {
	ours := cache.ByObject{Label: instanceLabelled}
	return cache.Options{
		DefaultNamespaces: map[string]cache.Config{namespace: {}},
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}:                   ours,
			&corev1.ConfigMap{}:             ours,
			&corev1.Service{}:               ours,
			&policyv1.PodDisruptionBudget{}: ours,
			&networkingv1.NetworkPolicy{}:   ours,
			&corev1.PersistentVolumeClaim{}: ours,
		},
	}
}

// instanceLabelled selects objects that carry the instance UID label.
var instanceLabelled = func() labels.Selector {
	req, err := labels.NewRequirement(LabelUID, selection.Exists, nil)
	if err != nil {
		panic(err)
	}
	return labels.NewSelector().Add(*req)
}()
