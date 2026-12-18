package rust

import (
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CacheOptions is the manager cache for one watched namespace. The kinds
// the operator owns are cached only when they carry its name label, so
// other workloads' Pods, ConfigMaps and Services in the namespace cost the
// operator no memory and wake no pass.
func CacheOptions(namespace string) cache.Options {
	ours := cache.ByObject{Label: labels.SelectorFromSet(labels.Set{LabelName: nodeName})}
	return cache.Options{
		DefaultNamespaces: map[string]cache.Config{namespace: {}},
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}:                   ours,
			&corev1.ConfigMap{}:             ours,
			&corev1.Service{}:               ours,
			&policyv1.PodDisruptionBudget{}: ours,
		},
	}
}
