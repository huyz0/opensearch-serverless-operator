package rust

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// claimedPrefix is the prefix an instance uses: the one it recorded, or the
// one it will use on its first pass.
func claimedPrefix(instance *v1alpha2.OpenSearchServerless) string {
	if store := instance.Status.Store; store != nil && store.Prefix != "" {
		return store.Prefix
	}
	return StorePrefix(instance)
}

// overlaps reports whether two prefixes share keys: equal, or one inside the
// other.
func overlaps(a, b string) bool {
	return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
}

// sameEndpoint compares endpoints as the node uses them, a trailing slash
// aside.
func sameEndpoint(a, b string) bool {
	return strings.TrimSuffix(a, "/") == strings.TrimSuffix(b, "/")
}

// older says which of two instances claiming the same data keeps it, the
// same whichever is reconciled first: one already running on it (it has
// recorded its prefix), then the older, then the lower UID. Creation times
// have one-second resolution, so they alone do not decide.
func older(a, b *v1alpha2.OpenSearchServerless) bool {
	if ra, rb := a.Status.Store != nil, b.Status.Store != nil; ra != rb {
		return ra
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.UID < b.UID
}

// prefixConflict names an older instance of the namespace that uses the same
// bucket and an overlapping prefix: two fleets on one prefix would write the
// same shards. Instances in other namespaces or clusters are not visible.
func prefixConflict(instance *v1alpha2.OpenSearchServerless, others []v1alpha2.OpenSearchServerless) error {
	mine := instance.Spec.Store.S3
	prefix := StorePrefix(instance)
	for i := range others {
		other := &others[i]
		if other.UID == instance.UID || other.DeletionTimestamp != nil {
			continue
		}
		theirs := other.Spec.Store.S3
		if !sameEndpoint(theirs.Endpoint, mine.Endpoint) || theirs.Bucket != mine.Bucket {
			continue
		}
		if overlaps(prefix, claimedPrefix(other)) && older(other, instance) {
			return fmt.Errorf("store.s3.prefix: %q overlaps %q, which instance %s already uses in bucket %s", prefix, claimedPrefix(other), other.Name, mine.Bucket)
		}
	}
	return nil
}

// storeConflict reports another instance of the namespace on the same data,
// or, for an instance that names a prefix and has not started, Pods of a
// deleted instance still stopping: until they are gone they may still write
// to the prefix this one is about to adopt. Both come from the cache, at no
// API request.
func (r *Reconciler) storeConflict(ctx context.Context, instance *v1alpha2.OpenSearchServerless) (conflict, err error) {
	var list v1alpha2.OpenSearchServerlessList
	if err := r.List(ctx, &list, client.InNamespace(instance.Namespace)); err != nil {
		return nil, err
	}
	if conflict := prefixConflict(instance, list.Items); conflict != nil {
		return conflict, nil
	}
	if instance.Spec.Store.S3.Prefix == "" || instance.Status.Store != nil {
		return nil, nil
	}
	live := map[string]bool{string(instance.UID): true}
	for i := range list.Items {
		if list.Items[i].DeletionTimestamp == nil {
			live[string(list.Items[i].UID)] = true
		}
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(instance.Namespace), client.HasLabels{LabelUID}); err != nil {
		return nil, err
	}
	for i := range pods.Items {
		if owner := pods.Items[i].Labels[LabelUID]; !live[owner] {
			return fmt.Errorf("store.s3.prefix: Pod %s of deleted instance %s is still stopping; waiting for it before using %q", pods.Items[i].Name, owner, instance.Spec.Store.S3.Prefix), nil
		}
	}
	return nil, nil
}
