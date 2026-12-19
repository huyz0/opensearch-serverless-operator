package rust

import (
	"context"
	"fmt"
	"strings"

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
		if theirs.Endpoint != mine.Endpoint || theirs.Bucket != mine.Bucket {
			continue
		}
		if overlaps(prefix, claimedPrefix(other)) && older(other, instance) {
			return fmt.Errorf("store.s3.prefix: %q overlaps %q, which instance %s already uses in bucket %s", prefix, claimedPrefix(other), other.Name, mine.Bucket)
		}
	}
	return nil
}

// storeConflict reports an older instance of the namespace on the same
// data, read from the cache at no API request.
func (r *Reconciler) storeConflict(ctx context.Context, instance *v1alpha2.OpenSearchServerless) (conflict, err error) {
	var list v1alpha2.OpenSearchServerlessList
	if err := r.List(ctx, &list, client.InNamespace(instance.Namespace)); err != nil {
		return nil, err
	}
	return prefixConflict(instance, list.Items), nil
}
