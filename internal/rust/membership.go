package rust

import (
	"context"
	"fmt"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// NodeAccountName is the ServiceAccount node Pods run as with kubernetes
// membership: it may read the EndpointSlices of the peer Service.
func NodeAccountName(instance *v1alpha2.OpenSearchServerless) string {
	return instance.Name + "-node"
}

// NodeAccess is the ServiceAccount, Role and RoleBinding the kubernetes
// membership provider reads EndpointSlices with, or nil without it. The
// Role grants only reads of EndpointSlices in the instance namespace.
func NodeAccess(instance *v1alpha2.OpenSearchServerless) []client.Object {
	if instance.Spec.Membership != v1alpha2.MembershipKubernetes {
		return nil
	}
	name := NodeAccountName(instance)
	return []client.Object{
		&corev1.ServiceAccount{ObjectMeta: objectMeta(instance, name, nil)},
		&rbacv1.Role{ObjectMeta: objectMeta(instance, name, nil), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, Verbs: []string{"get", "list", "watch"}}}},
		&rbacv1.RoleBinding{ObjectMeta: objectMeta(instance, name, nil),
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: instance.Namespace}}},
	}
}

// ensureNodeAccess makes sure the node's membership access exists, every
// pass: a deleted ServiceAccount would stop every Pod create, and a deleted
// Role every node boot. Membership cannot change, so the objects are never
// updated or pruned; the owner reference removes them with the instance. An
// existing object must be this instance's and grant what NodeAccess grants.
func (r *Reconciler) ensureNodeAccess(ctx context.Context, instance *v1alpha2.OpenSearchServerless) error {
	objects := NodeAccess(instance)
	if len(objects) == 0 {
		return nil
	}
	now, fresh := r.Now(), false
	r.memo.with(instance, func(im *instanceMemo) { fresh = now.Before(im.accessAt.Add(recheckEvery)) })
	if fresh {
		return nil
	}
	for _, want := range objects {
		have := want.DeepCopyObject().(client.Object)
		err := r.Direct.Get(ctx, client.ObjectKeyFromObject(want), have)
		if apierrors.IsNotFound(err) {
			if err := ignoreExists(r.Create(ctx, want)); err != nil {
				return fmt.Errorf("create %T %s: %w", want, want.GetName(), err)
			}
			continue
		}
		if err != nil {
			return err
		}
		if !ownedBy(have, want) || !sameGrant(have, want) {
			return fmt.Errorf("%T %s exists and is not this instance's", want, want.GetName())
		}
	}
	r.memo.with(instance, func(im *instanceMemo) { im.accessAt = now })
	return nil
}

// sameGrant compares what a Role or RoleBinding grants.
func sameGrant(have, want client.Object) bool {
	switch w := want.(type) {
	case *rbacv1.Role:
		return reflect.DeepEqual(have.(*rbacv1.Role).Rules, w.Rules)
	case *rbacv1.RoleBinding:
		h := have.(*rbacv1.RoleBinding)
		return h.RoleRef == w.RoleRef && reflect.DeepEqual(h.Subjects, w.Subjects)
	}
	return true
}
