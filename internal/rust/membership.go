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

// ensureNodeAccess makes sure the node's membership access exists and
// grants what NodeAccess grants, once recheckEvery has passed since the last
// check and after a failed Pod create: a deleted ServiceAccount would stop
// every Pod create, and a deleted or edited Role every node boot. An edited
// grant is put back. Membership cannot change, so the objects are never
// pruned; the owner reference removes them with the instance. An object of
// the same name that is not this instance's is refused.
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
		kind := kindOf(want)
		if apierrors.IsNotFound(err) {
			if err := ignoreExists(r.Create(ctx, want)); err != nil {
				return fmt.Errorf("create %s %s: %w", kind, want.GetName(), err)
			}
			continue
		}
		if err != nil {
			return err
		}
		if !ownedBy(have, want) {
			return fmt.Errorf("%s %s exists and is not this instance's", kind, want.GetName())
		}
		if err := r.restoreGrant(ctx, have, want); err != nil {
			return fmt.Errorf("restore %s %s: %w", kind, want.GetName(), err)
		}
	}
	r.memo.with(instance, func(im *instanceMemo) { im.accessAt = now })
	return nil
}

// restoreGrant puts back what an owned Role or RoleBinding grants when
// someone edited it. A RoleBinding's roleRef cannot change in place, so a
// binding to another Role is deleted and created again; until the create
// lands, a node that lists EndpointSlices gets 403 and retries. If the name
// is taken again before the create, the error requeues the pass rather than
// trusting a binding nobody checked.
func (r *Reconciler) restoreGrant(ctx context.Context, have, want client.Object) error {
	switch w := want.(type) {
	case *rbacv1.Role:
		h := have.(*rbacv1.Role)
		if reflect.DeepEqual(h.Rules, w.Rules) {
			return nil
		}
		h.Rules = w.Rules
		return r.Update(ctx, h)
	case *rbacv1.RoleBinding:
		h := have.(*rbacv1.RoleBinding)
		if h.RoleRef != w.RoleRef {
			uid := h.UID
			if err := r.Delete(ctx, h, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
			return r.Create(ctx, w)
		}
		if reflect.DeepEqual(h.Subjects, w.Subjects) {
			return nil
		}
		h.Subjects = w.Subjects
		return r.Update(ctx, h)
	}
	return nil
}

// kindOf names a membership access object's kind for messages.
func kindOf(obj client.Object) string {
	switch obj.(type) {
	case *corev1.ServiceAccount:
		return "ServiceAccount"
	case *rbacv1.Role:
		return "Role"
	case *rbacv1.RoleBinding:
		return "RoleBinding"
	}
	return "object"
}
