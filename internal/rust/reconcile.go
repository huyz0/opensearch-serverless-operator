package rust

import (
	"context"
	"fmt"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// Condition types, and the requeue periods while work is in flight and once
// settled.
const (
	ConditionReady       = "Ready"
	ConditionProgressing = "Progressing"
	ConditionDegraded    = "Degraded"
	progressRequeue      = 5 * time.Second
	steadyRequeue        = 5 * time.Minute
)

// Reconciler runs v1alpha2 instances.
type Reconciler struct {
	client.Client
	// Settings persists spec.clusterSettings; SetupWithManager defaults it.
	Settings settingsClient
	// Node drains nodes and reads health in storage mode EBS;
	// SetupWithManager defaults it.
	Node nodeClient
	// memo is what passes remember per instance.
	memo memo
	// Direct reads around the cache: Secrets, so the operator needs get on
	// Secrets and never list or watch; the Pods a pass plans a Pod change
	// from; an object a create found already there, which the label-filtered
	// cache may not hold; and the membership ServiceAccount, Role and
	// RoleBinding, which are not cached.
	Direct client.Reader
	// Now is the clock; tests replace it.
	Now func() time.Time
	// Workers is how many instances are reconciled at once; 0 means 1.
	Workers int
	// Recorder records the instance's events; SetupWithManager defaults it.
	Recorder record.EventRecorder
	// OperatorPodLabels select the operator's Pods in an instance's
	// NetworkPolicy, so its settings PUT gets through; empty means
	// DefaultOperatorPodLabels.
	OperatorPodLabels map[string]string
	// OperatorNamespace is the operator's own namespace; when an instance
	// is in another, its NetworkPolicy selects the operator there.
	OperatorNamespace string
}

// SetupWithManager registers the reconciler and the objects it owns.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Now == nil {
		r.Now = time.Now
	}
	if r.Direct == nil {
		r.Direct = mgr.GetAPIReader()
	}
	if r.Settings == nil {
		r.Settings = HTTPSettings{}
	}
	if r.Node == nil {
		r.Node = HTTPNode{}
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorderFor("oss-operator")
	}
	workers := r.Workers
	if workers < 1 {
		workers = 1
	}
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers}).
		For(&v1alpha2.OpenSearchServerless{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Owns(&networkingv1.NetworkPolicy{}).
		Complete(r)
}

// Reconcile brings one instance one step closer to its spec.
func (r *Reconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	var instance v1alpha2.OpenSearchServerless
	if err := r.Get(ctx, request.NamespacedName, &instance); err != nil {
		if apierrors.IsNotFound(err) {
			r.memo.forget(request.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if instance.DeletionTimestamp != nil {
		r.memo.forget(request.NamespacedName)
		// Owner references remove every object; the bucket is never touched.
		return ctrl.Result{}, nil
	}
	before := instance.Status.DeepCopy()
	result, err := r.reconcile(ctx, &instance)
	instance.Status.ObservedGeneration = instance.Generation
	if !statusEqual(before, &instance.Status) {
		if serr := r.Status().Update(ctx, &instance); serr != nil {
			if apierrors.IsConflict(serr) {
				return ctrl.Result{Requeue: true}, nil
			}
			return ctrl.Result{}, serr
		}
		// Only a saved change is news: a pass whose status write failed
		// sees the same change again.
		r.announce(&instance, before)
	}
	return result, err
}

func (r *Reconciler) reconcile(ctx context.Context, instance *v1alpha2.OpenSearchServerless) (ctrl.Result, error) {
	if err := Validate(instance); err != nil {
		r.setStalled(instance, "InvalidSpec", err.Error())
		return ctrl.Result{}, nil
	}
	conflict, err := r.storeConflict(ctx, instance)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflict != nil {
		// The other instance or its Pods may go away; look again soon.
		r.setStalled(instance, "PrefixInUse", conflict.Error())
		return ctrl.Result{RequeueAfter: settingsRetry}, nil
	}
	instance.Status.Store = &v1alpha2.StoreStatus{Prefix: StorePrefix(instance)}
	credentials, admin, readNow, err := r.pinnedSecrets(ctx, instance)
	if err != nil {
		r.setStalled(instance, "CredentialsUnavailable", err.Error())
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}
	instance.Status.CredentialsUID = credentials
	revisions := PoolRevisions(instance, pins(credentials, admin))
	instance.Status.Revision = revisions.Combined()

	for _, role := range instance.Spec.Roles() {
		if err := r.ensureConfigMap(ctx, ConfigMap(instance, role, revisions[role])); err != nil {
			return ctrl.Result{}, err
		}
	}
	for _, service := range Services(instance) {
		if err := r.applyService(ctx, service); err != nil {
			return ctrl.Result{}, err
		}
	}
	for _, pdb := range PDBs(instance) {
		if err := r.applyPDB(ctx, pdb); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.pruneServicesAndPDBs(ctx, instance); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.applyNetworkPolicy(ctx, instance); err != nil {
		return ctrl.Result{}, err
	}
	// Before any Pod and before the membership settings are persisted: a
	// node told to use the kubernetes provider without access refuses to boot.
	if err := r.ensureNodeAccess(ctx, instance); err != nil {
		return ctrl.Result{}, err
	}

	// Plan from the cache; a pass that would change a Pod plans again from
	// a direct read and makes the change that one calls for, so a cache
	// however far behind never creates or deletes a Pod by itself.
	pods, err := r.listPods(ctx, r.Client, instance)
	if err != nil {
		return ctrl.Result{}, err
	}
	now := r.Now()
	groups := Groups(instance, pods)
	action, err := r.plan(ctx, instance, groups, revisions, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	if action.Kind == ActionCreate || action.Kind == ActionDelete || action.Kind == ActionEvacuate || action.Kind == ActionReplaceDisk {
		if pods, err = r.listPods(ctx, r.Direct, instance); err != nil {
			return ctrl.Result{}, err
		}
		groups = Groups(instance, pods)
		if action, err = r.plan(ctx, instance, groups, revisions, now); err != nil {
			return ctrl.Result{}, err
		}
	}
	if action.Kind == ActionCreate && !readNow {
		// A new Pod reads the pinned Secrets by name: unless this pass read
		// them, make sure they are still the ones the revision is from.
		fresh, freshAdmin, err := r.readPinnedSecrets(ctx, instance)
		if err != nil {
			r.forgetPins(instance)
			r.setStalled(instance, "CredentialsUnavailable", err.Error())
			return ctrl.Result{RequeueAfter: time.Minute}, nil
		}
		if pins(fresh, freshAdmin) != pins(credentials, admin) {
			r.forgetPins(instance)
			return ctrl.Result{Requeue: true}, nil
		}
	}
	r.recordStatus(instance, groups, revisions, action, now)
	if err := r.collectConfigMaps(ctx, instance, revisions, pods); err != nil {
		return ctrl.Result{}, err
	}

	// Pod changes go first; settings are applied on passes that change no
	// Pod, so a slow node never delays a create or delete.
	var settingsAfter time.Duration
	if action.Kind != ActionCreate && action.Kind != ActionDelete {
		after, err := r.applyClusterSettings(ctx, instance, pods, admin)
		if err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{Requeue: true}, nil
			}
			return ctrl.Result{}, err
		}
		settingsAfter = after
		// Claims change on passes that change no Pod by the plan.
		if err := r.releaseStranded(ctx, instance, pods, now); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.collectClaims(ctx, instance, pods); err != nil {
			return ctrl.Result{}, err
		}
		if instance.Spec.EBS() {
			if err := r.collectLocalCopies(ctx, instance, pods); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	r.storageCondition(instance, pods)
	if instance.Spec.EBS() {
		handled, result, err := r.ebsAct(ctx, instance, pods, &action, admin)
		if handled || err != nil {
			r.recordStatus(instance, groups, revisions, action, now)
			return result, err
		}
	}
	logger := log.FromContext(ctx)
	switch action.Kind {
	case ActionCreate:
		var pod *corev1.Pod
		var result ctrl.Result
		var err error
		if instance.Spec.EBS() {
			pod, result, err = r.ebsPodToCreate(ctx, instance, action, revisions[action.Role])
		} else {
			pod, result, err = r.podToCreate(ctx, instance, groups, action, revisions[action.Role])
		}
		if pod == nil {
			return result, err
		}
		if err := r.Create(ctx, pod); err != nil {
			// A ServiceAccount the Pod needs may be gone: check it again on
			// the next pass rather than after recheckEvery.
			r.forgetPins(instance)
			return ctrl.Result{}, fmt.Errorf("create %s Pod in %s: %w", action.Role, action.Zone, err)
		}
		logger.Info("created node Pod", "pod", pod.Name, "role", action.Role, "zone", action.Zone, "reason", action.Reason)
		r.event(instance, corev1.EventTypeNormal, "CreatedPod", fmt.Sprintf("created %s Pod %s in %s (%s)", action.Role, pod.Name, action.Zone, action.Reason))
		return ctrl.Result{RequeueAfter: progressRequeue}, nil
	case ActionDelete:
		victim := action.Pod
		uid := victim.UID
		err := r.Delete(ctx, victim, client.Preconditions{UID: &uid})
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: progressRequeue}, nil
		}
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("delete Pod %s: %w", victim.Name, err)
		}
		logger.Info("deleted node Pod", "pod", victim.Name, "role", action.Role, "zone", action.Zone, "reason", action.Reason)
		r.event(instance, corev1.EventTypeNormal, "DeletedPod", fmt.Sprintf("deleted %s Pod %s in %s (%s)", action.Role, victim.Name, action.Zone, action.Reason))
		return ctrl.Result{RequeueAfter: progressRequeue}, nil
	case ActionWait:
		return ctrl.Result{RequeueAfter: progressRequeue}, nil
	}
	if settingsAfter > 0 {
		return ctrl.Result{RequeueAfter: settingsAfter}, nil
	}
	return ctrl.Result{RequeueAfter: steadyRequeue}, nil
}

// adminCredentials are the security admin's, read from its pinned Secret.
type adminCredentials struct{ uid, user, password string }

// pinnedSecrets checks the Secrets the Pods read at start, the S3 credentials
// and, with security on, the admin's, and returns their UIDs. Both must be
// immutable: the UIDs are part of the revision, so a replaced Secret rolls
// the Pods, and an edited one could not.
// It also reports whether it read them in this call rather than recalling
// them from a read less than recheckEvery ago.
func (r *Reconciler) pinnedSecrets(ctx context.Context, instance *v1alpha2.OpenSearchServerless) (string, *adminCredentials, bool, error) {
	var cached *pinned
	now := r.Now()
	r.memo.with(instance, func(im *instanceMemo) {
		if im.secrets != nil && im.secretsGeneration == instance.Generation && now.Before(im.secretsAt.Add(recheckEvery)) {
			cached = im.secrets
		}
	})
	if cached != nil {
		return cached.credentials, cached.admin, false, nil
	}
	credentials, admin, err := r.readPinnedSecrets(ctx, instance)
	if err == nil {
		r.memo.with(instance, func(im *instanceMemo) {
			im.secrets, im.secretsAt, im.secretsGeneration = &pinned{credentials: credentials, admin: admin}, now, instance.Generation
		})
	}
	return credentials, admin, true, err
}

// readPinnedSecrets reads and checks the pinned Secrets.
func (r *Reconciler) readPinnedSecrets(ctx context.Context, instance *v1alpha2.OpenSearchServerless) (string, *adminCredentials, error) {
	s3, err := r.immutableSecret(ctx, instance.Namespace, "credentials", instance.Spec.Store.S3.CredentialsSecretRef.Name, "access-key-id", "secret-access-key")
	if err != nil {
		return "", nil, err
	}
	if instance.Spec.Security == nil {
		return string(s3.UID), nil, nil
	}
	admin, err := r.immutableSecret(ctx, instance.Namespace, "admin", instance.Spec.Security.AdminSecretRef.Name, "username", "password", "password-hash")
	if err != nil {
		return "", nil, err
	}
	checked := false
	r.memo.with(instance, func(im *instanceMemo) { checked = im.adminChecked == admin.UID })
	if !checked {
		// A password that does not match the hash would leave every new Pod
		// unready behind a 401 with nothing pointing at the Secret.
		if bcrypt.CompareHashAndPassword(admin.Data["password-hash"], admin.Data["password"]) != nil {
			return "", nil, fmt.Errorf("admin Secret %s: password does not match password-hash", admin.Name)
		}
		r.memo.with(instance, func(im *instanceMemo) { im.adminChecked = admin.UID })
	}
	return string(s3.UID), &adminCredentials{uid: string(admin.UID), user: string(admin.Data["username"]), password: string(admin.Data["password"])}, nil
}

func (r *Reconciler) immutableSecret(ctx context.Context, namespace, what, name string, keys ...string) (*corev1.Secret, error) {
	var secret corev1.Secret
	if err := r.Direct.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &secret); err != nil {
		return nil, fmt.Errorf("read %s Secret %s: %w", what, name, err)
	}
	if secret.Immutable == nil || !*secret.Immutable {
		return nil, fmt.Errorf("%s Secret %s must be immutable", what, name)
	}
	for _, key := range keys {
		if len(secret.Data[key]) == 0 {
			return nil, fmt.Errorf("%s Secret %s needs %s", what, name, key)
		}
	}
	return &secret, nil
}

// pins identifies the pinned Secrets a revision is computed from.
func pins(credentials string, admin *adminCredentials) string {
	if admin == nil {
		return credentials
	}
	return credentials + "," + admin.uid
}

// forgetPins makes the next pass re-read the pinned Secrets and the node's
// membership access.
func (r *Reconciler) forgetPins(instance *v1alpha2.OpenSearchServerless) {
	r.memo.with(instance, func(im *instanceMemo) { im.secrets, im.accessAt = nil, time.Time{} })
}

// listPods reads the instance's node Pods from reader: the cache, or the
// API server directly.
func (r *Reconciler) listPods(ctx context.Context, reader client.Reader, instance *v1alpha2.OpenSearchServerless) ([]*corev1.Pod, error) {
	var list corev1.PodList
	if err := reader.List(ctx, &list, client.InNamespace(instance.Namespace), client.MatchingLabels{LabelUID: string(instance.UID)}); err != nil {
		return nil, err
	}
	var pods []*corev1.Pod
	for i := range list.Items {
		pod := &list.Items[i]
		if owner := metav1.GetControllerOf(pod); owner != nil && owner.UID == instance.UID {
			pods = append(pods, pod)
		}
	}
	return pods, nil
}

func (r *Reconciler) ensureConfigMap(ctx context.Context, want *corev1.ConfigMap) error {
	var have corev1.ConfigMap
	err := r.Get(ctx, client.ObjectKeyFromObject(want), &have)
	if apierrors.IsNotFound(err) {
		if err = r.createOrRead(ctx, want, &have); err != nil || have.UID == "" {
			return err
		}
	} else if err != nil {
		return err
	}
	if !ownedBy(&have, want) || have.Data["opensearch.yml"] != want.Data["opensearch.yml"] {
		return fmt.Errorf("ConfigMap %s exists and is not this instance's rendered file", want.Name)
	}
	if labels, changed := withLabels(have.Labels, want.Labels); changed {
		// Without them the cache cannot see it; labels stay editable on an
		// immutable ConfigMap.
		have.Labels = labels
		return r.Update(ctx, &have)
	}
	return nil
}

// collectConfigMaps removes the instance's ConfigMaps of a revision their
// pool no longer has, once no Pod mounts them.
func (r *Reconciler) collectConfigMaps(ctx context.Context, instance *v1alpha2.OpenSearchServerless, revisions Revisions, pods []*corev1.Pod) error {
	used := map[string]bool{}
	for _, pod := range pods {
		for _, v := range pod.Spec.Volumes {
			if v.Name == "config" && v.ConfigMap != nil {
				used[v.ConfigMap.Name] = true
			}
		}
	}
	var list corev1.ConfigMapList
	if err := r.List(ctx, &list, client.InNamespace(instance.Namespace), client.MatchingLabels{LabelUID: string(instance.UID)}); err != nil {
		return err
	}
	for i := range list.Items {
		cm := &list.Items[i]
		if cm.Labels[LabelRevision] == revisions[cm.Labels[LabelRole]] || used[cm.Name] || !metav1.IsControlledBy(cm, instance) {
			continue
		}
		if err := r.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// pruneServicesAndPDBs removes the instance's Services and PDBs for roles and
// zones the spec no longer names.
func (r *Reconciler) pruneServicesAndPDBs(ctx context.Context, instance *v1alpha2.OpenSearchServerless) error {
	wanted := map[string]bool{}
	for _, s := range Services(instance) {
		wanted["svc/"+s.Name] = true
	}
	for _, p := range PDBs(instance) {
		wanted["pdb/"+p.Name] = true
	}
	owned := client.MatchingLabels{LabelUID: string(instance.UID)}
	var services corev1.ServiceList
	if err := r.List(ctx, &services, client.InNamespace(instance.Namespace), owned); err != nil {
		return err
	}
	for i := range services.Items {
		if s := &services.Items[i]; !wanted["svc/"+s.Name] && metav1.IsControlledBy(s, instance) {
			if err := r.Delete(ctx, s); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	var pdbs policyv1.PodDisruptionBudgetList
	if err := r.List(ctx, &pdbs, client.InNamespace(instance.Namespace), owned); err != nil {
		return err
	}
	for i := range pdbs.Items {
		if p := &pdbs.Items[i]; !wanted["pdb/"+p.Name] && metav1.IsControlledBy(p, instance) {
			if err := r.Delete(ctx, p); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}
	return nil
}

func (r *Reconciler) applyService(ctx context.Context, want *corev1.Service) error {
	var have corev1.Service
	err := r.Get(ctx, client.ObjectKeyFromObject(want), &have)
	if apierrors.IsNotFound(err) {
		if err = r.createOrRead(ctx, want, &have); err != nil || have.UID == "" {
			return err
		}
	} else if err != nil {
		return err
	}
	if !ownedBy(&have, want) {
		return fmt.Errorf("the Service %s exists and is not owned by this instance", want.Name)
	}
	changed := !equalStrings(have.Spec.Selector, want.Spec.Selector) || !equalPorts(have.Spec.Ports, want.Spec.Ports) ||
		have.Spec.PublishNotReadyAddresses != want.Spec.PublishNotReadyAddresses
	labels, relabel := withLabels(have.Labels, want.Labels)
	if !changed && !relabel {
		return nil
	}
	have.Spec.Selector, have.Spec.Ports, have.Spec.PublishNotReadyAddresses, have.Labels =
		want.Spec.Selector, want.Spec.Ports, want.Spec.PublishNotReadyAddresses, labels
	return r.Update(ctx, &have)
}

func (r *Reconciler) applyPDB(ctx context.Context, want *policyv1.PodDisruptionBudget) error {
	var have policyv1.PodDisruptionBudget
	err := r.Get(ctx, client.ObjectKeyFromObject(want), &have)
	if apierrors.IsNotFound(err) {
		if err = r.createOrRead(ctx, want, &have); err != nil || have.UID == "" {
			return err
		}
	} else if err != nil {
		return err
	}
	if !ownedBy(&have, want) {
		return fmt.Errorf("the PodDisruptionBudget %s exists and is not owned by this instance", want.Name)
	}
	labels, relabel := withLabels(have.Labels, want.Labels)
	if have.Spec.MinAvailable != nil && *have.Spec.MinAvailable == *want.Spec.MinAvailable &&
		have.Spec.Selector != nil && equalStrings(have.Spec.Selector.MatchLabels, want.Spec.Selector.MatchLabels) && !relabel {
		return nil
	}
	have.Spec.MinAvailable, have.Spec.Selector, have.Labels = want.Spec.MinAvailable, want.Spec.Selector, labels
	return r.Update(ctx, &have)
}

func ownedBy(have, want metav1.Object) bool {
	owner := metav1.GetControllerOf(have)
	return owner != nil && owner.UID == want.GetOwnerReferences()[0].UID
}

// withLabels is have with every label of want set to want's value, and
// whether that changed anything. Labels other tools add are kept, and so is
// a label the operator once set and no longer sets: it cannot tell the two
// apart.
func withLabels(have, want map[string]string) (map[string]string, bool) {
	changed := false
	for k, v := range want {
		if have[k] != v {
			changed = true
		}
	}
	if !changed {
		return have, false
	}
	out := make(map[string]string, len(have)+len(want))
	for k, v := range have {
		out[k] = v
	}
	for k, v := range want {
		out[k] = v
	}
	return out, true
}

func equalStrings(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func equalPorts(a, b []corev1.ServicePort) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Port != b[i].Port || a[i].TargetPort != b[i].TargetPort || a[i].Protocol != b[i].Protocol {
			return false
		}
	}
	return true
}

// recordStatus counts Pods per pool and zone and sets the conditions.
func (r *Reconciler) recordStatus(instance *v1alpha2.OpenSearchServerless, groups []Group, revisions Revisions, action Action, now time.Time) {
	pools := map[string]*v1alpha2.PoolStatus{}
	complete, degraded := true, ""
	for _, g := range groups {
		zs := v1alpha2.ZoneStatus{Name: g.Zone, Desired: g.Spec.Replicas}
		for _, pod := range g.live() {
			if _, ok := readySince(pod); ok {
				zs.Ready++
			}
			if pod.Labels[LabelRevision] == revisions[g.Role] {
				zs.Updated++
			}
		}
		if _, inSpec := instance.Spec.Pool(g.Role).Zone(g.Zone); !inSpec && len(g.live()) == 0 {
			continue
		}
		if zs.Ready < g.Spec.MinServing && degraded == "" {
			degraded = fmt.Sprintf("%s in %s has %d ready Pods, below its floor of %d", g.Role, g.Zone, zs.Ready, g.Spec.MinServing)
		}
		if zs.Ready < zs.Desired || zs.Updated < zs.Desired || int32(len(g.live())) != zs.Desired {
			complete = false
		}
		p := pools[g.Role]
		if p == nil {
			p = &v1alpha2.PoolStatus{Revision: revisions[g.Role]}
			pools[g.Role] = p
		}
		p.Desired += zs.Desired
		p.Ready += zs.Ready
		p.Updated += zs.Updated
		p.Zones = append(p.Zones, zs)
	}
	for _, p := range pools {
		p.Summary = fmt.Sprintf("%d/%d", p.Ready, p.Desired)
	}
	instance.Status.Ingest = pools[v1alpha2.RoleIngest]
	instance.Status.Search = pools[v1alpha2.RoleSearch]
	if degraded != "" {
		r.setCondition(instance, ConditionDegraded, metav1.ConditionTrue, "BelowFloor", degraded)
	} else {
		r.setCondition(instance, ConditionDegraded, metav1.ConditionFalse, "AtOrAboveFloor", "every role and zone has at least minServing ready Pods")
	}
	if action.Kind == ActionNone && complete {
		r.setCondition(instance, ConditionProgressing, metav1.ConditionFalse, "Complete", "every Pod runs its pool's revision, "+revisionsText(revisions))
		r.setReady(instance, metav1.ConditionTrue, "Ready", "every role and zone has its replicas ready at the current revision")
		return
	}
	// A wait's reason already says it waits: WaitingForDrain, not
	// WaitWaitingForDrain.
	reason := string(action.Kind) + action.Reason
	if action.Kind == ActionWait {
		reason = action.Reason
	}
	message := fmt.Sprintf("%s %s in %s/%s", action.Kind, action.Reason, action.Role, action.Zone)
	if action.Kind == ActionNone {
		reason, message = "WaitingForPods", "every Pod exists; waiting for them to be ready at "+revisionsText(revisions)
	}
	if action.Pod != nil {
		message += " (Pod " + action.Pod.Name + ")"
	}
	if crash := crashing(groups, revisions); crash != "" {
		message += "; " + crash
	}
	r.setCondition(instance, ConditionProgressing, metav1.ConditionTrue, reason, message)
	r.setReady(instance, metav1.ConditionFalse, "Progressing", message)
}

// setStalled reports a pass that could not plan at all: the instance is
// neither ready nor progressing until the reason goes away.
func (r *Reconciler) setStalled(instance *v1alpha2.OpenSearchServerless, reason, message string) {
	r.setCondition(instance, ConditionProgressing, metav1.ConditionFalse, reason, message)
	r.setReady(instance, metav1.ConditionFalse, reason, message)
}

func (r *Reconciler) setReady(instance *v1alpha2.OpenSearchServerless, status metav1.ConditionStatus, reason, message string) {
	r.setCondition(instance, ConditionReady, status, reason, message)
}

func (r *Reconciler) setCondition(instance *v1alpha2.OpenSearchServerless, kind string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&instance.Status.Conditions, metav1.Condition{Type: kind, Status: status, Reason: reason,
		Message: message, ObservedGeneration: instance.Generation})
}

func statusEqual(a, b *v1alpha2.OpenSearchServerlessStatus) bool {
	return equality.Semantic.DeepEqual(a, b)
}

// ignoreExists treats a create that lost to one the cache has not shown yet
// as done; the next pass reads the object and checks it.
func ignoreExists(err error) error {
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// createOrRead creates want. If an object of that name is already there,
// which the label-filtered cache does not show when someone else made it,
// it reads that object into have, directly, for the caller to check; after
// a create that succeeded, have stays empty.
func (r *Reconciler) createOrRead(ctx context.Context, want, have client.Object) error {
	err := r.Create(ctx, want)
	if !apierrors.IsAlreadyExists(err) {
		return err
	}
	return r.Direct.Get(ctx, client.ObjectKeyFromObject(want), have)
}

// revisionsText names each pool's revision, ingest first.
func revisionsText(revisions Revisions) string {
	var parts []string
	for _, role := range []string{v1alpha2.RoleIngest, v1alpha2.RoleSearch} {
		if rev, ok := revisions[role]; ok {
			parts = append(parts, role+" "+rev)
		}
	}
	return strings.Join(parts, ", ")
}
