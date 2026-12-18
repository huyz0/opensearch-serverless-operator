package rust

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/crypto/bcrypt"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// Condition types and the requeue period while work is in flight.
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
	Settings SettingsClient
	// settingsFailedAt holds back the next PUT after a failure. One worker
	// reconciles, so it needs no lock.
	settingsFailedAt map[types.UID]time.Time
	// accessReady marks instances whose membership access exists.
	accessReady map[types.UID]bool
	// adminChecked is, per instance, the admin Secret UID whose password was
	// checked against its hash. The Secret is immutable, so one bcrypt
	// comparison per UID is enough.
	adminChecked map[types.UID]types.UID
	// Direct reads around the cache: Secrets, so the operator needs get on
	// Secrets and never list or watch, and the Pods a pass plans from, so a
	// Pod it created a moment ago is never missing from the plan.
	Direct client.Reader
	// Now is the clock; tests replace it.
	Now func() time.Time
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
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha2.OpenSearchServerless{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Complete(r)
}

// Reconcile brings one instance one step closer to its spec.
func (r *Reconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	var instance v1alpha2.OpenSearchServerless
	if err := r.Get(ctx, request.NamespacedName, &instance); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if instance.DeletionTimestamp != nil {
		delete(r.settingsFailedAt, instance.UID)
		delete(r.adminChecked, instance.UID)
		delete(r.accessReady, instance.UID)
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
	}
	return result, err
}

func (r *Reconciler) reconcile(ctx context.Context, instance *v1alpha2.OpenSearchServerless) (ctrl.Result, error) {
	if err := Validate(instance); err != nil {
		r.setReady(instance, metav1.ConditionFalse, "InvalidSpec", err.Error())
		return ctrl.Result{}, nil
	}
	credentials, admin, err := r.pinnedSecrets(ctx, instance)
	if err != nil {
		r.setReady(instance, metav1.ConditionFalse, "CredentialsUnavailable", err.Error())
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}
	instance.Status.CredentialsUID = credentials
	pins := credentials
	if admin != nil {
		pins += "," + admin.uid
	}
	revision := Revision(instance, pins)
	instance.Status.Revision = revision

	for _, role := range instance.Spec.Roles() {
		if err := r.ensureConfigMap(ctx, ConfigMap(instance, role, revision)); err != nil {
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
	// Before any Pod and before the membership settings are persisted: a
	// node told to use the kubernetes provider without access refuses to boot.
	if err := r.ensureNodeAccess(ctx, instance); err != nil {
		return ctrl.Result{}, err
	}

	pods, err := r.pods(ctx, instance)
	if err != nil {
		return ctrl.Result{}, err
	}
	now := r.Now()
	groups := Groups(instance, pods)
	action := Plan(groups, revision, now)
	r.recordStatus(instance, groups, revision, action, now)
	if err := r.collectConfigMaps(ctx, instance, revision, pods); err != nil {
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
	}
	logger := log.FromContext(ctx)
	switch action.Kind {
	case ActionCreate:
		pod := NodePod(instance, action.Role, action.Zone, revision)
		if err := r.Create(ctx, pod); err != nil {
			return ctrl.Result{}, fmt.Errorf("create %s Pod in %s: %w", action.Role, action.Zone, err)
		}
		logger.Info("created node Pod", "pod", pod.Name, "role", action.Role, "zone", action.Zone, "reason", action.Reason)
		return ctrl.Result{RequeueAfter: progressRequeue}, nil
	case ActionDelete:
		victim := action.Pod
		uid := victim.UID
		if err := r.Delete(ctx, victim, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete Pod %s: %w", victim.Name, err)
		}
		logger.Info("deleted node Pod", "pod", victim.Name, "role", action.Role, "zone", action.Zone, "reason", action.Reason)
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
func (r *Reconciler) pinnedSecrets(ctx context.Context, instance *v1alpha2.OpenSearchServerless) (string, *adminCredentials, error) {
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
	if r.adminChecked[instance.UID] != admin.UID {
		// A password that does not match the hash would leave every new Pod
		// unready behind a 401 with nothing pointing at the Secret.
		if bcrypt.CompareHashAndPassword(admin.Data["password-hash"], admin.Data["password"]) != nil {
			return "", nil, fmt.Errorf("admin Secret %s: password does not match password-hash", admin.Name)
		}
		if r.adminChecked == nil {
			r.adminChecked = map[types.UID]types.UID{}
		}
		r.adminChecked[instance.UID] = admin.UID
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

func (r *Reconciler) pods(ctx context.Context, instance *v1alpha2.OpenSearchServerless) ([]*corev1.Pod, error) {
	var list corev1.PodList
	if err := r.Direct.List(ctx, &list, client.InNamespace(instance.Namespace), client.MatchingLabels{LabelUID: string(instance.UID)}); err != nil {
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
		return ignoreExists(r.Create(ctx, want))
	}
	if err != nil {
		return err
	}
	if !ownedBy(&have, want) || have.Data["opensearch.yml"] != want.Data["opensearch.yml"] {
		return fmt.Errorf("ConfigMap %s exists and is not this instance's rendered file", want.Name)
	}
	return nil
}

// collectConfigMaps removes the instance's ConfigMaps of earlier revisions
// that no Pod mounts any more.
func (r *Reconciler) collectConfigMaps(ctx context.Context, instance *v1alpha2.OpenSearchServerless, revision string, pods []*corev1.Pod) error {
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
		if cm.Labels[LabelRevision] == revision || used[cm.Name] || !metav1.IsControlledBy(cm, instance) {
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
		return ignoreExists(r.Create(ctx, want))
	}
	if err != nil {
		return err
	}
	if !ownedBy(&have, want) {
		return fmt.Errorf("Service %s exists and is not owned by this instance", want.Name)
	}
	changed := !equalStrings(have.Spec.Selector, want.Spec.Selector) || !equalPorts(have.Spec.Ports, want.Spec.Ports) ||
		have.Spec.PublishNotReadyAddresses != want.Spec.PublishNotReadyAddresses || !equalStrings(have.Labels, want.Labels)
	if !changed {
		return nil
	}
	have.Spec.Selector, have.Spec.Ports, have.Spec.PublishNotReadyAddresses, have.Labels =
		want.Spec.Selector, want.Spec.Ports, want.Spec.PublishNotReadyAddresses, want.Labels
	return r.Update(ctx, &have)
}

func (r *Reconciler) applyPDB(ctx context.Context, want *policyv1.PodDisruptionBudget) error {
	var have policyv1.PodDisruptionBudget
	err := r.Get(ctx, client.ObjectKeyFromObject(want), &have)
	if apierrors.IsNotFound(err) {
		return ignoreExists(r.Create(ctx, want))
	}
	if err != nil {
		return err
	}
	if !ownedBy(&have, want) {
		return fmt.Errorf("PodDisruptionBudget %s exists and is not owned by this instance", want.Name)
	}
	if have.Spec.MinAvailable != nil && *have.Spec.MinAvailable == *want.Spec.MinAvailable &&
		have.Spec.Selector != nil && equalStrings(have.Spec.Selector.MatchLabels, want.Spec.Selector.MatchLabels) {
		return nil
	}
	have.Spec.MinAvailable, have.Spec.Selector = want.Spec.MinAvailable, want.Spec.Selector
	return r.Update(ctx, &have)
}

func ownedBy(have, want metav1.Object) bool {
	owner := metav1.GetControllerOf(have)
	return owner != nil && owner.UID == want.GetOwnerReferences()[0].UID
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
func (r *Reconciler) recordStatus(instance *v1alpha2.OpenSearchServerless, groups []Group, revision string, action Action, now time.Time) {
	pools := map[string]*v1alpha2.PoolStatus{}
	complete, degraded := true, ""
	for _, g := range groups {
		zs := v1alpha2.ZoneStatus{Name: g.Zone, Desired: g.Spec.Replicas}
		for _, pod := range g.live() {
			if _, ok := readySince(pod); ok {
				zs.Ready++
			}
			if pod.Labels[LabelRevision] == revision {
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
			p = &v1alpha2.PoolStatus{}
			pools[g.Role] = p
		}
		p.Desired += zs.Desired
		p.Ready += zs.Ready
		p.Updated += zs.Updated
		p.Zones = append(p.Zones, zs)
	}
	instance.Status.Ingest = pools[v1alpha2.RoleIngest]
	instance.Status.Search = pools[v1alpha2.RoleSearch]
	if degraded != "" {
		r.setCondition(instance, ConditionDegraded, metav1.ConditionTrue, "BelowFloor", degraded)
	} else {
		r.setCondition(instance, ConditionDegraded, metav1.ConditionFalse, "AtOrAboveFloor", "every role and zone has at least minServing ready Pods")
	}
	if action.Kind == ActionNone && complete {
		r.setCondition(instance, ConditionProgressing, metav1.ConditionFalse, "Complete", "every Pod runs revision "+revision)
		r.setReady(instance, metav1.ConditionTrue, "Ready", "every role and zone has its replicas ready at the current revision")
		return
	}
	reason := string(action.Kind) + action.Reason
	message := fmt.Sprintf("%s %s in %s/%s", action.Kind, action.Reason, action.Role, action.Zone)
	if action.Kind == ActionNone {
		reason, message = "WaitingForPods", "every Pod exists; waiting for them to be ready at revision "+revision
	}
	if action.Pod != nil {
		message += " (Pod " + action.Pod.Name + ")"
	}
	if crash := crashing(groups, revision); crash != "" {
		message += "; " + crash
	}
	r.setCondition(instance, ConditionProgressing, metav1.ConditionTrue, reason, message)
	r.setReady(instance, metav1.ConditionFalse, "Progressing", message)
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
