package rust

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
	"github.com/huyz0/opensearch-serverless-operator/internal/rust/lifecycle"
)

// Labels on every object the operator creates for an instance.
const (
	LabelName     = "app.kubernetes.io/name"
	LabelInstance = "serverless.opensearch.org/instance"
	LabelUID      = "serverless.opensearch.org/instance-uid"
	LabelRole     = "serverless.opensearch.org/role"
	LabelZone     = "serverless.opensearch.org/zone"
	LabelRevision = "serverless.opensearch.org/revision"
	nodeName      = "oss-node"
	zoneLabel     = "topology.kubernetes.io/zone"
	drainGrace    = int64(120)
	uid           = int64(10001)
)

func baseLabels(instance *v1alpha2.OpenSearchServerless) map[string]string {
	return map[string]string{LabelName: nodeName, LabelInstance: instance.Name, LabelUID: string(instance.UID)}
}

func ownerRef(instance *v1alpha2.OpenSearchServerless) metav1.OwnerReference {
	yes := true
	return metav1.OwnerReference{APIVersion: v1alpha2.GroupVersion.String(), Kind: "OpenSearchServerless",
		Name: instance.Name, UID: instance.UID, Controller: &yes, BlockOwnerDeletion: &yes}
}

func objectMeta(instance *v1alpha2.OpenSearchServerless, name string, labels map[string]string) metav1.ObjectMeta {
	all := baseLabels(instance)
	for k, v := range labels {
		all[k] = v
	}
	return metav1.ObjectMeta{Name: name, Namespace: instance.Namespace, Labels: all,
		OwnerReferences: []metav1.OwnerReference{ownerRef(instance)}}
}

// ConfigMapName names a pool's rendered file for one revision. The ConfigMap
// is immutable; a new revision gets a new one.
func ConfigMapName(instance *v1alpha2.OpenSearchServerless, role, revision string) string {
	return instance.Name + "-" + role + "-" + revision[:10]
}

// ConfigMap holds a pool's opensearch.yml for one revision.
func ConfigMap(instance *v1alpha2.OpenSearchServerless, role, revision string) *corev1.ConfigMap {
	immutable := true
	return &corev1.ConfigMap{
		ObjectMeta: objectMeta(instance, ConfigMapName(instance, role, revision), map[string]string{LabelRole: role, LabelRevision: revision}),
		Immutable:  &immutable,
		Data:       map[string]string{"opensearch.yml": NodeConfig(instance, role)},
	}
}

// RoleServiceName is the client Service for a role: ingest takes writes,
// search serves reads. Either answers any request; the node forwards.
func RoleServiceName(instance *v1alpha2.OpenSearchServerless, role string) string {
	return instance.Name + "-" + role
}

// PeerServiceName is the headless Service over every node's transport port.
func PeerServiceName(instance *v1alpha2.OpenSearchServerless) string {
	return instance.Name + "-transport"
}

func edgePorts(instance *v1alpha2.OpenSearchServerless) []corev1.ServicePort {
	var ports []corev1.ServicePort
	if edge := instance.Spec.Edge; edge != nil {
		if edge.TLS != nil {
			ports = append(ports, servicePort("https", edge.TLS.Port))
		}
		if edge.H2C != nil {
			ports = append(ports, servicePort("h2c", edge.H2C.Port))
		}
		if edge.GRPC != nil {
			ports = append(ports, servicePort("grpc", edge.GRPC.Port))
		}
		if edge.H3 != nil {
			h3 := servicePort("h3", edge.H3.Port)
			h3.Protocol = corev1.ProtocolUDP
			ports = append(ports, h3)
		}
	}
	return ports
}

// plainHTTPPodOnly reports whether 9200 stays off the role Services.
func plainHTTPPodOnly(instance *v1alpha2.OpenSearchServerless) bool {
	edge := instance.Spec.Edge
	return edge != nil && edge.TLS != nil && edge.TLS.PlainHTTP == v1alpha2.PlainHTTPPodOnly
}

func servicePort(name string, port int32) corev1.ServicePort {
	return corev1.ServicePort{Name: name, Port: port, TargetPort: intstr.FromString(name), Protocol: corev1.ProtocolTCP}
}

// Services renders the role Services and the headless transport Service.
func Services(instance *v1alpha2.OpenSearchServerless) []*corev1.Service {
	var services []*corev1.Service
	for _, role := range instance.Spec.Roles() {
		selector := baseLabels(instance)
		selector[LabelRole] = role
		var ports []corev1.ServicePort
		if !plainHTTPPodOnly(instance) {
			ports = append(ports, servicePort("http", httpPort))
		}
		ports = append(ports, edgePorts(instance)...)
		services = append(services, &corev1.Service{
			ObjectMeta: objectMeta(instance, RoleServiceName(instance, role), map[string]string{LabelRole: role}),
			Spec:       corev1.ServiceSpec{Selector: selector, Ports: ports},
		})
	}
	services = append(services, &corev1.Service{
		ObjectMeta: objectMeta(instance, PeerServiceName(instance), nil),
		Spec: corev1.ServiceSpec{Selector: baseLabels(instance), ClusterIP: corev1.ClusterIPNone,
			PublishNotReadyAddresses: true, Ports: []corev1.ServicePort{servicePort("transport", transportPort)}},
	})
	return services
}

// PDBName names a role/zone disruption budget.
func PDBName(instance *v1alpha2.OpenSearchServerless, role, zone string) string {
	return instance.Name + "-" + role + "-" + shortHash(zone)
}

// PDBs renders one budget per role and zone that keeps minServing Pods; in
// mode EBS instead one instance-wide budget, since the eviction API refuses
// a Pod that two budgets select.
func PDBs(instance *v1alpha2.OpenSearchServerless) []*policyv1.PodDisruptionBudget {
	if instance.Spec.EBS() {
		return []*policyv1.PodDisruptionBudget{ebsPDB(instance)}
	}
	var pdbs []*policyv1.PodDisruptionBudget
	for _, role := range instance.Spec.Roles() {
		for _, zone := range instance.Spec.Pool(role).Zones {
			selector := baseLabels(instance)
			selector[LabelRole] = role
			selector[LabelZone] = zone.Name
			min := intstr.FromInt32(zone.MinServing)
			pdbs = append(pdbs, &policyv1.PodDisruptionBudget{
				ObjectMeta: objectMeta(instance, PDBName(instance, role, zone.Name), map[string]string{LabelRole: role, LabelZone: zone.Name}),
				Spec:       policyv1.PodDisruptionBudgetSpec{MinAvailable: &min, Selector: &metav1.LabelSelector{MatchLabels: selector}},
			})
		}
	}
	return pdbs
}

// NodePod renders one node Pod of a role in a zone at a revision, of a pool
// with no disk per slot. The name is generated by the API server from the
// prefix.
func NodePod(instance *v1alpha2.OpenSearchServerless, role, zone, revision string) *corev1.Pod {
	return NodePodInSlot(instance, role, zone, revision, noSlot)
}

// NodePodInSlot renders the node Pod of a slot. In a pool with a Persistent
// page cache, the Pod is named after its slot (SlotName) and mounts the
// slot's claim; otherwise slot is noSlot and the name is generated.
func NodePodInSlot(instance *v1alpha2.OpenSearchServerless, role, zone, revision string, slot int) *corev1.Pod {
	spec := &instance.Spec
	pool := spec.Pool(role)
	labels := map[string]string{LabelRole: role, LabelZone: zone, LabelRevision: revision}
	if slot != noSlot {
		labels[LabelSlot] = strconv.Itoa(slot)
	}
	m := objectMeta(instance, "", labels)
	if slot != noSlot {
		m.Name = SlotName(instance, role, zone, slot)
	} else {
		m.GenerateName = instance.Name + "-" + role + "-"
	}
	m.Annotations = map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": strconv.Itoa(httpPort), "prometheus.io/path": "/_prometheus/metrics"}

	env := podEnv(spec)

	volumeType := pool.VolumeType()
	dataLimit := resource.MustParse("1Gi")
	if volumeType == v1alpha2.PageCacheEmptyDir {
		dataLimit.Add(*resource.NewQuantity(pageCacheBytes(pool), resource.BinarySI))
	}
	// The node keeps a private copy of each native library under plugins_dir.
	for range spec.Plugins {
		dataLimit.Add(pluginVolumeLimit)
	}
	volumes := []corev1.Volume{
		{Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: ConfigMapName(instance, role, revision)}}}},
		{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &dataLimit}}},
		{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	}
	mounts := []corev1.VolumeMount{
		{Name: "config", MountPath: configDir, ReadOnly: true},
		{Name: "data", MountPath: dataDir},
		{Name: "tmp", MountPath: "/tmp"},
	}
	if volumeType != v1alpha2.PageCacheEmptyDir {
		volumes = append(volumes, cacheVolume(instance, role, zone, slot))
		mounts = append(mounts, corev1.VolumeMount{Name: cacheVolumeName, MountPath: cacheDir})
	}
	ports := []corev1.ContainerPort{
		{Name: "http", ContainerPort: httpPort, Protocol: corev1.ProtocolTCP},
		{Name: "transport", ContainerPort: transportPort, Protocol: corev1.ProtocolTCP},
	}
	if edge := spec.Edge; edge != nil {
		if edge.TLS != nil {
			volumes = append(volumes, secretVolume("edge-tls", edge.TLS.SecretRef.Name))
			mounts = append(mounts, corev1.VolumeMount{Name: "edge-tls", MountPath: edgeTLSDir, ReadOnly: true})
			if edge.TLS.ClientCASecretRef != nil {
				volumes = append(volumes, secretVolume("edge-ca", edge.TLS.ClientCASecretRef.Name))
				mounts = append(mounts, corev1.VolumeMount{Name: "edge-ca", MountPath: edgeCADir, ReadOnly: true})
			}
			ports = append(ports, corev1.ContainerPort{Name: "https", ContainerPort: edge.TLS.Port, Protocol: corev1.ProtocolTCP})
		}
		if edge.H2C != nil {
			ports = append(ports, corev1.ContainerPort{Name: "h2c", ContainerPort: edge.H2C.Port, Protocol: corev1.ProtocolTCP})
		}
		if edge.GRPC != nil {
			ports = append(ports, corev1.ContainerPort{Name: "grpc", ContainerPort: edge.GRPC.Port, Protocol: corev1.ProtocolTCP})
		}
		if edge.H3 != nil {
			ports = append(ports, corev1.ContainerPort{Name: "h3", ContainerPort: edge.H3.Port, Protocol: corev1.ProtocolUDP})
		}
	}
	for _, f := range spec.Files {
		name := "file-" + f.Name
		if f.SecretRef != nil {
			volumes = append(volumes, secretVolume(name, f.SecretRef.Name))
		} else {
			volumes = append(volumes, corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: f.ConfigMapRef.Name}}}})
		}
		mounts = append(mounts, corev1.VolumeMount{Name: name, MountPath: v1alpha2.FilesDir + "/" + f.Name, ReadOnly: true})
	}

	nonRoot, escalate, readOnly, mountToken := true, false, true, false
	account := ""
	if spec.Membership == v1alpha2.MembershipKubernetes {
		// The provider reads EndpointSlices with the Pod's token.
		account, mountToken = NodeAccountName(instance), true
	}
	containerSecurity := &corev1.SecurityContext{AllowPrivilegeEscalation: &escalate, ReadOnlyRootFilesystem: &readOnly,
		Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
	initContainers, pluginVolumes, pluginMounts := pluginDelivery(spec, containerSecurity)
	volumes = append(volumes, pluginVolumes...)
	mounts = append(mounts, pluginMounts...)
	grace, user := drainGrace, uid
	podSecurity := &corev1.PodSecurityContext{RunAsNonRoot: &nonRoot, RunAsUser: &user, RunAsGroup: &user, FSGroup: &user, SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}}
	if volumeType != v1alpha2.PageCacheEmptyDir {
		// A large kept disk is not chowned file by file at every mount: that
		// would spend the warm start the disk is kept for.
		onRoot := corev1.FSGroupChangeOnRootMismatch
		podSecurity.FSGroupChangePolicy = &onRoot
	}
	affinity := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
			{Key: zoneLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{zone}}}}}}}}
	return &corev1.Pod{
		ObjectMeta: m,
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyAlways,
			TerminationGracePeriodSeconds: &grace,
			SecurityContext:               podSecurity,
			Affinity:                      affinity,
			NodeSelector:                  pool.NodeSelector,
			Tolerations:                   nodeTolerations(pool.Tolerations),
			ServiceAccountName:            account,
			AutomountServiceAccountToken:  &mountToken,
			Volumes:                       volumes,
			InitContainers:                initContainers,
			Containers: []corev1.Container{{
				Name:           "oss-node",
				Image:          spec.Image,
				Command:        []string{nodeBinary},
				Args:           podArgs(zone),
				Env:            env,
				Ports:          ports,
				Resources:      pool.Resources,
				VolumeMounts:   mounts,
				ReadinessProbe: readinessProbe(spec),
				StartupProbe:   liveProbe(5, 120),
				LivenessProbe:  liveProbe(10, 12),
				// The node reports a refused configuration on stderr and exits;
				// the log tail becomes the termination message the status shows.
				TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
				Lifecycle:                &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{lifecycle.Binary}}}},
				SecurityContext:          containerSecurity,
			}},
		},
	}
}

// podEnv is a node container's environment. The rendered file names the
// secret values in it as ${NAME}.
func podEnv(spec *v1alpha2.OpenSearchServerlessSpec) []corev1.EnvVar {
	creds := spec.Store.S3.CredentialsSecretRef.Name
	env := []corev1.EnvVar{
		fieldEnv("POD_NAME", "metadata.name"),
		fieldEnv("POD_IP", "status.podIP"),
		{Name: "OPENSEARCH_PATH_CONF", Value: configDir},
		secretEnv(envAccessKey, creds, "access-key-id"),
		secretEnv(envSecretKey, creds, "secret-access-key"),
	}
	for i, key := range sortedKeys(spec.SecretSettings) {
		ref := spec.SecretSettings[key]
		env = append(env, secretEnv(secretSettingEnv(i), ref.SecretRef.Name, ref.Key))
	}
	if spec.Security != nil {
		env = append(env, secretEnv(envAdminUser, spec.Security.AdminSecretRef.Name, "username"),
			secretEnv(envAdminHash, spec.Security.AdminSecretRef.Name, "password-hash"),
			secretEnv(envAdminPassword, spec.Security.AdminSecretRef.Name, "password"))
	}
	if renderedPolicy(spec) != "" {
		// The node's plugin loader reads these node-local paths from the
		// environment, not from serverless.node.plugins_dir and
		// plugins_state_dir; without them its private library copies would
		// land in the unbounded /tmp instead of the bounded data volume.
		env = append(env, corev1.EnvVar{Name: "OSS_PLUGINS_DIR", Value: pluginsDir},
			corev1.EnvVar{Name: "OSS_PLUGINS_STATE_DIR", Value: pluginsState})
	}
	return env
}

// podEnvNames is the set of names podEnv defines.
func podEnvNames(spec *v1alpha2.OpenSearchServerlessSpec) map[string]bool {
	names := map[string]bool{}
	for _, e := range podEnv(spec) {
		names[e.Name] = true
	}
	return names
}

func fieldEnv(name, path string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: path}}}
}

func secretEnv(name, secret, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: secret}, Key: key}}}
}

func secretVolume(name, secret string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: secret}}}
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:8]
}

// podArgs passes the Pod-specific settings with -E. Their keys are
// podArgSettings, in order.
func podArgs(zone string) []string {
	values := []string{"$(POD_NAME)", "$(POD_IP):" + strconv.Itoa(transportPort), zone}
	args := make([]string, len(podArgSettings))
	for i, key := range podArgSettings {
		args[i] = "-E" + key + "=" + values[i]
	}
	return args
}

// lostNodeSeconds is how long a Pod stays bound to a node that stopped
// reporting before it is evicted and replaced. The API server's default is
// 300 s; a node here holds nothing but caches, so a minute is enough to ride
// out a brief blip without leaving a zone short for five.
const lostNodeSeconds = int64(60)

// liveKillGrace is the grace a probe kill gives a silent node.
const liveKillGrace = int64(10)

// nodeTolerations is the pool's tolerations plus the not-ready and
// unreachable ones with lostNodeSeconds, for whichever of the two taints no
// pool toleration already matches. The shortest matching toleration wins,
// so a default beside the pool's own would override it.
func nodeTolerations(pool []corev1.Toleration) []corev1.Toleration {
	out := append([]corev1.Toleration{}, pool...)
	for _, key := range []string{corev1.TaintNodeNotReady, corev1.TaintNodeUnreachable} {
		taint := &corev1.Taint{Key: key, Effect: corev1.TaintEffectNoExecute}
		set := false
		for i := range pool {
			if pool[i].ToleratesTaint(taint) {
				set = true
			}
		}
		if !set {
			seconds := lostNodeSeconds
			out = append(out, corev1.Toleration{Key: key, Operator: corev1.TolerationOpExists,
				Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &seconds})
		}
	}
	return out
}

// liveProbe runs the helper's live check, which passes on any answer from
// the node: the startup probe allows period*failures for boot, and liveness
// restarts a node that stays silent for period*failures after it. The
// timeout covers the helper's own 4 s call. A node killed for silence cannot
// drain, so the kill waits liveKillGrace, not the Pod's drain grace, which
// the drain hook would otherwise spend waiting on the silent node.
func liveProbe(period, failures int32) *corev1.Probe {
	grace := liveKillGrace
	return &corev1.Probe{PeriodSeconds: period, TimeoutSeconds: 6, FailureThreshold: failures, TerminationGracePeriodSeconds: &grace,
		ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{lifecycle.Binary, lifecycle.Live}}}}
}

// readinessProbe asks the node whether it serves. With security on, the node
// guards /_serverless/ready too, so the lifecycle helper calls it with the
// admin credentials from the Pod's environment instead of an HTTP probe,
// which could only carry them in the Pod spec.
func readinessProbe(spec *v1alpha2.OpenSearchServerlessSpec) *corev1.Probe {
	probe := &corev1.Probe{PeriodSeconds: 5, TimeoutSeconds: 3, FailureThreshold: 2}
	if spec.Security != nil {
		probe.Exec = &corev1.ExecAction{Command: []string{lifecycle.Binary, lifecycle.Ready}}
	} else {
		probe.HTTPGet = &corev1.HTTPGetAction{Path: "/_serverless/ready", Port: intstr.FromInt32(httpPort)}
	}
	return probe
}
