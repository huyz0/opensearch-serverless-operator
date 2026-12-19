package rust

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// DefaultOperatorPodLabels select the operator's own Pods, as
// config/rust/deployment.yaml labels them.
var DefaultOperatorPodLabels = map[string]string{"app.kubernetes.io/name": "oss-operator"}

// NetworkPolicyName names an instance's policy.
func NetworkPolicyName(instance *v1alpha2.OpenSearchServerless) string {
	return instance.Name + "-nodes"
}

func policyPort(port int32, protocol corev1.Protocol) networkingv1.NetworkPolicyPort {
	p := intstr.FromInt32(port)
	return networkingv1.NetworkPolicyPort{Protocol: &protocol, Port: &p}
}

// NetworkPolicy renders the instance's policy, or nil when the spec asks
// for none. Ingress only: the instance's Pods reach each other on every
// port; clients reach the client ports; the operator and metrics peers
// reach 9200.
func NetworkPolicy(instance *v1alpha2.OpenSearchServerless, operatorPods map[string]string) *networkingv1.NetworkPolicy {
	spec := instance.Spec.NetworkPolicy
	if spec == nil {
		return nil
	}
	peers := metav1.LabelSelector{MatchLabels: map[string]string{LabelUID: string(instance.UID)}}
	http := policyPort(httpPort, corev1.ProtocolTCP)
	var clientPorts []networkingv1.NetworkPolicyPort
	if !plainHTTPPodOnly(instance) {
		clientPorts = append(clientPorts, http)
	}
	for _, port := range edgePorts(instance) {
		clientPorts = append(clientPorts, policyPort(port.Port, port.Protocol))
	}
	rules := []networkingv1.NetworkPolicyIngressRule{
		{From: []networkingv1.NetworkPolicyPeer{{PodSelector: &peers}}},
		{From: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: operatorPods}}},
			Ports: []networkingv1.NetworkPolicyPort{http}},
	}
	// No from at all admits any source, load balancers and host-network
	// Pods included; an empty namespace selector would not.
	rules = append(rules, networkingv1.NetworkPolicyIngressRule{From: spec.Clients, Ports: clientPorts})
	if len(spec.Metrics) > 0 {
		rules = append(rules, networkingv1.NetworkPolicyIngressRule{From: spec.Metrics,
			Ports: []networkingv1.NetworkPolicyPort{http}})
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: objectMeta(instance, NetworkPolicyName(instance), nil),
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: baseLabels(instance)},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress:     rules,
		},
	}
}

// applyNetworkPolicy keeps the instance's policy as rendered, puts back an
// edited one, and removes it once the spec no longer asks for one.
func (r *Reconciler) applyNetworkPolicy(ctx context.Context, instance *v1alpha2.OpenSearchServerless) error {
	operatorPods := r.OperatorPodLabels
	if len(operatorPods) == 0 {
		operatorPods = DefaultOperatorPodLabels
	}
	want := NetworkPolicy(instance, operatorPods)
	var have networkingv1.NetworkPolicy
	key := client.ObjectKey{Namespace: instance.Namespace, Name: NetworkPolicyName(instance)}
	err := r.Get(ctx, key, &have)
	if apierrors.IsNotFound(err) {
		if want == nil {
			return nil
		}
		if err = r.createOrRead(ctx, want, &have); err != nil || have.UID == "" {
			return err
		}
	} else if err != nil {
		return err
	}
	if want == nil {
		if metav1.IsControlledBy(&have, instance) {
			return client.IgnoreNotFound(r.Delete(ctx, &have))
		}
		return nil
	}
	if !ownedBy(&have, want) {
		return fmt.Errorf("the NetworkPolicy %s exists and is not owned by this instance", want.Name)
	}
	labels, relabel := withLabels(have.Labels, want.Labels)
	if equality.Semantic.DeepEqual(have.Spec, want.Spec) && !relabel {
		return nil
	}
	have.Spec, have.Labels = want.Spec, labels
	return r.Update(ctx, &have)
}
