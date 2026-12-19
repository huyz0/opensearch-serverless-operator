package rust

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

func ports(rule networkingv1.NetworkPolicyIngressRule) []string {
	var out []string
	for _, p := range rule.Ports {
		out = append(out, string(*p.Protocol)+"/"+p.Port.String())
	}
	return out
}

func TestNetworkPolicyIsKeptOnlyWhenAsked(t *testing.T) {
	i := testInstance()
	if NetworkPolicy(i, DefaultOperatorPodLabels, "") != nil {
		t.Fatal("a policy without networkPolicy")
	}
	i.Spec.NetworkPolicy = &v1alpha2.NetworkPolicy{}
	p := NetworkPolicy(i, DefaultOperatorPodLabels, "")
	if p.Spec.PodSelector.MatchLabels[LabelUID] != "uid-1" || len(p.Spec.PolicyTypes) != 1 || p.Spec.PolicyTypes[0] != networkingv1.PolicyTypeIngress {
		t.Fatalf("selector or types: %+v", p.Spec)
	}
	rules := p.Spec.Ingress
	if len(rules) != 3 {
		t.Fatalf("rules: %+v", rules)
	}
	if peer := rules[0].From[0].PodSelector.MatchLabels; peer[LabelUID] != "uid-1" || len(rules[0].Ports) != 0 {
		t.Fatalf("peers do not reach every port: %+v", rules[0])
	}
	if op := rules[1].From[0].PodSelector.MatchLabels; op["app.kubernetes.io/name"] != "oss-operator" || strings.Join(ports(rules[1]), ",") != "TCP/9200" {
		t.Fatalf("operator rule: %+v", rules[1])
	}
	if rules[2].From != nil || strings.Join(ports(rules[2]), ",") != "TCP/9200" {
		t.Fatalf("an empty clients list must admit any source on the client ports: %+v", rules[2])
	}
}

func TestNetworkPolicyNarrowsClientsAndAddsMetrics(t *testing.T) {
	i := testInstance()
	clients := []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "app"}}}}
	metrics := []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "obs"}}}}
	i.Spec.NetworkPolicy = &v1alpha2.NetworkPolicy{Clients: clients, Metrics: metrics}
	i.Spec.Edge = &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, PlainHTTP: v1alpha2.PlainHTTPPodOnly}, GRPC: &v1alpha2.Listener{Port: 9400}, H3: &v1alpha2.Listener{Port: 9443}}
	rules := NetworkPolicy(i, map[string]string{"app": "op"}, "ns").Spec.Ingress
	if len(rules) != 4 {
		t.Fatalf("rules: %+v", rules)
	}
	if rules[1].From[0].PodSelector.MatchLabels["app"] != "op" {
		t.Fatalf("operator labels ignored: %+v", rules[1])
	}
	if rules[2].From[0].NamespaceSelector.MatchLabels["team"] != "app" || strings.Join(ports(rules[2]), ",") != "TCP/9443,TCP/9400,UDP/9443" {
		t.Fatalf("clients with plain HTTP off the Services: %+v", ports(rules[2]))
	}
	if rules[3].From[0].NamespaceSelector.MatchLabels["team"] != "obs" || strings.Join(ports(rules[3]), ",") != "TCP/9200" {
		t.Fatalf("metrics: %+v", rules[3])
	}
}

func TestPodOnlyTakesPlainHTTPOffTheRoleServicesOnly(t *testing.T) {
	i := testInstance()
	i.Spec.Edge = &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443}}
	before := PoolRevisions(i, "pins")
	for _, s := range Services(i)[:2] {
		if s.Spec.Ports[0].Port != httpPort {
			t.Fatalf("Exposed by default: %+v", s.Spec.Ports)
		}
	}
	i.Spec.Edge.TLS.PlainHTTP = v1alpha2.PlainHTTPPodOnly
	services := Services(i)
	for _, s := range services[:2] {
		if len(s.Spec.Ports) != 1 || s.Spec.Ports[0].Port != 9443 {
			t.Fatalf("%s ports: %+v", s.Name, s.Spec.Ports)
		}
	}
	if services[2].Spec.Ports[0].Port != transportPort {
		t.Fatal("transport Service changed")
	}
	if PoolRevisions(i, "pins").Combined() != before.Combined() {
		t.Fatal("PodOnly changed the revisions; it must not roll Pods")
	}
}

func readyIngestPod(name, ip string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.PodStatus{PodIP: ip}}
}

func TestSettingsURLUsesTheServiceOrRotatesOverReadyIngestPods(t *testing.T) {
	i := testInstance()
	pods := []*corev1.Pod{readyIngestPod("b", "10.0.0.2"), readyIngestPod("a", "fd00::1")}
	at := time.Unix(0, 0)
	if got := settingsURL(i, pods, at); got != "http://demo-ingest.ns.svc:9200" {
		t.Fatalf("service URL %q", got)
	}
	i.Spec.Edge = &v1alpha2.Edge{TLS: &v1alpha2.EdgeTLS{Port: 9443, PlainHTTP: v1alpha2.PlainHTTPPodOnly}}
	first := settingsURL(i, pods, at)
	if first != "http://[fd00::1]:9200" {
		t.Fatalf("first Pod by name, IPv6 bracketed: %q", first)
	}
	if next := settingsURL(i, pods, at.Add(settingsRetry)); next != "http://10.0.0.2:9200" {
		t.Fatalf("the next retry period must try the next Pod: %q", next)
	}
	if got := settingsURL(i, []*corev1.Pod{readyIngestPod("c", "")}, at); got != "" {
		t.Fatalf("a Pod without an IP: %q", got)
	}
}

func TestValidateRefusesPeersTheAPIServerWouldRefuseOnThePolicy(t *testing.T) {
	ns := &metav1.LabelSelector{MatchLabels: map[string]string{"a": "b"}}
	good := []networkingv1.NetworkPolicyPeer{
		{NamespaceSelector: ns},
		{NamespaceSelector: ns, PodSelector: ns},
		{IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8", Except: []string{"10.1.0.0/16"}}},
		{IPBlock: &networkingv1.IPBlock{CIDR: "fd00::/8"}},
	}
	i := testInstance()
	i.Spec.NetworkPolicy = &v1alpha2.NetworkPolicy{Clients: good, Metrics: good}
	if err := Validate(i); err != nil {
		t.Fatalf("valid peers: %v", err)
	}
	for name, bad := range map[string]networkingv1.NetworkPolicyPeer{
		"empty":           {},
		"both kinds":      {NamespaceSelector: ns, IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8"}},
		"bad cidr":        {IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0"}},
		"except outside":  {IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8", Except: []string{"11.0.0.0/16"}}},
		"except wider":    {IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/16", Except: []string{"10.0.0.0/8"}}},
		"except family":   {IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8", Except: []string{"fd00::/16"}}},
		"except not cidr": {IPBlock: &networkingv1.IPBlock{CIDR: "10.0.0.0/8", Except: []string{"10.1.0.1"}}},
	} {
		i.Spec.NetworkPolicy = &v1alpha2.NetworkPolicy{Metrics: []networkingv1.NetworkPolicyPeer{bad}}
		if err := Validate(i); err == nil || !strings.Contains(err.Error(), "networkPolicy.metrics[0]") {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestNetworkPolicySelectsTheOperatorInItsOwnNamespace(t *testing.T) {
	i := testInstance()
	i.Spec.NetworkPolicy = &v1alpha2.NetworkPolicy{}
	for _, same := range []string{"", "ns"} {
		if op := NetworkPolicy(i, DefaultOperatorPodLabels, same).Spec.Ingress[1].From[0]; op.NamespaceSelector != nil {
			t.Fatalf("namespace %q: %+v", same, op)
		}
	}
	op := NetworkPolicy(i, DefaultOperatorPodLabels, "oss-system").Spec.Ingress[1].From[0]
	if op.NamespaceSelector == nil || op.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "oss-system" || op.PodSelector == nil {
		t.Fatalf("operator in another namespace: %+v", op)
	}
}
