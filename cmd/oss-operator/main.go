// Command oss-operator runs v1alpha2 OpenSearchServerless instances: fleets
// of the Rust oss-node over S3, in one watched namespace.
package main

import (
	"flag"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
	"github.com/huyz0/opensearch-serverless-operator/internal/rust"
)

// options are the command-line flags.
type options struct {
	metricsAddress, probeAddress, watchNamespace string
	leaderElection                               bool
	workers                                      int
	operatorPodLabels                            map[string]string
	operatorNamespace                            string
}

func parse(args []string) (options, error) {
	var o options
	flags := flag.NewFlagSet("oss-operator", flag.ContinueOnError)
	flags.StringVar(&o.metricsAddress, "metrics-bind-address", "0", "Metrics listen address, or 0 to disable")
	flags.StringVar(&o.probeAddress, "health-probe-bind-address", ":8081", "Health probe listen address")
	flags.StringVar(&o.watchNamespace, "watch-namespace", os.Getenv("WATCH_NAMESPACE"), "Namespace of the managed instances and the leader election lease")
	flags.BoolVar(&o.leaderElection, "leader-elect", true, "Use leader election")
	flags.IntVar(&o.workers, "workers", 4, "Instances reconciled at once")
	flags.StringVar(&o.operatorNamespace, "operator-namespace", os.Getenv("POD_NAMESPACE"), "The operator's own namespace, for NetworkPolicies of instances in another")
	podLabels := flags.String("operator-pod-labels", "app.kubernetes.io/name=oss-operator",
		"Labels of the operator's own Pods, as k=v[,k=v]: an instance's NetworkPolicy admits them to 9200 for the settings PUT")
	if err := flags.Parse(args); err != nil {
		return o, err
	}
	selector, err := labels.ConvertSelectorToLabelsMap(*podLabels)
	if err != nil || len(selector) == 0 {
		return o, fmt.Errorf("--operator-pod-labels must be k=v[,k=v]: %q", *podLabels)
	}
	o.operatorPodLabels = selector
	if o.workers < 1 {
		return o, fmt.Errorf("--workers must be at least 1")
	}
	if o.watchNamespace == "" {
		return o, fmt.Errorf("--watch-namespace or WATCH_NAMESPACE is required")
	}
	return o, nil
}

func main() {
	ctrl.SetLogger(zap.New())
	o, err := parse(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := run(o); err != nil {
		ctrl.Log.Error(err, "operator stopped")
		os.Exit(1)
	}
}

func run(o options) error {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := v1alpha2.AddToScheme(scheme); err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: o.metricsAddress},
		HealthProbeBindAddress:  o.probeAddress,
		LeaderElection:          o.leaderElection,
		LeaderElectionID:        "oss-operator.serverless.opensearch.org",
		LeaderElectionNamespace: o.watchNamespace,
		Cache:                   rust.CacheOptions(o.watchNamespace),
	})
	if err != nil {
		return err
	}
	if err := (&rust.Reconciler{Client: mgr.GetClient(), Workers: o.workers, OperatorPodLabels: o.operatorPodLabels, OperatorNamespace: o.operatorNamespace}).SetupWithManager(mgr); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctrl.SetupSignalHandler())
}
