package main

import "testing"

func TestParse(t *testing.T) {
	t.Setenv("WATCH_NAMESPACE", "")
	if _, err := parse(nil); err == nil {
		t.Fatal("no namespace accepted")
	}
	t.Setenv("WATCH_NAMESPACE", "from-env")
	o, err := parse([]string{"--leader-elect=false"})
	if err != nil || o.watchNamespace != "from-env" || o.leaderElection {
		t.Fatalf("parse: %+v %v", o, err)
	}
	if o, _ := parse([]string{"--watch-namespace=ns"}); o.watchNamespace != "ns" || o.workers != 4 {
		t.Fatalf("flag ignored or default wrong: %+v", o)
	}
	if _, err := parse([]string{"--workers=0"}); err == nil {
		t.Fatal("zero workers accepted")
	}
	if o, _ := parse([]string{"--watch-namespace=ns"}); o.operatorPodLabels["app.kubernetes.io/name"] != "oss-operator" {
		t.Fatalf("operator Pod labels default: %+v", o.operatorPodLabels)
	}
	if o, err := parse([]string{"--watch-namespace=ns", "--operator-pod-labels=a=b,c=d"}); err != nil || o.operatorPodLabels["c"] != "d" {
		t.Fatalf("operator Pod labels: %+v %v", o.operatorPodLabels, err)
	}
	for _, bad := range []string{"", "a", "a=b=c"} {
		if _, err := parse([]string{"--watch-namespace=ns", "--operator-pod-labels=" + bad}); err == nil {
			t.Fatalf("operator Pod labels %q accepted", bad)
		}
	}
}
