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
	if o, _ := parse([]string{"--watch-namespace=ns"}); o.watchNamespace != "ns" {
		t.Fatalf("flag ignored: %+v", o)
	}
}
