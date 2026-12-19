//go:build envtest

package rust

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

// recording gives the cluster's reconciler a recorder and returns it.
func (k *cluster) recording() *record.FakeRecorder {
	events := record.NewFakeRecorder(100)
	k.r.Recorder = events
	return events
}

// drain returns the events recorded so far.
func drain(events *record.FakeRecorder) []string {
	var got []string
	for {
		select {
		case e := <-events.Events:
			got = append(got, e)
		default:
			return got
		}
	}
}

func count(events []string, prefix string) int {
	n := 0
	for _, e := range events {
		if strings.HasPrefix(e, prefix) {
			n++
		}
	}
	return n
}

func TestReconcileRecordsPodChangesAndReadiness(t *testing.T) {
	k := newCluster(t)
	events := k.recording()
	k.create(smallInstance())
	for step := 0; step < 3; step++ {
		k.reconcile()
	}
	got := drain(events)
	// The first pass finds every zone below its floor; that is booting, not
	// a fault, so no BelowFloor warning.
	if count(got, "Normal CreatedPod") != 3 || len(got) != 3 {
		t.Fatalf("events %q, want three CreatedPod and nothing else", got)
	}
	for _, e := range got {
		if strings.HasPrefix(e, "Normal CreatedPod") && !strings.Contains(e, "demo-") {
			t.Fatalf("CreatedPod event names no Pod: %q", e)
		}
	}
	k.readyAll(k.now.Add(-time.Hour))
	k.reconcile()
	k.reconcile()
	got = drain(events)
	if len(got) != 1 || !strings.HasPrefix(got[0], "Normal Ready") {
		t.Fatalf("events %q, want one Ready and nothing else", got)
	}
	// A settled instance records nothing more.
	k.reconcile()
	if got = drain(events); len(got) != 0 {
		t.Fatalf("settled instance recorded %q", got)
	}
	// Losing a Pod's readiness drops the zone below its floor: a warning,
	// once.
	pod := k.pods()[0]
	for _, p := range k.pods() {
		if p.Labels[LabelRole] == v1alpha2.RoleIngest {
			pod = p
		}
	}
	pod.Status.Conditions = nil
	if err := k.c.Status().Update(context.Background(), &pod); err != nil {
		t.Fatal(err)
	}
	k.reconcile()
	k.reconcile()
	if got = drain(events); count(got, "Warning BelowFloor") != 1 {
		t.Fatalf("events %q, want one BelowFloor warning", got)
	}
}

func TestReconcileWarnsOnceAboutUnavailableCredentials(t *testing.T) {
	k := newCluster(t)
	events := k.recording()
	i := smallInstance()
	i.Spec.Store.S3.CredentialsSecretRef.Name = "missing"
	k.create(i)
	k.reconcile()
	k.reconcile()
	if got := drain(events); len(got) != 1 || !strings.HasPrefix(got[0], "Warning CredentialsUnavailable") {
		t.Fatalf("events %q, want one CredentialsUnavailable warning", got)
	}
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionProgressing); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "CredentialsUnavailable" {
		t.Fatalf("Progressing without credentials: %+v", c)
	}
}

func TestReconcileWarnsOnceAboutAnInvalidSpec(t *testing.T) {
	k := newCluster(t)
	events := k.recording()
	i := smallInstance()
	i.Spec.NodeSettings["serverless.node.no_such_key"] = "1"
	k.create(i)
	k.reconcile()
	k.reconcile()
	got := drain(events)
	if count(got, "Warning InvalidSpec") != 1 || !strings.Contains(got[0], "no_such_key") {
		t.Fatalf("events %q, want one InvalidSpec warning naming the key", got)
	}
}

func TestReconcileReportsAnInvalidEditAsNotProgressing(t *testing.T) {
	k := newCluster(t)
	k.create(smallInstance())
	k.reconcile()
	if c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionProgressing); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("Progressing while creating: %+v", c)
	}
	k.edit(func(i *v1alpha2.OpenSearchServerless) { i.Spec.NodeSettings["serverless.node.no_such_key"] = "1" })
	k.reconcile()
	c := meta.FindStatusCondition(k.instance().Status.Conditions, ConditionProgressing)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "InvalidSpec" {
		t.Fatalf("Progressing after an invalid edit: %+v", c)
	}
}

func TestReconcileShowsReadyOfDesiredPerPool(t *testing.T) {
	k := newCluster(t)
	k.create(smallInstance())
	for step := 0; step < 3; step++ {
		k.reconcile()
	}
	got := k.instance().Status
	if got.Ingest == nil || got.Ingest.Summary != "0/1" || got.Search == nil || got.Search.Summary != "0/2" {
		t.Fatalf("pool status %+v %+v", got.Ingest, got.Search)
	}
	k.readyAll(k.now.Add(-time.Hour))
	k.reconcile()
	if got := k.instance().Status; got.Search.Summary != "2/2" || got.Ingest.Summary != "1/1" {
		t.Fatalf("summaries %q %q after ready", got.Ingest.Summary, got.Search.Summary)
	}
}
