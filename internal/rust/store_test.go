package rust

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

func TestStorePrefixIsTheUIDUnlessTheSpecNamesOne(t *testing.T) {
	i := testInstance()
	if got := StorePrefix(i); got != "uid-1/" {
		t.Fatalf("default prefix %q", got)
	}
	unset := PoolRevisions(i, "pins")
	i.Spec.Store.S3.Prefix = "uid-1/"
	if PoolRevisions(i, "pins").Combined() != unset.Combined() {
		t.Fatal("naming the prefix already in use changed the revisions, so Pods would roll")
	}
	i.Spec.Store.S3.Prefix = "old-uid/"
	if got := fileSettings(t, NodeConfig(i, v1alpha2.RoleIngest))["serverless.node.base"]; got != "old-uid/" {
		t.Fatalf("base %q", got)
	}
}

func TestValidateRefusesAPrefixOtherThanTheOneInUse(t *testing.T) {
	i := testInstance()
	i.Status.Store = &v1alpha2.StoreStatus{Prefix: "uid-1/"}
	if err := Validate(i); err != nil {
		t.Fatalf("the default prefix in use: %v", err)
	}
	i.Spec.Store.S3.Prefix = "uid-1/"
	if err := Validate(i); err != nil {
		t.Fatalf("pinning the prefix in use: %v", err)
	}
	i.Spec.Store.S3.Prefix = "other/"
	if err := Validate(i); err == nil || !strings.Contains(err.Error(), "already uses") {
		t.Fatalf("a new prefix on a running instance: %v", err)
	}
	i.Status.Store = nil
	if err := Validate(i); err != nil {
		t.Fatalf("a prefix at creation: %v", err)
	}
}

func otherInstance(name, uid string, created time.Time) v1alpha2.OpenSearchServerless {
	o := *testInstance()
	o.Name, o.UID, o.CreationTimestamp = name, types.UID(uid), metav1.NewTime(created)
	return o
}

func TestPrefixConflictRefusesTheNewerOfTwoInstancesOnOneDataSet(t *testing.T) {
	now := time.Now()
	i := testInstance()
	i.CreationTimestamp = metav1.NewTime(now)
	i.Spec.Store.S3.Prefix = "old/"
	old := otherInstance("old", "old-uid", now.Add(-time.Hour))
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{*i, old}); err != nil {
		t.Fatalf("the old instance has its own prefix: %v", err)
	}
	old.Status.Store = &v1alpha2.StoreStatus{Prefix: "old/"}
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{old}); err == nil || !strings.Contains(err.Error(), "instance old") {
		t.Fatalf("same prefix, older instance: %v", err)
	}
	old.Status.Store.Prefix = "old/inner/"
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{old}); err == nil {
		t.Fatal("a nested prefix was not refused")
	}
	old.Status.Store.Prefix = "old/"
	gone := old
	gone.DeletionTimestamp = &metav1.Time{Time: now}
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{gone}); err != nil {
		t.Fatalf("an instance being deleted: %v", err)
	}
	elsewhere := old
	elsewhere.Spec.Store.S3.Bucket = "other"
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{elsewhere}); err != nil {
		t.Fatalf("another bucket: %v", err)
	}
	elsewhere = old
	elsewhere.Spec.Store.S3.Endpoint = "http://other:9000"
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{elsewhere}); err != nil {
		t.Fatalf("another store: %v", err)
	}
	// The older instance keeps running whichever is reconciled.
	newer := otherInstance("newer", "newer", now.Add(time.Hour))
	newer.Spec.Store.S3.Prefix = "old/"
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{newer}); err != nil {
		t.Fatalf("the older one was refused: %v", err)
	}
	// One already running on the data keeps it, even if created later.
	running := otherInstance("running", "z", now.Add(time.Hour))
	running.Spec.Store.S3.Prefix = "old/"
	running.Status.Store = &v1alpha2.StoreStatus{Prefix: "old/"}
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{running}); err == nil {
		t.Fatal("a new instance took data another one runs on")
	}
	twin := otherInstance("twin", "a", now)
	twin.Spec.Store.S3.Prefix = "old/"
	i.UID = "b"
	if err := prefixConflict(i, []v1alpha2.OpenSearchServerless{twin}); err == nil {
		t.Fatal("of two created together, the higher UID was not refused")
	}
}
