package v1alpha2_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"

	"github.com/huyz0/opensearch-serverless-operator/api/v1alpha2"
)

const ownedMessage = "a key the operator sets itself cannot be overridden"

func ownedRules(t *testing.T, s apiextensionsv1.JSONSchemaProps, path string, found map[string]string) {
	t.Helper()
	for _, r := range s.XValidations {
		if r.Message == ownedMessage {
			found[path] = r.Rule
		}
	}
	for name, p := range s.Properties {
		ownedRules(t, p, path+"."+name, found)
	}
	if s.Items != nil && s.Items.Schema != nil {
		ownedRules(t, *s.Items.Schema, path+"[]", found)
	}
}

func TestOwnedKeyRuleMatchesTheGoListEverywhere(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "generated-v1alpha2", "serverless.opensearch.org_opensearchserverlesses.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var crd apiextensionsv1.CustomResourceDefinition
	if err := yaml.Unmarshal(raw, &crd); err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	ownedRules(t, *crd.Spec.Versions[0].Schema.OpenAPIV3Schema, "", found)
	want := []string{".spec.ingest.nodeSettings", ".spec.nodeSettings", ".spec.search.nodeSettings", ".spec.secretSettings"}
	if len(found) != len(want) {
		t.Fatalf("owned-key rule on %v, want %v", found, want)
	}
	quoted := make([]string, len(v1alpha2.OwnedSettingKeys))
	for i, k := range v1alpha2.OwnedSettingKeys {
		quoted[i] = "'" + k + "'"
	}
	prefixes := make([]string, len(v1alpha2.OwnedSettingPrefixes))
	for i, p := range v1alpha2.OwnedSettingPrefixes {
		prefixes[i] = "!k.startsWith('" + p + "')"
	}
	expected := "self.all(k, !(k in [" + strings.Join(quoted, ", ") + "]) && " + strings.Join(prefixes, " && ") + ")"
	for _, path := range want {
		if found[path] != expected {
			t.Fatalf("%s rule\n%s\nis not the Go list's\n%s", path, found[path], expected)
		}
	}
}
