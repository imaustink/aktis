package livetest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// samplesDir holds the committed sample CRs.
const samplesDir = "orchestrator/controllers/core-controller/config/samples"

// Sample loads a committed sample manifest, with overrides applied.
//
// The live tests read the REAL samples rather than building CR objects
// inline: scope belongs in a CRD, so a test that hand-builds one is testing a
// shape nobody deploys, and a sample that drifts from what the driver needs is
// a bug that only shows up when an operator copies it.
//
// overrides maps a dotted path ("spec.scope.channel", "spec.site.baseURL") to
// the value under test: the committed manifest stays authoritative for SHAPE
// while the env decides WHICH subset. Intermediate maps are created as needed,
// and sibling fields are kept (a merge, as the TypeScript withScope/withSite
// did).
func (e *Env) Sample(t testing.TB, filename string, overrides map[string]any) *unstructured.Unstructured {
	t.Helper()
	path := e.RepoPath(filepath.Join(samplesDir, filename))
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read sample %s: %v", path, err)
	}
	obj := map[string]any{}
	if err := yaml.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("parse sample %s: %v", path, err)
	}
	for dotted, value := range overrides {
		keys := strings.Split(dotted, ".")
		node := obj
		for _, key := range keys[:len(keys)-1] {
			child, ok := node[key].(map[string]any)
			if !ok {
				child = map[string]any{}
				node[key] = child
			}
			node = child
		}
		node[keys[len(keys)-1]] = value
	}
	return &unstructured.Unstructured{Object: obj}
}
