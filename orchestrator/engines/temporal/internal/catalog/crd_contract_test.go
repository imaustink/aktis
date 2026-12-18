package catalog

import (
	"testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/crdcontract"
)

// Every field the catalog decodes from a CR exists in that kind's generated
// CRD. The engine does not import core-controller's API types, so this is
// what keeps its decode structs and the schema the controller writes in
// step: a field read from the wrong path decodes empty without an error.
func TestDecodeStructsMatchTheCRDs(t *testing.T) {
	for _, c := range []struct {
		plural, path, what string
		v                  any
	}{
		{"agentrevisions", "", "agentRevisionObject", agentRevisionObject{}},
		{"mcpservers", "", "mcpServerObject", mcpServerObject{}},
		{"tools", "spec", "toolSpec", toolSpec{}},
		{"skills", "spec", "skillSpec", skillSpec{}},
		{"eventtriggers", "spec", "EventTriggerSpec", EventTriggerSpec{}},
		{"corpora", "spec", "corpusSpec", corpusSpec{}},
		{"corpora", "status", "corpusStatus", corpusStatus{}},
		{"knowledgebases", "spec", "knowledgeBaseSpec", knowledgeBaseSpec{}},
	} {
		t.Run(c.what, func(t *testing.T) {
			s := crdcontract.Load(t, c.plural)
			if c.path != "" {
				s = s.At(t, c.path)
			}
			s.Check(t, c.what, c.v)
		})
	}
}

// The check itself catches the bug it exists for: identity providers read
// from the revision's spec.identity, where core-controller never writes them.
func TestCRDContractCatchesAMisplacedField(t *testing.T) {
	var wrong struct {
		Spec struct {
			Identity *struct {
				IdentityProviders []string `json:"identityProviders"`
			} `json:"identity"`
		} `json:"spec"`
	}
	missing := crdcontract.Load(t, "agentrevisions").Missing(wrong)
	if len(missing) != 1 || missing[0] != "spec.identity.identityProviders" {
		t.Fatalf("want [spec.identity.identityProviders], got %v", missing)
	}
}
