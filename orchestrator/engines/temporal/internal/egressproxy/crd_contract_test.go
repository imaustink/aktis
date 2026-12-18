package egressproxy

import (
	"testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/crdcontract"
)

// Every field the egress proxy reads from a CR exists in that kind's
// generated CRD, so a credential it looks up in the wrong place fails here
// instead of as "no credential" on a live run.
func TestDecodeStructsMatchTheCRDs(t *testing.T) {
	for _, c := range []struct {
		plural, what string
		v            any
	}{
		{"agentruns", "agentRun", agentRun{}},
		{"agentrevisions", "agentRevision", agentRevision{}},
		{"egresspolicies", "egressPolicy", egressPolicy{}},
		{"identityproviders", "identityProvider", identityProvider{}},
	} {
		t.Run(c.what, func(t *testing.T) {
			crdcontract.Load(t, c.plural).Check(t, c.what, c.v)
		})
	}
}
