// Package corpus resolves the broker's Corpus bindings: which driver, which
// scope and which service credential act for one Corpus (ADR 0043), built
// from the Corpus custom resource and the Connection it draws from.
//
// Ported from 9eebd6a3:orchestrator/apps/connection-broker/src/{registry,corpus-resource,
// crd-corpus-registry}.ts and src/k8s/crd-watcher.ts.
package corpus

import (
	"fmt"
	"sort"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

// Binding is what the broker needs to act on one Corpus: which driver, which
// scope, and the service credential for ingestion — the last of which comes
// from the Corpus's Connection rather than from the Corpus itself (ADR 0043).
type Binding struct {
	Name string
	// Connection is the Connection this Corpus draws from (ADR 0043).
	//
	// Carried because webhook deliveries arrive per CONNECTION — one Slack
	// app, one Confluence site — and have to be routed to every Corpus over it.
	Connection string
	Driver     driver.Driver
	Scope      driver.Scope
	// AllowedRoles a caller must hold to retrieve this corpus's chunks.
	//
	// The broker does not enforce these — retrieval RBAC is the
	// orchestrator's — and corpus-sync writes them onto every point it indexes
	// (ADR 0039 §4).
	AllowedRoles []string
	// ServiceToken is the ingestion credential. Never handed to a
	// request-path caller (see the server's authorization).
	ServiceToken string
}

// Registry resolves a corpus name to its binding.
//
// An interface rather than a concrete loader because the source of truth is
// the Corpus CR (CRDRegistry), while Static keeps the rest of the service
// testable.
type Registry interface {
	// Get returns the binding, or nil when the corpus is unknown (or could not
	// be bound).
	Get(name string) *Binding
	// List is every binding, sorted by name, for webhook fan-out.
	List() []*Binding
}

// Static is a fixed set of bindings.
type Static struct {
	bindings map[string]*Binding
}

// NewStatic validates every binding's scope with its driver and returns the
// registry. Scope is the security boundary, so it is validated once here
// rather than being trusted on every request: a driver that accepts an
// unvalidated scope silently widens a client boundary.
func NewStatic(bindings ...*Binding) (*Static, error) {
	s := &Static{bindings: map[string]*Binding{}}
	for _, b := range bindings {
		if err := b.Driver.ValidateScope(b.Scope); err != nil {
			return nil, fmt.Errorf("corpus %s: %w", b.Name, err)
		}
		s.bindings[b.Name] = b
	}
	return s, nil
}

func (s *Static) Get(name string) *Binding { return s.bindings[name] }

func (s *Static) List() []*Binding { return sortedBindings(s.bindings) }

func sortedBindings(m map[string]*Binding) []*Binding {
	out := make([]*Binding, 0, len(m))
	for _, b := range m {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
