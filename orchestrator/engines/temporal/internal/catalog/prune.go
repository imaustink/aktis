package catalog

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/aktisai/orchestrator/engines/temporal/internal/vectorstore"
)

// scroller is a store that can list what it holds (vectorstore.Qdrant). A
// store without it is not pruned.
type scroller interface {
	Scroll(ctx context.Context, pageSize uint32, page func([]vectorstore.PointRef) error) error
}

const pruneScrollPage = 256

// Prune deletes every Tools, Agents and Skills record that no live source
// produced: no mirrored Tool, MCPServer tool, assembled Agent, Skill, or
// knowledge base. The collections are persistent and deletes only ever come
// from watch events, so without this a source removed while catalog-sync was
// down, or a record whose id scheme changed (a v1alpha1 MCPTool's
// "mcp-<server>-<tool>"), stays retrievable and dispatchable forever.
//
// Call it only once every informer has delivered its initial list, or a
// source not yet seen is taken for gone (it would come back on its next
// resync, but be missing until then).
//
// ix.mu is held from the live snapshot through the deletes: every writer
// sets its mirror under ix.mu before writing the store, so an id is either
// live in the snapshot or written after the delete, never deleted after
// being written.
func (ix *Indexer) Prune(ctx context.Context) error {
	var errs []error
	for _, c := range []struct {
		name  string
		store vectorstore.Store
		live  func() map[string]bool
	}{
		{"tools", ix.stores.Tools, ix.liveToolIDs},
		{"agents", ix.stores.Agents, ix.liveAgentIDs},
		{"skills", ix.stores.Skills, ix.liveSkillIDs},
	} {
		if err := ix.prune(ctx, c.name, c.store, c.live); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (ix *Indexer) prune(ctx context.Context, name string, store vectorstore.Store, live func() map[string]bool) error {
	s, ok := store.(scroller)
	if !ok {
		return nil
	}
	var stored []string
	if err := s.Scroll(ctx, pruneScrollPage, func(refs []vectorstore.PointRef) error {
		for _, r := range refs {
			if r.ID != "" {
				stored = append(stored, r.ID)
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("prune %s: %w", name, err)
	}

	ix.mu.Lock()
	defer ix.mu.Unlock()
	keep := live()
	var stale []string
	for _, id := range stored {
		if !keep[id] {
			stale = append(stale, id)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	if err := store.Delete(ctx, stale); err != nil {
		return fmt.Errorf("prune %s: delete %d stale records: %w", name, len(stale), err)
	}
	log.Printf("catalog prune: removed %d %s with no live source: %v", len(stale), name, stale)
	return nil
}

// liveToolIDs is every id the Tools collection should hold. Caller holds ix.mu.
func (ix *Indexer) liveToolIDs() map[string]bool {
	out := make(map[string]bool, len(ix.tools)+5*len(ix.knowledgeBases))
	for id := range ix.tools {
		out[id] = true
	}
	// A superset: writeKnowledgeBaseTools removes the ones a knowledge base
	// does not currently generate.
	for id := range ix.knowledgeBases {
		for _, tid := range knowledgeBaseToolIDs(id) {
			out[tid] = true
		}
	}
	return out
}

// liveAgentIDs is every id the Agents collection should hold. Caller holds ix.mu.
func (ix *Indexer) liveAgentIDs() map[string]bool {
	out := make(map[string]bool, len(ix.agents))
	for id := range ix.agents {
		out[id] = true
	}
	return out
}

// liveSkillIDs is every id the Skills collection should hold. Caller holds ix.mu.
func (ix *Indexer) liveSkillIDs() map[string]bool {
	out := make(map[string]bool, len(ix.skills)+len(ix.knowledgeBases))
	for id := range ix.skills {
		out[id] = true
	}
	for id := range ix.knowledgeBases {
		out[KnowledgeBaseSkillID(id)] = true
	}
	return out
}
