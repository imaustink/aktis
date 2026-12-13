package catalog

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
)

const resyncPeriod = 10 * time.Minute

// watchSpec is one CR kind the catalog mirrors.
type watchSpec struct {
	gvr    schema.GroupVersionResource
	upsert func(context.Context, *unstructured.Unstructured) error
	delete func(context.Context, string) error
}

// knowledgeBasesEnabled gates the Connection/KnowledgeBase watches, and is off
// unless explicitly turned on.
//
// A derived kb:<name>/search descriptor carries no image, no agentRef and no
// localExec, so indexing a knowledge base before the connection-broker and the
// tool executors exist lets the planner select one and then fail at dispatch —
// a confusing runtime error rather than a clean "not implemented".
func knowledgeBasesEnabled() bool {
	return os.Getenv("AGENT_KNOWLEDGE_BASES_ENABLED") == "true"
}

// mcpEnabled gates the MCPServer watch, off unless explicitly turned on, for
// the same reason knowledgeBasesEnabled exists: an MCP tool descriptor carries
// no image and no localExec — only an mcpExec that dispatches through the
// mcp-broker. Indexing one before the broker is deployed lets the planner
// select it and then fail at dispatch, a confusing runtime error rather than a
// clean "not configured" (ADR 0045).
func mcpEnabled() bool {
	return os.Getenv("AGENT_MCP_ENABLED") == "true"
}

// watchGroup is one namespace's worth of watches, so the KB CRs can be watched
// in a namespace of their own while the rest of the catalog stays put.
type watchGroup struct {
	namespace string
	watches   []watchSpec
}

// planWatchGroups decides which namespace each CR kind is watched in.
//
// Corpus/KnowledgeBase CRs go in kbNamespace when it is set and differs from the
// catalog namespace — matching the agent-orchestrator's KNOWLEDGE_BASE_NAMESPACE,
// so a deployment can keep its knowledge bases in a namespace of their own.
// kbNamespace == "" (or equal to namespace) means "same namespace", which keeps
// a single informer factory and is byte-identical to the old behavior. kb is
// empty when knowledge bases are disabled, so it collapses to one group too.
func planWatchGroups(namespace, kbNamespace string, catalog, kb []watchSpec) []watchGroup {
	if len(kb) == 0 {
		return []watchGroup{{namespace, catalog}}
	}
	if kbNamespace == "" || kbNamespace == namespace {
		return []watchGroup{{namespace, append(append([]watchSpec{}, catalog...), kb...)}}
	}
	return []watchGroup{{namespace, catalog}, {kbNamespace, kb}}
}

// RunWatch starts shared dynamic informers on the catalog CRs and feeds every
// event into the indexer. Tool/Skill/Agent/AgentRevision are watched in
// namespace; Corpus/KnowledgeBase/MCPServer in kbNamespace (which may be the
// same). The initial informer list doubles as the startup full sync. Blocks
// until ctx is done.
func RunWatch(ctx context.Context, client dynamic.Interface, namespace, kbNamespace string, ix *Indexer) error {
	agents := newAgentAssembler(ix)
	readCM := configMapReader(ctx, client, namespace)
	catalogWatches := []watchSpec{
		// Tools of both kinds (job and local) share one collection; a local
		// Tool is told apart by ToolDescriptor.LocalExec.
		{ToolGVR,
			func(ctx context.Context, obj *unstructured.Unstructured) error {
				tool, err := DecodeTool(obj)
				if err != nil {
					return err
				}
				return ix.UpsertTool(ctx, tool)
			},
			ix.DeleteTool,
		},
		// An Agent is offered from its serving AgentRevision (docs/adr/0065
		// §2), so both kinds feed one assembler.
		{AgentGVR, agents.upsertAgent, agents.deleteAgent},
		{AgentRevisionGVR, agents.upsertRevision, agents.deleteRevision},
		{SkillGVR,
			func(ctx context.Context, obj *unstructured.Unstructured) error {
				skill, err := DecodeSkill(obj, readCM)
				if errors.Is(err, ErrSkillNotInEngine) {
					// A file-bundle skill reaches pod agents through their
					// revisions; the in-engine planner cannot load one.
					return ix.DeleteSkill(ctx, obj.GetName())
				}
				if err != nil {
					return err
				}
				return ix.UpsertSkill(ctx, skill)
			},
			ix.DeleteSkill,
		},
	}

	// Corpora and KnowledgeBases (ADR 0038, 0039) are watched in the KB
	// namespace, which may differ from the catalog namespace. Neither is
	// retrievable in its own right.
	var kbWatches []watchSpec
	if knowledgeBasesEnabled() {
		kbWatches = []watchSpec{
			{CorpusGVR,
				func(ctx context.Context, obj *unstructured.Unstructured) error {
					conn, err := DecodeCorpus(obj)
					if err != nil {
						return err
					}
					return ix.UpsertCorpus(ctx, conn)
				},
				ix.DeleteCorpus,
			},
			{KnowledgeBaseGVR,
				func(ctx context.Context, obj *unstructured.Unstructured) error {
					kb, err := DecodeKnowledgeBase(obj)
					if err != nil {
						return err
					}
					return ix.UpsertKnowledgeBase(ctx, kb)
				},
				ix.DeleteKnowledgeBase,
			},
		}
	}

	// MCPServers (ADR 0045, 0065), gated independently of knowledge bases: a
	// deployment may run MCP servers without any knowledge base, or vice
	// versa. Each exposed tool becomes a descriptor "<server>__<tool>" in the
	// Tools collection, the name every AgentRevision uses for it. MCPServers
	// live beside the Connection/Corpus CRs (one catalog namespace, ADR 0045),
	// so they are watched in the KB group.
	if mcpEnabled() {
		servers := newMCPServerIndex(ix)
		kbWatches = append(kbWatches, watchSpec{MCPServerGVR, servers.upsert, servers.delete})
	}

	groups := planWatchGroups(namespace, kbNamespace, catalogWatches, kbWatches)

	// One informer factory per group namespace. A factory is pinned to a single
	// namespace, so a distinct KB namespace needs a second one.
	factories := make([]dynamicinformer.DynamicSharedInformerFactory, len(groups))
	var handlersSynced []cache.InformerSynced
	for i, g := range groups {
		factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resyncPeriod, g.namespace, nil)
		for _, w := range g.watches {
			informer := factory.ForResource(w.gvr).Informer()
			reg, err := informer.AddEventHandler(eventHandler(ctx, w.gvr, w.upsert, w.delete))
			if err != nil {
				return fmt.Errorf("add %s event handler: %w", w.gvr.Resource, err)
			}
			handlersSynced = append(handlersSynced, reg.HasSynced)
		}
		factories[i] = factory
	}

	for _, factory := range factories {
		factory.Start(ctx.Done())
	}
	for i, factory := range factories {
		if err := waitForCacheSync(ctx, factory.WaitForCacheSync(ctx.Done())); err != nil {
			return err
		}
		resources := make([]string, 0, len(groups[i].watches))
		for _, w := range groups[i].watches {
			resources = append(resources, w.gvr.Resource)
		}
		log.Printf("catalog watch established: namespace=%s resources=%s", groups[i].namespace, strings.Join(resources, ","))
	}

	// Prune once every handler has indexed its initial list (a synced cache
	// alone does not mean the handlers have run), then once per resync, so a
	// record whose source went away while this process was down, or whose
	// delete failed, does not stay offered.
	if !cache.WaitForCacheSync(ctx.Done(), handlersSynced...) {
		return nil // shutting down
	}
	prune := func() {
		if err := ix.Prune(ctx); err != nil && ctx.Err() == nil {
			log.Printf("catalog prune failed (retried in %s): %v", resyncPeriod, err)
		}
	}
	prune()
	ticker := time.NewTicker(resyncPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			prune()
		}
	}
}

// RunEventTriggerWatch keeps an EventTriggerRegistry current from EventTrigger
// CRs (ADR 0048).
//
// Separate from RunWatch because the two have different consumers: the
// catalog sync process needs Qdrant and no triggers, while whichever process
// terminates inbound events needs triggers and no Qdrant. Folding triggers
// into RunWatch would make the trigger table depend on a vector store it
// never touches. Blocks until ctx is done.
func RunEventTriggerWatch(ctx context.Context, client dynamic.Interface, namespace string, reg *EventTriggerRegistry) error {
	return RunEventTriggerWatchNotify(ctx, client, namespace, reg, nil)
}

// RunEventTriggerWatchNotify is RunEventTriggerWatch, calling synced (when
// non-nil) once the initial list is indexed — so a process can refuse to
// serve until its table is populated rather than racing it.
func RunEventTriggerWatchNotify(ctx context.Context, client dynamic.Interface, namespace string, reg *EventTriggerRegistry, synced func()) error {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resyncPeriod, namespace, nil)

	informer := factory.ForResource(EventTriggerGVR).Informer()
	handler := eventHandler(ctx, EventTriggerGVR,
		func(_ context.Context, obj *unstructured.Unstructured) error {
			trigger, err := DecodeEventTrigger(obj)
			if err != nil {
				// An unreadable spec. Drop any previous version rather than
				// leave it dispatching: the operator's latest intent is "not
				// that", and a stale trigger matching events is worse than a
				// missing one, which is a clean no-op.
				reg.Delete(obj.GetName())
				return err
			}
			// A trigger whose CEL does not compile is upserted anyway, as a
			// descriptor that never matches — for the same reason.
			reg.Upsert(trigger)
			return nil
		},
		func(_ context.Context, name string) error {
			reg.Delete(name)
			return nil
		},
	)
	if _, err := informer.AddEventHandler(handler); err != nil {
		return fmt.Errorf("add %s event handler: %w", EventTriggerGVR.Resource, err)
	}

	factory.Start(ctx.Done())
	if err := waitForCacheSync(ctx, factory.WaitForCacheSync(ctx.Done())); err != nil {
		return err
	}
	log.Printf("event trigger watch established: namespace=%s triggers=%d", namespace, reg.Len())
	if synced != nil {
		synced()
	}

	<-ctx.Done()
	return nil
}

// waitForCacheSync turns the factory's per-resource sync map into an error,
// distinguishing "this informer never caught up" from "we were asked to shut
// down while it was still catching up".
//
// cache.WaitForCacheSync polls on a 100ms period and reports false the moment
// its stop channel closes, so a process told to stop during startup would
// otherwise log a cache failure it never had — an alarming, and wrong, last
// line in the log of an ordinary rollout.
func waitForCacheSync(ctx context.Context, synced map[schema.GroupVersionResource]bool) error {
	for gvr, ok := range synced {
		if ok {
			continue
		}
		if ctx.Err() != nil {
			return nil // shutting down, not failing
		}
		return fmt.Errorf("informer cache for %s never synced", gvr.Resource)
	}
	return nil
}

func eventHandler(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	upsert func(context.Context, *unstructured.Unstructured) error,
	del func(context.Context, string) error,
) cache.ResourceEventHandler {
	handleUpsert := func(obj any) {
		u, ok := obj.(*unstructured.Unstructured)
		if !ok {
			log.Printf("%s watch: unexpected object type %T", gvr.Resource, obj)
			return
		}
		if err := upsert(ctx, u); err != nil {
			log.Printf("%s watch: upsert %s failed: %v", gvr.Resource, u.GetName(), err)
			return
		}
		log.Printf("%s watch: indexed %s", gvr.Resource, u.GetName())
	}
	return cache.ResourceEventHandlerFuncs{
		AddFunc: handleUpsert,
		UpdateFunc: func(_, newObj any) {
			handleUpsert(newObj)
		},
		DeleteFunc: func(obj any) {
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			u, ok := obj.(*unstructured.Unstructured)
			if !ok {
				log.Printf("%s watch: unexpected delete object type %T", gvr.Resource, obj)
				return
			}
			if err := del(ctx, u.GetName()); err != nil {
				log.Printf("%s watch: delete %s failed: %v", gvr.Resource, u.GetName(), err)
				return
			}
			log.Printf("%s watch: removed %s", gvr.Resource, u.GetName())
		},
	}
}
