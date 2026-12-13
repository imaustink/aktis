package catalog

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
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
					return permanent(err)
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
					return permanent(err)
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
						return permanent(err)
					}
					return ix.UpsertCorpus(ctx, conn)
				},
				ix.DeleteCorpus,
			},
			{KnowledgeBaseGVR,
				func(ctx context.Context, obj *unstructured.Unstructured) error {
					kb, err := DecodeKnowledgeBase(obj)
					if err != nil {
						return permanent(err)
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
			reg, err := informer.AddEventHandler(eventHandler(ctx, w.gvr, informer.GetStore(), w.upsert, w.delete))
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
	handler := eventHandler(ctx, EventTriggerGVR, informer.GetStore(),
		func(_ context.Context, obj *unstructured.Unstructured) error {
			trigger, err := DecodeEventTrigger(obj)
			if err != nil {
				// An unreadable spec. Drop any previous version rather than
				// leave it dispatching: the operator's latest intent is "not
				// that", and a stale trigger matching events is worse than a
				// missing one, which is a clean no-op.
				reg.Delete(obj.GetName())
				return permanent(err)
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

// Bounds of the backoff between retries of a failed upsert or delete.
var (
	retryMinDelay = time.Second
	retryMaxDelay = time.Minute
)

// errPermanent marks a failure that retrying the same object cannot fix: a
// spec that does not decode, a revision that is not Ready. The object
// changing is what fixes it, and that arrives as a new event.
var errPermanent = errors.New("permanent")

// permanent marks err so eventHandler does not retry it.
func permanent(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w (%w)", err, errPermanent)
}

// eventHandler applies informer events to the catalog, and retries one that
// fails (unless permanently) until it succeeds or a newer event for the same
// object supersedes it.
//
// A failure is usually the vector store being unreachable for a moment: it
// restarts in the same rollout as this process. Logging and moving on left
// the object out of the catalog until the next resync, ten minutes later, so
// an Agent whose revision turned Ready in that window was "not visible" to
// every caller meanwhile. A retry re-reads the object from the informer's
// store, so it applies the latest state, and a delete is retried only while
// the object is still gone.
//
// Applies of one key are serialized, from the store read through the
// upsert or delete, and an apply a newer event has superseded does nothing.
// Otherwise a slow retry (the vector store is what makes retries happen)
// could read v1, lose the race to the delete that followed, and then write
// v1 back after it: a resync never re-delivers a deleted object, so it would
// stay in the catalog.
func eventHandler(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	store cache.Store,
	upsert func(context.Context, *unstructured.Unstructured) error,
	del func(context.Context, string) error,
) cache.ResourceEventHandler {
	r := &retrier{ctx: ctx, gen: map[string]uint64{}, locks: map[string]*keyLock{}}

	var apply func(key string, gen uint64, delay time.Duration)
	apply = func(key string, gen uint64, delay time.Duration) {
		unlock := r.lock(key)
		defer unlock()
		if !r.current(key, gen) {
			return // a newer event applies the latest state itself
		}
		obj, exists, err := store.GetByKey(key)
		if err != nil {
			log.Printf("%s watch: read %s from cache failed: %v", gvr.Resource, key, err)
			return
		}
		name := key
		if _, n, err := cache.SplitMetaNamespaceKey(key); err == nil {
			name = n
		}
		if !exists {
			if err := del(ctx, name); err != nil {
				r.failed(gvr, "delete", name, key, gen, delay, err, apply)
				return
			}
			log.Printf("%s watch: removed %s", gvr.Resource, name)
			r.forget(key, gen)
			return
		}
		u, ok := obj.(*unstructured.Unstructured)
		if !ok {
			log.Printf("%s watch: unexpected object type %T", gvr.Resource, obj)
			return
		}
		if err := upsert(ctx, u); err != nil {
			r.failed(gvr, "upsert", name, key, gen, delay, err, apply)
			return
		}
		log.Printf("%s watch: indexed %s", gvr.Resource, name)
	}
	handle := func(obj any) {
		key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
		if err != nil {
			log.Printf("%s watch: unexpected object type %T", gvr.Resource, obj)
			return
		}
		apply(key, r.bump(key), retryMinDelay)
	}
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    handle,
		UpdateFunc: func(_, newObj any) { handle(newObj) },
		DeleteFunc: handle,
	}
}

// retrier schedules retries of one key, dropping any that a newer event for
// the key has superseded.
type retrier struct {
	ctx   context.Context
	mu    sync.Mutex
	gen   map[string]uint64
	locks map[string]*keyLock
}

// keyLock serializes one key's applies; refs counts its holders and
// waiters, so the map holds only keys being applied.
type keyLock struct {
	mu   sync.Mutex
	refs int
}

// lock takes key's apply lock and returns its release.
func (r *retrier) lock(key string) func() {
	r.mu.Lock()
	l := r.locks[key]
	if l == nil {
		l = &keyLock{}
		r.locks[key] = l
	}
	l.refs++
	r.mu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		r.mu.Lock()
		if l.refs--; l.refs == 0 {
			delete(r.locks, key)
		}
		r.mu.Unlock()
	}
}

// bump records a new event for key and returns its generation.
func (r *retrier) bump(key string) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gen[key]++
	return r.gen[key]
}

// forget drops a deleted key's generation, unless a newer event arrived.
func (r *retrier) forget(key string, gen uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gen[key] == gen {
		delete(r.gen, key)
	}
}

func (r *retrier) current(key string, gen uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gen[key] == gen
}

// failed logs a failed apply and, unless it is permanent, retries it after
// delay, doubling the delay each time up to retryMaxDelay.
func (r *retrier) failed(
	gvr schema.GroupVersionResource, op, name, key string, gen uint64, delay time.Duration, err error,
	apply func(string, uint64, time.Duration),
) {
	if errors.Is(err, errPermanent) {
		log.Printf("%s watch: %s %s failed: %v", gvr.Resource, op, name, err)
		return
	}
	log.Printf("%s watch: %s %s failed, retrying in %s: %v", gvr.Resource, op, name, delay, err)
	next := min(delay*2, retryMaxDelay)
	go func() {
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-r.ctx.Done():
			return
		case <-t.C:
		}
		if r.current(key, gen) {
			apply(key, gen, next)
		}
	}()
}
