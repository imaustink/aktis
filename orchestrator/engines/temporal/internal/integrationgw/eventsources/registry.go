package eventsources

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
)

// Lookup is what the HTTP routes need: a usable source by name, or nothing.
type Lookup interface {
	// Get returns the usable source called name.
	Get(name string) (*Source, bool)
	// All returns every usable source -- the conflict sweeper walks these
	// (docs/adr/0055 §1).
	All() []*Source
}

func defaultLog(msg string) { log.Print(msg) }

// StaticRegistry is a fixed set of sources -- tests, and a deployment with no
// CRD namespace (empty).
type StaticRegistry struct {
	order   []*Source
	sources map[string]*Source
}

// NewStaticRegistry compiles resources, logging (through logf, or the
// standard logger when nil) and skipping each unusable one.
func NewStaticRegistry(resources []EventSource, logf func(string)) *StaticRegistry {
	if logf == nil {
		logf = defaultLog
	}
	r := &StaticRegistry{sources: map[string]*Source{}}
	for i := range resources {
		src, err := Compile(&resources[i])
		if err != nil {
			name := resources[i].Metadata.Name
			if name == "" {
				name = "<unnamed>"
			}
			logf(fmt.Sprintf("EventSource %s is unusable: %v", name, err))
			continue
		}
		if _, dup := r.sources[src.Name]; !dup {
			r.order = append(r.order, src)
		} else {
			for j, s := range r.order {
				if s.Name == src.Name {
					r.order[j] = src
				}
			}
		}
		r.sources[src.Name] = src
	}
	return r
}

// Get implements [Lookup].
func (r *StaticRegistry) Get(name string) (*Source, bool) {
	s, ok := r.sources[name]
	return s, ok
}

// All implements [Lookup], in the order the resources were given.
func (r *StaticRegistry) All() []*Source {
	return append([]*Source{}, r.order...)
}

// TableSpec says how a [Table] compiles one kind of custom resource.
type TableSpec[T any] struct {
	// Kind, for log lines ("EventSource").
	Kind string
	// Resource is the CRD's plural.
	Resource string
	// Compile turns an object into its usable form, or says why it is not.
	Compile func(*unstructured.Unstructured) (T, error)
	// UnusableNote is appended to the "is unusable" log line, e.g.
	// " (its routes answer 404)".
	UnusableNote string
}

// TableOptions locates the custom resources a [Table] mirrors.
type TableOptions struct {
	Client    dynamic.Interface
	Namespace string
	Group     string
	Version   string
	// Log receives one line per notable change; nil means the standard
	// logger.
	Log func(string)
}

// Table mirrors one namespaced custom resource through a client-go dynamic
// informer, compiling each object once, when seen.
//
// An object that fails to compile is dropped (not kept at its previous
// version): an operator who broke an object expects it to stop, not to keep
// running the last good copy.
//
// Deletions are never missed: the informer's reflector re-lists whenever its
// watch can't resume (410 Gone after a long disconnect) and reports each object
// that vanished meanwhile as a delete (DeletedFinalStateUnknown), so a revoked
// object stops being served without a restart.
type Table[T any] struct {
	opts    TableOptions
	spec    TableSpec[T]
	log     func(string)
	mu      sync.RWMutex
	entries map[string]T
	loaded  atomic.Bool
	cancel  context.CancelFunc
}

// NewTable returns a table that is empty until [Table.Start].
func NewTable[T any](opts TableOptions, spec TableSpec[T]) *Table[T] {
	logf := opts.Log
	if logf == nil {
		logf = defaultLog
	}
	return &Table[T]{opts: opts, spec: spec, log: logf, entries: map[string]T{}}
}

func (t *Table[T]) gvr() schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: t.opts.Group, Version: t.opts.Version, Resource: t.spec.Resource}
}

// Get returns the compiled object called name.
func (t *Table[T]) Get(name string) (T, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	v, ok := t.entries[name]
	return v, ok
}

// Values returns every compiled object, sorted by name.
func (t *Table[T]) Values() []T {
	t.mu.RLock()
	defer t.mu.RUnlock()
	names := make([]string, 0, len(t.entries))
	for n := range t.entries {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]T, len(names))
	for i, n := range names {
		out[i] = t.entries[n]
	}
	return out
}

// Loaded reports whether the first list has landed -- before that the table
// is empty because it is UNKNOWN, not because nothing exists.
func (t *Table[T]) Loaded() bool { return t.loaded.Load() }

// Start lists once and returns when the table holds that list, or the list's
// error if it can't (missing CRD, missing RBAC); afterwards it keeps the table
// current in the background until ctx is done or [Table.Stop] is called.
//
// The informer alone would retry a failing list forever; the explicit first
// list keeps "a failed initial list is fatal" -- starting with an empty table
// would 404 real deliveries with nothing in the logs explaining why.
func (t *Table[T]) Start(ctx context.Context) error {
	gvr := t.gvr()
	if _, err := t.opts.Client.Resource(gvr).Namespace(t.opts.Namespace).List(ctx, metav1.ListOptions{Limit: 1}); err != nil {
		return fmt.Errorf("list %s: %w", gvr.Resource, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	t.cancel = cancel
	// No periodic resync: it would only recompile unchanged objects and
	// repeat their "unusable" log lines.
	informer := dynamicinformer.NewFilteredDynamicInformer(t.opts.Client, gvr, t.opts.Namespace, 0, cache.Indexers{}, nil).Informer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    t.upsert,
		UpdateFunc: func(_, obj any) { t.upsert(obj) },
		DeleteFunc: t.remove,
	}); err != nil {
		cancel()
		return fmt.Errorf("add %s event handler: %w", gvr.Resource, err)
	}
	go informer.Run(runCtx.Done())
	if !cache.WaitForCacheSync(runCtx.Done(), informer.HasSynced) {
		cancel()
		if err := ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("informer cache for %s never synced", gvr.Resource)
	}
	t.loaded.Store(true)
	return nil
}

// Stop ends the background watch.
func (t *Table[T]) Stop() {
	if t.cancel != nil {
		t.cancel()
	}
}

func (t *Table[T]) upsert(obj any) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u.GetName() == "" {
		return
	}
	name := u.GetName()
	v, err := t.spec.Compile(u)
	t.mu.Lock()
	if err == nil {
		t.entries[name] = v
	} else {
		delete(t.entries, name)
	}
	t.mu.Unlock()
	if err != nil {
		t.log(fmt.Sprintf("%s %s is unusable%s: %v", t.spec.Kind, name, t.spec.UnusableNote, err))
	}
}

func (t *Table[T]) remove(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u.GetName() == "" {
		return
	}
	t.mu.Lock()
	_, existed := t.entries[u.GetName()]
	delete(t.entries, u.GetName())
	t.mu.Unlock()
	if existed {
		t.log(fmt.Sprintf("%s %s removed", t.spec.Kind, u.GetName()))
	}
}

// CRDRegistry keeps the usable EventSources of one namespace current from the
// cluster (see [Table]). A source that fails to compile is dropped and its
// routes answer 404.
type CRDRegistry struct {
	table *Table[*Source]
}

// NewCRDRegistry watches EventSources at group/version in namespace. Call
// [CRDRegistry.Start] before serving.
func NewCRDRegistry(opts TableOptions) *CRDRegistry {
	return &CRDRegistry{table: NewTable(opts, TableSpec[*Source]{
		Kind:         "EventSource",
		Resource:     Plural,
		Compile:      CompileUnstructured,
		UnusableNote: " (its routes answer 404)",
	})}
}

// Get implements [Lookup].
func (r *CRDRegistry) Get(name string) (*Source, bool) { return r.table.Get(name) }

// All implements [Lookup], sorted by name.
func (r *CRDRegistry) All() []*Source { return r.table.Values() }

// Loaded reports whether the first list has landed.
func (r *CRDRegistry) Loaded() bool { return r.table.Loaded() }

// Start lists once (returning that list's error, if any) and then keeps the
// registry current in the background; see [Table.Start].
func (r *CRDRegistry) Start(ctx context.Context) error { return r.table.Start(ctx) }

// Stop ends the background watch.
func (r *CRDRegistry) Stop() { r.table.Stop() }
