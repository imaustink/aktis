package corpus

import (
	"context"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
)

// Plurals of the two kinds a binding is built from.
const (
	CorpusPlural     = "corpora"
	ConnectionPlural = "connections"
)

// GVRs returns the Corpus and Connection resources in group/version
// (CRD_GROUP / CRD_VERSION, default core.aktis.ai/v1alpha2).
func GVRs(group, version string) (corpora, connections schema.GroupVersionResource) {
	return schema.GroupVersionResource{Group: group, Version: version, Resource: CorpusPlural},
		schema.GroupVersionResource{Group: group, Version: version, Resource: ConnectionPlural}
}

// SecretGetter returns one Secret's data (already base64-decoded, as client-go
// returns it).
type SecretGetter func(ctx context.Context, namespace, name string) (map[string][]byte, error)

// Phase is a watch event's kind.
type Phase string

const (
	Added    Phase = "ADDED"
	Modified Phase = "MODIFIED"
	Deleted  Phase = "DELETED"
)

// CRDRegistry serves the broker's bindings from Corpus custom resources and
// the Connections they draw from (ADR 0043).
//
// Both kinds are watched, because a binding depends on both: a Corpus supplies
// the scope and the roles, its Connection the driver, the address and the
// credential. A Connection edit — a rotated Secret reference, a tightened
// allowlist — has to rebuild every binding over it, or the broker keeps acting
// on what that Connection used to say.
//
// Bindings are built at load rather than per request: constructing one reads a
// Secret, and doing that on the request path would put a credential fetch in
// front of every probe.
//
// A Corpus that cannot be bound is OMITTED rather than served degraded, and
// the reason is reported. The request path then answers "unknown corpus",
// which is truthful — a half-built binding would answer with a driver pointed
// somewhere unintended, and every scope check downstream would pass because
// they would all be evaluated against wherever it was pointed.
type CRDRegistry struct {
	Client    dynamic.Interface
	Namespace string
	CorpusGVR schema.GroupVersionResource
	ConnGVR   schema.GroupVersionResource
	Secrets   SecretGetter
	Binder    Binder
	// OnError is told about a Corpus that could not be bound (or a watch
	// that failed, as "(watch <plural>)"). Reported rather than returned: one
	// broken Corpus must not take the others down.
	OnError func(corpus string, err error)
	// ResyncPeriod is how often the informers re-deliver every object
	// unchanged; DefaultResyncPeriod when zero. A re-delivery re-binds a
	// Corpus that has no binding (its Secret arrived late, or a read failed)
	// and, once its binding is older than half a period, a bound one too, so
	// a rotated credential Secret is picked up without a CR edit.
	ResyncPeriod time.Duration
	// Now is the clock binding ages are measured on; time.Now when nil.
	Now func() time.Time

	// upsertMu serializes rebuilds, which arrive from two informers.
	upsertMu sync.Mutex
	mu       sync.RWMutex
	bindings map[string]*Binding
	// boundAt is when each binding was made, for the re-delivery rule above.
	boundAt map[string]time.Time
	// corpora are the resources behind the bindings, kept because the sync
	// hand-off needs fields the binding deliberately does not carry — the
	// collection the controller published, and the reconcile interval.
	corpora     map[string]*Resource
	connections map[string]*Connection
}

func (r *CRDRegistry) init() {
	if r.bindings == nil {
		r.bindings = map[string]*Binding{}
		r.boundAt = map[string]time.Time{}
		r.corpora = map[string]*Resource{}
		r.connections = map[string]*Connection{}
	}
}

// DefaultResyncPeriod is ResyncPeriod's default.
const DefaultResyncPeriod = 5 * time.Minute

func (r *CRDRegistry) resyncPeriod() time.Duration {
	if r.ResyncPeriod > 0 {
		return r.ResyncPeriod
	}
	return DefaultResyncPeriod
}

func (r *CRDRegistry) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// freshlyBound reports whether name has a binding made less than half a
// resync period ago. Callers hold mu.
func (r *CRDRegistry) freshlyBound(name string) bool {
	if r.bindings[name] == nil {
		return false
	}
	return r.now().Sub(r.boundAt[name]) < r.resyncPeriod()/2
}

// dropBinding forgets name's binding. Callers hold mu.
func (r *CRDRegistry) dropBinding(name string) {
	delete(r.bindings, name)
	delete(r.boundAt, name)
}

func (r *CRDRegistry) report(corpus string, err error) {
	if r.OnError != nil {
		r.OnError(corpus, err)
	}
}

// Get implements Registry.
func (r *CRDRegistry) Get(name string) *Binding {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.bindings[name]
}

// List implements Registry.
func (r *CRDRegistry) List() []*Binding {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return sortedBindings(r.bindings)
}

// Resource is the Corpus CR behind a name (bound or not), for fields the
// binding does not carry; nil when unknown.
func (r *CRDRegistry) Resource(name string) *Resource {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.corpora[name]
}

// ListResources is every Corpus CR known, bound or not.
func (r *CRDRegistry) ListResources() []*Resource {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Resource, 0, len(r.corpora))
	for _, c := range r.corpora {
		out = append(out, c)
	}
	return out
}

// CorporaFor is every binding over one Connection, for webhook fan-out.
func (r *CRDRegistry) CorporaFor(connection string) []*Binding {
	var out []*Binding
	for _, b := range r.List() {
		if b.Connection == connection {
			out = append(out, b)
		}
	}
	return out
}

// LoadAll is the one-shot load, for startup.
func (r *CRDRegistry) LoadAll(ctx context.Context) error {
	r.mu.Lock()
	r.init()
	r.mu.Unlock()

	// Connections FIRST: a Corpus cannot be bound without the one it names,
	// and loading in the other order would report every Corpus as broken on a
	// cold start and then quietly fix itself.
	conns, err := r.Client.Resource(r.ConnGVR).Namespace(r.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list %s in %s: %w", ConnectionPlural, r.Namespace, err)
	}
	for i := range conns.Items {
		r.OnConnection(ctx, Added, &conns.Items[i])
	}
	corpora, err := r.Client.Resource(r.CorpusGVR).Namespace(r.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list %s in %s: %w", CorpusPlural, r.Namespace, err)
	}
	for i := range corpora.Items {
		r.OnCorpus(ctx, Added, &corpora.Items[i])
	}
	return nil
}

// Watch keeps the bindings current afterwards (ADR 0020), with an informer
// per kind — client-go's informers relist and rewatch on their own whenever
// the API server closes a watch, which the TypeScript broker had to do by
// hand. It returns once both informers have synced; they run until ctx ends.
func (r *CRDRegistry) Watch(ctx context.Context) error {
	r.mu.Lock()
	r.init()
	r.mu.Unlock()

	// The resync is what retries: an unchanged object re-delivered here
	// re-binds a Corpus left unbound, and a stale binding (see ResyncPeriod).
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(r.Client, r.resyncPeriod(), r.Namespace, nil)
	for _, w := range []struct {
		gvr    schema.GroupVersionResource
		handle func(context.Context, Phase, *unstructured.Unstructured)
	}{
		{r.ConnGVR, r.OnConnection},
		{r.CorpusGVR, r.OnCorpus},
	} {
		informer := factory.ForResource(w.gvr).Informer()
		handle, plural := w.handle, w.gvr.Resource
		if err := informer.SetWatchErrorHandlerWithContext(func(_ context.Context, _ *cache.Reflector, err error) {
			r.report("(watch "+plural+")", err)
		}); err != nil {
			return fmt.Errorf("watch %s: %w", plural, err)
		}
		if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc: func(obj any) {
				if u, ok := obj.(*unstructured.Unstructured); ok {
					handle(ctx, Added, u)
				}
			},
			UpdateFunc: func(_, obj any) {
				if u, ok := obj.(*unstructured.Unstructured); ok {
					handle(ctx, Modified, u)
				}
			},
			DeleteFunc: func(obj any) {
				if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
					obj = tomb.Obj
				}
				if u, ok := obj.(*unstructured.Unstructured); ok {
					handle(ctx, Deleted, u)
				}
			},
		}); err != nil {
			return fmt.Errorf("watch %s: %w", plural, err)
		}
	}
	factory.Start(ctx.Done())
	syncCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for gvr, ok := range factory.WaitForCacheSync(syncCtx.Done()) {
		if !ok && ctx.Err() == nil {
			return fmt.Errorf("informer cache for %s never synced", gvr.Resource)
		}
	}
	return nil
}

// OnCorpus applies one Corpus event.
func (r *CRDRegistry) OnCorpus(ctx context.Context, phase Phase, obj *unstructured.Unstructured) {
	name := obj.GetName()
	if name == "" {
		return
	}
	r.upsertMu.Lock()
	defer r.upsertMu.Unlock()

	if phase == Deleted {
		r.mu.Lock()
		r.init()
		r.dropBinding(name)
		delete(r.corpora, name)
		r.mu.Unlock()
		return
	}

	// The informer's initial list re-delivers what LoadAll just bound, so an
	// unchanged object with a fresh binding is skipped. Not one with NO
	// binding: its bind failed (a Secret not there yet, a transient read
	// error), and a re-delivery is the retry.
	r.mu.Lock()
	r.init()
	known := r.corpora[name]
	skip := known != nil && known.Metadata.ResourceVersion != "" &&
		known.Metadata.ResourceVersion == obj.GetResourceVersion() && r.freshlyBound(name)
	r.mu.Unlock()
	if skip {
		return
	}

	corpus, err := DecodeCorpus(obj)
	if err != nil {
		// Forget the spec as well as the binding: kept, the next event on
		// its Connection would re-bind it, reviving a scope or credential
		// the operator has just removed.
		r.mu.Lock()
		r.init()
		r.dropBinding(name)
		delete(r.corpora, name)
		r.mu.Unlock()
		r.report(name, err)
		return
	}
	r.upsertCorpus(ctx, corpus)
}

// OnConnection applies one Connection event, rebuilding every Corpus over it.
func (r *CRDRegistry) OnConnection(ctx context.Context, phase Phase, obj *unstructured.Unstructured) {
	name := obj.GetName()
	if name == "" {
		return
	}
	r.upsertMu.Lock()
	defer r.upsertMu.Unlock()

	r.mu.Lock()
	r.init()
	if phase == Deleted {
		delete(r.connections, name)
	} else {
		known := r.connections[name]
		if known != nil && known.Metadata.ResourceVersion != "" && known.Metadata.ResourceVersion == obj.GetResourceVersion() {
			r.mu.Unlock()
			return
		}
		conn, err := DecodeConnection(obj)
		if err != nil {
			delete(r.connections, name)
			r.mu.Unlock()
			r.report("(connection "+name+")", err)
			r.rebuildFor(ctx, name)
			return
		}
		r.connections[name] = conn
	}
	r.mu.Unlock()

	// Every Corpus over it is now describing a Connection that changed or
	// went away, so all of them are rebuilt. A deleted Connection drops them,
	// which is the correct answer: there is no credential to serve them with.
	r.rebuildFor(ctx, name)
}

// rebuildFor re-binds every Corpus over connection. Callers hold upsertMu.
func (r *CRDRegistry) rebuildFor(ctx context.Context, connection string) {
	r.mu.RLock()
	var over []*Resource
	for _, c := range r.corpora {
		if c.Spec.ConnectionRef == connection {
			over = append(over, c)
		}
	}
	r.mu.RUnlock()
	for _, c := range over {
		r.upsertCorpus(ctx, c)
	}
}

// upsertCorpus (re)binds one Corpus. Callers hold upsertMu.
func (r *CRDRegistry) upsertCorpus(ctx context.Context, corpus *Resource) {
	name := corpus.Metadata.Name

	// Recorded before the bind is attempted, so a Corpus whose Connection has
	// not arrived yet is rebuilt when it does rather than forgotten.
	r.mu.Lock()
	r.init()
	r.corpora[name] = corpus
	conn := r.connections[corpus.Spec.ConnectionRef]
	if conn == nil {
		r.dropBinding(name)
	}
	r.mu.Unlock()

	if conn == nil {
		r.report(name, fmt.Errorf("connectionRef %s does not resolve", corpus.Spec.ConnectionRef))
		return
	}

	binding, err := r.Binder.Bind(ctx, corpus, conn, r.secretReader(corpus))
	r.mu.Lock()
	if err != nil {
		// Drop rather than keep a previous binding: if the CR was edited into
		// an invalid state, continuing to serve the old one would keep using a
		// credential or scope the operator has just revoked.
		r.dropBinding(name)
	} else {
		r.bindings[name] = binding
		r.boundAt[name] = r.now()
	}
	r.mu.Unlock()
	if err != nil {
		r.report(name, err)
	}
}

// secretReader reads Secrets from the Corpus's OWN namespace, never a
// caller-supplied one. A Corpus reaching across namespaces for a credential
// would make the broker a tool for reading any Secret in the cluster.
func (r *CRDRegistry) secretReader(corpus *Resource) SecretReader {
	namespace := corpus.Metadata.Namespace
	if namespace == "" {
		namespace = r.Namespace
	}
	return func(ctx context.Context, secretName, key string) (string, error) {
		data, err := r.Secrets(ctx, namespace, secretName)
		if err != nil {
			return "", err
		}
		return string(data[key]), nil
	}
}
