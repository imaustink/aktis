package catalog

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/cache"
)

// recorder is an upsert/delete pair whose next failures are scripted.
type recorder struct {
	mu       sync.Mutex
	fail     []error // returned by successive calls, then nil
	upserted []string
	deleted  []string
	calls    int
	done     chan struct{}
}

func newRecorder(fail ...error) *recorder {
	return &recorder{fail: fail, done: make(chan struct{}, 16)}
}

func (r *recorder) next() error {
	r.calls++
	if len(r.fail) == 0 {
		return nil
	}
	err := r.fail[0]
	r.fail = r.fail[1:]
	return err
}

func (r *recorder) upsert(_ context.Context, obj *unstructured.Unstructured) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	err := r.next()
	if err == nil {
		v, _, _ := unstructured.NestedString(obj.Object, "spec", "v")
		r.upserted = append(r.upserted, obj.GetName()+"="+v)
		r.done <- struct{}{}
	}
	return err
}

func (r *recorder) delete(_ context.Context, name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	err := r.next()
	if err == nil {
		r.deleted = append(r.deleted, name)
		r.done <- struct{}{}
	}
	return err
}

func (r *recorder) snapshot() (calls int, upserted, deleted []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls, append([]string(nil), r.upserted...), append([]string(nil), r.deleted...)
}

func obj(name, v string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"v": v}}}
	u.SetNamespace("ns")
	u.SetName(name)
	return u
}

func fastRetries(t *testing.T) {
	t.Helper()
	minD, maxD := retryMinDelay, retryMaxDelay
	retryMinDelay, retryMaxDelay = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { retryMinDelay, retryMaxDelay = minD, maxD })
}

func waitDone(t *testing.T, r *recorder) {
	t.Helper()
	select {
	case <-r.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the event was never applied")
	}
}

var errUnavailable = errors.New("qdrant unavailable")

func TestEventHandlerRetriesAFailedUpsertWithTheLatestObject(t *testing.T) {
	fastRetries(t)
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	rec := newRecorder(errUnavailable, errUnavailable)
	h := eventHandler(t.Context(), AgentGVR, store, rec.upsert, rec.delete)

	_ = store.Add(obj("a", "1"))
	h.OnAdd(obj("a", "1"), false)
	// The object moves on while the retries wait: the retry must apply the
	// store's current state, not the event it started from.
	_ = store.Update(obj("a", "2"))

	waitDone(t, rec)
	_, upserted, _ := rec.snapshot()
	if len(upserted) != 1 || upserted[0] != "a=2" {
		t.Fatalf("upserted %v, want [a=2]", upserted)
	}
}

func TestEventHandlerDoesNotRetryAPermanentFailure(t *testing.T) {
	fastRetries(t)
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	rec := newRecorder(permanent(errors.New("spec does not decode")))
	h := eventHandler(t.Context(), AgentGVR, store, rec.upsert, rec.delete)

	_ = store.Add(obj("a", "1"))
	h.OnAdd(obj("a", "1"), false)
	time.Sleep(100 * time.Millisecond) // several retry periods
	if calls, upserted, _ := rec.snapshot(); calls != 1 || len(upserted) != 0 {
		t.Fatalf("calls=%d upserted=%v, want one failed call and no retry", calls, upserted)
	}
}

func TestEventHandlerRetriesAFailedDeleteOnlyWhileTheObjectIsGone(t *testing.T) {
	fastRetries(t)
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	rec := newRecorder(errUnavailable)
	h := eventHandler(t.Context(), AgentGVR, store, rec.upsert, rec.delete)

	h.OnDelete(cache.DeletedFinalStateUnknown{Key: "ns/a", Obj: obj("a", "1")})
	waitDone(t, rec)
	if _, _, deleted := rec.snapshot(); len(deleted) != 1 || deleted[0] != "a" {
		t.Fatalf("deleted %v, want [a]", deleted)
	}

	// Recreated before the retry: the retry upserts it instead of deleting it.
	rec2 := newRecorder(errUnavailable)
	h2 := eventHandler(t.Context(), AgentGVR, store, rec2.upsert, rec2.delete)
	h2.OnDelete(obj("b", "1"))
	_ = store.Add(obj("b", "2"))
	waitDone(t, rec2)
	if _, upserted, deleted := rec2.snapshot(); len(deleted) != 0 || len(upserted) != 1 || upserted[0] != "b=2" {
		t.Fatalf("upserted=%v deleted=%v, want b=2 upserted and nothing deleted", upserted, deleted)
	}
}

func TestEventHandlerDropsARetryANewerEventSuperseded(t *testing.T) {
	fastRetries(t)
	retryMinDelay = 50 * time.Millisecond
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	rec := newRecorder(errUnavailable)
	h := eventHandler(t.Context(), AgentGVR, store, rec.upsert, rec.delete)

	_ = store.Add(obj("a", "1"))
	h.OnAdd(obj("a", "1"), false) // fails, retry pending
	_ = store.Update(obj("a", "2"))
	h.OnUpdate(obj("a", "1"), obj("a", "2")) // applies a=2 now
	waitDone(t, rec)
	time.Sleep(150 * time.Millisecond) // past the superseded retry
	if calls, upserted, _ := rec.snapshot(); calls != 2 || len(upserted) != 1 {
		t.Fatalf("calls=%d upserted=%v, want the superseded retry dropped", calls, upserted)
	}
}

// A retry whose upsert is slow must not land after a newer delete: the
// catalog would keep an object that no longer exists, and a resync never
// re-delivers a deleted one.
func TestEventHandlerSlowRetryDoesNotResurrectADeletedObject(t *testing.T) {
	fastRetries(t)
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	var mu sync.Mutex
	catalog := map[string]bool{}
	calls := 0
	inRetry := make(chan struct{})
	release := make(chan struct{})
	deleted := make(chan struct{})
	upsert := func(_ context.Context, o *unstructured.Unstructured) error {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		switch n {
		case 1:
			return errUnavailable
		case 2: // the retry: read v1, now stalls in the vector store
			close(inRetry)
			<-release
		}
		mu.Lock()
		catalog[o.GetName()] = true
		mu.Unlock()
		return nil
	}
	del := func(_ context.Context, name string) error {
		mu.Lock()
		delete(catalog, name)
		mu.Unlock()
		close(deleted)
		return nil
	}
	h := eventHandler(t.Context(), AgentGVR, store, upsert, del)

	_ = store.Add(obj("a", "1"))
	h.OnAdd(obj("a", "1"), false) // fails; retry scheduled
	<-inRetry
	_ = store.Delete(obj("a", "1"))
	go h.OnDelete(obj("a", "1"))
	time.Sleep(20 * time.Millisecond) // give an unserialized delete time to run first
	close(release)

	select {
	case <-deleted:
	case <-time.After(5 * time.Second):
		t.Fatal("the delete was never applied")
	}
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if catalog["a"] {
		t.Fatal("the slow retry wrote back an object deleted after it read it")
	}
}
