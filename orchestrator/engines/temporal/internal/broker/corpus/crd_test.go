package corpus

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

func regConnection(name string, spec map[string]any) map[string]any {
	base := map[string]any{
		"site": map[string]any{"baseURL": "https://wiki.example.com/wiki", "cloudId": "c1"},
		"secretEnv": []any{
			map[string]any{"name": ServiceTokenEnv, "secretRef": map[string]any{"name": "s", "key": "token"}},
		},
	}
	for k, v := range spec {
		base[k] = v
	}
	return connectionObj(name, base)
}

func regCorpus(name, connectionRef, space string) map[string]any {
	return corpusObj(name, map[string]any{"connectionRef": connectionRef, "scope": map[string]any{"space": space}})
}

type errorLog struct {
	mu     sync.Mutex
	corpus []string
}

func (l *errorLog) add(corpus string, _ error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.corpus = append(l.corpus, corpus)
}

func (l *errorLog) names() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.corpus...)
}

type secretRead struct{ namespace, name string }

type fixture struct {
	reg     *CRDRegistry
	client  *dynamicfake.FakeDynamicClient
	errors  *errorLog
	secrets *[]secretRead
}

func registryWith(t *testing.T, corpora, connections []map[string]any) fixture {
	t.Helper()
	corpusGVR, connGVR := GVRs("core.aktis.ai", "v1alpha1")
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{corpusGVR: "CorpusList", connGVR: "ConnectionList"})
	// Created through the client rather than seeded: the tracker would guess
	// "corpuses" as Corpus's plural.
	for _, seed := range []struct {
		gvr  schema.GroupVersionResource
		objs []map[string]any
	}{{connGVR, connections}, {corpusGVR, corpora}} {
		for _, o := range seed.objs {
			_, err := client.Resource(seed.gvr).Namespace("clients").
				Create(context.Background(), &unstructured.Unstructured{Object: o}, metav1.CreateOptions{})
			require.NoError(t, err)
		}
	}
	client.ClearActions()
	log := &errorLog{}
	var reads []secretRead
	var mu sync.Mutex
	reg := &CRDRegistry{
		Client:    client,
		Namespace: "clients",
		CorpusGVR: corpusGVR,
		ConnGVR:   connGVR,
		Secrets: func(_ context.Context, namespace, name string) (map[string][]byte, error) {
			mu.Lock()
			reads = append(reads, secretRead{namespace, name})
			mu.Unlock()
			return map[string][]byte{"token": []byte("svc")}, nil
		},
		Binder:  testBinder(),
		OnError: log.add,
	}
	return fixture{reg: reg, client: client, errors: log, secrets: &reads}
}

func names(bindings []*Binding) []string {
	out := []string{}
	for _, b := range bindings {
		out = append(out, b.Name)
	}
	sort.Strings(out)
	return out
}

func TestLoadAll(t *testing.T) {
	ctx := context.Background()

	t.Run("binds a Corpus by joining it to its Connection", func(t *testing.T) {
		f := registryWith(t, []map[string]any{regCorpus("globex", "bitovi-confluence", "GLOBEX")}, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))

		b := f.reg.Get("globex")
		require.NotNil(t, b)
		assert.Equal(t, "bitovi-confluence", b.Connection)
		assert.Equal(t, "confluence", b.Driver.Provider())
		assert.Equal(t, "svc", b.ServiceToken)
	})

	t.Run("loads Connections before Corpora", func(t *testing.T) {
		// The other order reports every Corpus as broken on a cold start and
		// then quietly fixes itself, which looks exactly like a flapping bug.
		f := registryWith(t, []map[string]any{regCorpus("globex", "bitovi-confluence", "GLOBEX")}, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))

		var listed []string
		for _, a := range f.client.Actions() {
			if a.GetVerb() == "list" {
				listed = append(listed, a.GetResource().Resource)
			}
		}
		assert.Equal(t, []string{"connections", "corpora"}, listed)
		assert.Empty(t, f.errors.names())
	})

	t.Run("omits a Corpus whose connectionRef does not resolve, and says why", func(t *testing.T) {
		f := registryWith(t, []map[string]any{regCorpus("dangling", "no-such-connection", "X")}, nil)
		require.NoError(t, f.reg.LoadAll(ctx))
		assert.Nil(t, f.reg.Get("dangling"))
		assert.Equal(t, []string{"dangling"}, f.errors.names())
	})

	t.Run("omits a broken Corpus rather than serving it degraded", func(t *testing.T) {
		f := registryWith(t,
			[]map[string]any{regCorpus("good", "bitovi-confluence", "A"), regCorpus("broken", "bitovi-confluence", "B")},
			[]map[string]any{regConnection("bitovi-confluence", map[string]any{"site": nil})})
		require.NoError(t, f.reg.LoadAll(ctx))
		// A half-built binding would answer with a driver pointed somewhere
		// unintended, and every scope check downstream would pass.
		assert.Empty(t, f.reg.List())
		assert.Len(t, f.errors.names(), 2)
	})

	t.Run("reads the Secret from the CORPUS's namespace, not a caller's", func(t *testing.T) {
		f := registryWith(t, []map[string]any{regCorpus("globex", "bitovi-confluence", "GLOBEX")}, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))
		// Otherwise the broker becomes a tool for reading any Secret in the cluster.
		assert.Equal(t, []secretRead{{"clients", "s"}}, *f.secrets)
	})
}

func TestCorporaFor(t *testing.T) {
	// A provider signs and delivers per integration, so one delivery has to
	// reach however many Corpora cover what changed (ADR 0043 §4).
	f := registryWith(t,
		[]map[string]any{regCorpus("eng", "bitovi-confluence", "ENG"), regCorpus("globex", "bitovi-confluence", "GLOBEX")},
		[]map[string]any{regConnection("bitovi-confluence", nil)})
	require.NoError(t, f.reg.LoadAll(context.Background()))
	assert.Equal(t, []string{"eng", "globex"}, names(f.reg.CorporaFor("bitovi-confluence")))
	assert.Empty(t, f.reg.CorporaFor("someone-else"))
}

func u(obj map[string]any) *unstructured.Unstructured { return &unstructured.Unstructured{Object: obj} }

func TestWatchEvents(t *testing.T) {
	ctx := context.Background()

	t.Run("binds a Corpus created after startup", func(t *testing.T) {
		f := registryWith(t, nil, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))
		f.reg.OnCorpus(ctx, Added, u(regCorpus("late", "bitovi-confluence", "LATE")))
		assert.NotNil(t, f.reg.Get("late"))
	})

	t.Run("binds a Corpus whose Connection arrives afterwards", func(t *testing.T) {
		// The ordering nobody controls: a Corpus applied before its Connection
		// is not broken, it is early.
		f := registryWith(t, []map[string]any{regCorpus("early", "bitovi-confluence", "E")}, nil)
		require.NoError(t, f.reg.LoadAll(ctx))
		assert.Nil(t, f.reg.Get("early"))

		f.reg.OnConnection(ctx, Added, u(regConnection("bitovi-confluence", nil)))
		assert.NotNil(t, f.reg.Get("early"))
	})

	t.Run("rebuilds every Corpus over an edited Connection", func(t *testing.T) {
		f := registryWith(t,
			[]map[string]any{regCorpus("globex", "bitovi-confluence", "GLOBEX"), regCorpus("eng", "bitovi-confluence", "ENG")},
			[]map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))
		require.Len(t, f.reg.List(), 2)

		// A tightened cap now excludes ENG. Without a rebuild the broker would
		// keep serving it on what the Connection used to say.
		f.reg.OnConnection(ctx, Modified, u(regConnection("bitovi-confluence", map[string]any{"allowedScopes": map[string]any{"spaces": []any{"GLOBEX"}}})))
		assert.Equal(t, []string{"globex"}, names(f.reg.List()))
	})

	t.Run("drops every Corpus when its Connection is deleted", func(t *testing.T) {
		f := registryWith(t, []map[string]any{regCorpus("globex", "bitovi-confluence", "GLOBEX")}, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))

		f.reg.OnConnection(ctx, Deleted, u(regConnection("bitovi-confluence", nil)))
		// There is no credential left to serve them with. The controller
		// blocks this deletion while Corpora exist, but the broker must not
		// depend on that having worked.
		assert.Nil(t, f.reg.Get("globex"))
		assert.NotNil(t, f.reg.Resource("globex"), "kept, so it rebinds if the Connection returns")
	})

	t.Run("drops a deleted Corpus immediately", func(t *testing.T) {
		f := registryWith(t, []map[string]any{regCorpus("globex", "bitovi-confluence", "GLOBEX")}, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))

		f.reg.OnCorpus(ctx, Deleted, u(regCorpus("globex", "bitovi-confluence", "GLOBEX")))
		assert.Nil(t, f.reg.Get("globex"))
		assert.Empty(t, f.reg.ListResources())
	})

	t.Run("does not rebind an unchanged object the informer re-delivers", func(t *testing.T) {
		corpus := regCorpus("globex", "bitovi-confluence", "GLOBEX")
		corpus["metadata"].(map[string]any)["resourceVersion"] = "7"
		f := registryWith(t, []map[string]any{corpus}, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))
		f.reg.OnCorpus(ctx, Added, u(corpus))
		assert.Len(t, *f.secrets, 1, "one Secret read, not two")
	})

	t.Run("retries an unchanged Corpus whose bind failed", func(t *testing.T) {
		// Applied with its Secret, but arriving first: the bind fails. The
		// informer's re-delivery of the SAME resourceVersion is the retry.
		corpus := regCorpus("globex", "bitovi-confluence", "GLOBEX")
		corpus["metadata"].(map[string]any)["resourceVersion"] = "7"
		f := registryWith(t, []map[string]any{corpus}, []map[string]any{regConnection("bitovi-confluence", nil)})
		secretThere := false
		f.reg.Secrets = func(context.Context, string, string) (map[string][]byte, error) {
			if !secretThere {
				return nil, errors.New("secrets \"s\" not found")
			}
			return map[string][]byte{"token": []byte("svc")}, nil
		}
		require.NoError(t, f.reg.LoadAll(ctx))
		require.Nil(t, f.reg.Get("globex"))

		secretThere = true
		f.reg.OnCorpus(ctx, Modified, u(corpus))
		assert.NotNil(t, f.reg.Get("globex"))
	})

	t.Run("re-binds a stale binding on re-delivery, picking up a rotated Secret", func(t *testing.T) {
		corpus := regCorpus("globex", "bitovi-confluence", "GLOBEX")
		corpus["metadata"].(map[string]any)["resourceVersion"] = "7"
		f := registryWith(t, []map[string]any{corpus}, []map[string]any{regConnection("bitovi-confluence", nil)})
		now := time.Unix(1_800_000_000, 0)
		f.reg.Now = func() time.Time { return now }
		require.NoError(t, f.reg.LoadAll(ctx))

		now = now.Add(DefaultResyncPeriod/2 - time.Second)
		f.reg.OnCorpus(ctx, Modified, u(corpus))
		assert.Len(t, *f.secrets, 1, "still fresh: skipped")

		now = now.Add(2 * time.Second)
		f.reg.OnCorpus(ctx, Modified, u(corpus))
		assert.Len(t, *f.secrets, 2, "stale: the Secret is read again")
	})

	t.Run("forgets the spec of a Corpus edited into an undecodable state", func(t *testing.T) {
		f := registryWith(t, []map[string]any{regCorpus("globex", "bitovi-confluence", "GLOBEX")}, []map[string]any{regConnection("bitovi-confluence", nil)})
		require.NoError(t, f.reg.LoadAll(ctx))
		require.NotNil(t, f.reg.Get("globex"))

		broken := corpusObj("globex", map[string]any{"connectionRef": "bitovi-confluence", "scope": "not an object"})
		f.reg.OnCorpus(ctx, Modified, u(broken))
		assert.Nil(t, f.reg.Get("globex"))
		assert.Nil(t, f.reg.Resource("globex"))

		// An edit to its Connection must not revive the old spec.
		f.reg.OnConnection(ctx, Modified, u(regConnection("bitovi-confluence", map[string]any{"site": map[string]any{"baseURL": "https://wiki.example.com/wiki", "cloudId": "c2"}})))
		assert.Nil(t, f.reg.Get("globex"))
	})
}

func TestWatchThroughInformers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := registryWith(t, nil, []map[string]any{regConnection("bitovi-confluence", nil)})
	watchStarted := make(chan struct{}, 2)
	f.client.PrependWatchReactor("*", func(action k8stesting.Action) (bool, watch.Interface, error) {
		watchStarted <- struct{}{}
		return false, nil, nil
	})
	require.NoError(t, f.reg.LoadAll(ctx))
	require.NoError(t, f.reg.Watch(ctx))
	for range 2 {
		select {
		case <-watchStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("informers never watched")
		}
	}

	// A Corpus created after startup arrives through the corpora informer.
	_, err := f.client.Resource(f.reg.CorpusGVR).Namespace("clients").
		Create(ctx, u(regCorpus("late", "bitovi-confluence", "LATE")), metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return f.reg.Get("late") != nil }, 5*time.Second, 20*time.Millisecond)

	// And its deletion.
	require.NoError(t, f.client.Resource(f.reg.CorpusGVR).Namespace("clients").Delete(ctx, "late", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool { return f.reg.Get("late") == nil }, 5*time.Second, 20*time.Millisecond)
}
