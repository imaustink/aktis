package eventsources

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

var testGVR = schema.GroupVersionResource{Group: "g.example", Version: "v1", Resource: Plural}

func fakeDynamic(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{testGVR: "EventSourceList"}, objs...)
}

func nsObj(o *unstructured.Unstructured) *unstructured.Unstructured {
	o.SetNamespace("ns")
	o.SetAPIVersion("g.example/v1")
	return o
}

type logSink struct {
	mu    sync.Mutex
	lines []string
}

func (l *logSink) log(m string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, m)
}

func (l *logSink) has(m string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, x := range l.lines {
		if x == m {
			return true
		}
	}
	return false
}

func TestCRDRegistryListsAndAppliesWatchEvents(t *testing.T) {
	client := fakeDynamic(nsObj(webhookObj("a", nil)), nsObj(webhookObj("b", nil)), nsObj(obj("broken", map[string]any{})))
	sink := &logSink{}
	reg := NewCRDRegistry(TableOptions{Client: client, Namespace: "ns", Group: "g.example", Version: "v1", Log: sink.log})
	assert.False(t, reg.Loaded())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, reg.Start(ctx))
	defer reg.Stop()
	assert.True(t, reg.Loaded())

	_, ok := reg.Get("a")
	assert.True(t, ok, "Start returns with the first list in the table")
	_, ok = reg.Get("broken")
	assert.False(t, ok)
	assert.True(t, sink.has("EventSource broken is unusable (its routes answer 404): exactly one of spec.webhook / spec.cron / spec.run / spec.conflicts must be set"))

	res := client.Resource(testGVR).Namespace("ns")
	_, err := res.Create(ctx, nsObj(webhookObj("c", nil)), metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, res.Delete(ctx, "a", metav1.DeleteOptions{}))
	// A broken edit makes the source unusable -- not the last good copy.
	_, err = res.Update(ctx, nsObj(webhookObj("b", map[string]any{"sender": sender(map[string]any{"loginFrom": ""})})), metav1.UpdateOptions{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, c := reg.Get("c")
		_, a := reg.Get("a")
		_, b := reg.Get("b")
		return c && !a && !b
	}, 5*time.Second, 10*time.Millisecond)
	assert.True(t, sink.has("EventSource a removed"))

	names := []string{}
	for _, s := range reg.All() {
		names = append(names, s.Name)
	}
	assert.Equal(t, []string{"c"}, names)

	// Fixing it brings it back.
	_, err = res.Update(ctx, nsObj(webhookObj("b", nil)), metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { _, b := reg.Get("b"); return b }, 5*time.Second, 10*time.Millisecond)
	assert.Len(t, reg.All(), 2)
}

func TestCRDRegistryWatchesOnlyItsNamespace(t *testing.T) {
	other := webhookObj("elsewhere", nil)
	other.SetNamespace("other")
	other.SetAPIVersion("g.example/v1")
	client := fakeDynamic(nsObj(webhookObj("mine", nil)), other)
	reg := NewCRDRegistry(TableOptions{Client: client, Namespace: "ns", Group: "g.example", Version: "v1", Log: func(string) {}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, reg.Start(ctx))
	_, ok := reg.Get("elsewhere")
	assert.False(t, ok)
	_, ok = reg.Get("mine")
	assert.True(t, ok)
}

// A failed initial list is fatal: starting with an empty table would 404
// real deliveries with nothing in the logs explaining why.
func TestCRDRegistryStartFailsWhenTheFirstListFails(t *testing.T) {
	client := fakeDynamic()
	client.PrependReactor("list", Plural, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("forbidden")
	})
	reg := NewCRDRegistry(TableOptions{Client: client, Namespace: "ns", Group: "g.example", Version: "v1", Log: func(string) {}})
	err := reg.Start(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "forbidden")
	assert.False(t, reg.Loaded())
}
