// Package credstoretest is an in-memory Kubernetes Secrets API for testing
// anything built on credstore.RecordStore.
//
// It is client-go's fake clientset (so 404/409 errors, label selectors and
// watch events behave like the API server's) plus what the credential-store
// tests need on top: one-shot failure injection and a readable call log.
// Reproducing the API server's ERROR shapes matters more than its happy path:
// a store's correctness is mostly about which failures it treats as "no such
// credential" and which it refuses to.
package credstoretest

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
)

var secretsResource = schema.GroupResource{Resource: "secrets"}

// Secrets is a fake Secrets API. Pass Client() (or CoreV1()) as
// credstore.Options.Client.
type Secrets struct {
	*fake.Clientset

	mu        sync.Mutex
	failNext  map[string]error
	failWatch error
}

// New returns an empty fake.
func New() *Secrets {
	f := &Secrets{Clientset: fake.NewClientset(), failNext: map[string]error{}}
	f.PrependReactor("*", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if err, ok := f.failNext[action.GetVerb()]; ok {
			delete(f.failNext, action.GetVerb())
			return true, nil, err
		}
		return false, nil, nil
	})
	f.PrependWatchReactor("secrets", func(action k8stesting.Action) (bool, watch.Interface, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.failWatch != nil {
			return true, nil, f.failWatch
		}
		return false, nil, nil
	})
	return f
}

// Client is the SecretsGetter a RecordStore takes.
func (f *Secrets) Client() corev1client.SecretsGetter { return f.CoreV1() }

// FailNext makes the next call with this client-go verb ("get", "list",
// "create", "update", "delete") fail with err, once.
func (f *Secrets) FailNext(verb string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext[verb] = err
}

// FailWatch makes every watch fail to start with err (nil restores watches),
// exercising a poll-only path.
func (f *Secrets) FailWatch(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failWatch = err
}

// Calls is every secrets call so far, in order, as "<verb>:<name>" (list:
// "<verb>:<labelSelector>"; watch: "watch:<fieldSelector>") -- lets a test
// assert create-then-update rather than two creates.
func (f *Secrets) Calls() []string {
	var out []string
	for _, a := range f.Actions() {
		if a.GetResource().Resource != "secrets" {
			continue
		}
		switch act := a.(type) {
		case k8stesting.CreateAction:
			out = append(out, a.GetVerb()+":"+nameOf(act.GetObject()))
		case k8stesting.UpdateAction:
			out = append(out, a.GetVerb()+":"+nameOf(act.GetObject()))
		case k8stesting.GetAction:
			out = append(out, a.GetVerb()+":"+act.GetName())
		case k8stesting.DeleteAction:
			out = append(out, a.GetVerb()+":"+act.GetName())
		case k8stesting.ListAction:
			out = append(out, a.GetVerb()+":"+act.GetListRestrictions().Labels.String())
		case k8stesting.WatchAction:
			out = append(out, a.GetVerb()+":"+act.GetWatchRestrictions().Fields.String())
		default:
			out = append(out, a.GetVerb())
		}
	}
	return out
}

// CountCalls counts Calls with the given verb.
func (f *Secrets) CountCalls(verb string) int {
	n := 0
	for _, c := range f.Calls() {
		if strings.HasPrefix(c, verb+":") || c == verb {
			n++
		}
	}
	return n
}

func nameOf(obj runtime.Object) string {
	if m, ok := obj.(metav1.Object); ok {
		return m.GetName()
	}
	return ""
}

// All returns every stored Secret in namespace, sorted by name.
func (f *Secrets) All(namespace string) []corev1.Secret {
	obj, err := f.Tracker().List(corev1.SchemeGroupVersion.WithResource("secrets"), corev1.SchemeGroupVersion.WithKind("Secret"), namespace)
	if err != nil {
		return nil
	}
	list := obj.(*corev1.SecretList)
	sort.Slice(list.Items, func(i, j int) bool { return list.Items[i].Name < list.Items[j].Name })
	return list.Items
}

// Get returns one stored Secret, or nil.
func (f *Secrets) Get(namespace, name string) *corev1.Secret {
	obj, err := f.Tracker().Get(corev1.SchemeGroupVersion.WithResource("secrets"), namespace, name)
	if err != nil {
		return nil
	}
	return obj.(*corev1.Secret)
}

// Put stores a Secret directly, bypassing any store (e.g. a corrupt or
// legacy record).
func (f *Secrets) Put(secret *corev1.Secret) error {
	return f.Tracker().Add(secret)
}

// Raw is every data value of the named Secret (any namespace) concatenated,
// for asserting that no plaintext token was stored.
func (f *Secrets) Raw(namespace, name string) string {
	s := f.Get(namespace, name)
	if s == nil {
		return ""
	}
	keys := make([]string, 0, len(s.Data))
	for k := range s.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s=%s\n", k, s.Data[k])
	}
	return b.String()
}

// OnlyName is the name of the single stored Secret in namespace; it errors
// unless exactly one exists.
func (f *Secrets) OnlyName(namespace string) (string, error) {
	all := f.All(namespace)
	if len(all) != 1 {
		return "", fmt.Errorf("expected exactly one stored Secret, found %d", len(all))
	}
	return all[0].Name, nil
}

// Forbidden is a 403 as the API server returns it.
func Forbidden(name string) error {
	return apierrors.NewForbidden(secretsResource, name, fmt.Errorf("forbidden"))
}

// NotFound is a 404 as the API server returns it.
func NotFound(name string) error { return apierrors.NewNotFound(secretsResource, name) }

// AlreadyExists is a 409 as the API server returns it.
func AlreadyExists(name string) error { return apierrors.NewAlreadyExists(secretsResource, name) }
