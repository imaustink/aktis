package egressproxy

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// Store is what the proxy reads from the cluster. The Kubernetes
// implementation serves the CRs and pods from informers and Secrets through
// a short-lived cache of uncached gets.
type Store interface {
	AgentRun(namespace, name string) (*agentRun, error)
	Revision(namespace, name string) (*agentRevision, error)
	// Policy returns nil, nil for a policy that does not exist.
	Policy(namespace, name string) (*egressPolicy, error)
	// IdentityProvider returns nil, nil for one that does not exist.
	IdentityProvider(namespace, name string) (*identityProvider, error)
	// PodIPs are the IPs of the run's pods (label core.aktis.ai/agentrun).
	PodIPs(namespace, run string) []string
	// SecretValue reads one Secret key.
	SecretValue(ctx context.Context, namespace, name, key string) ([]byte, error)
	// RunPod is the run's live (Pending or Running) pod, nil when it has none.
	RunPod(namespace, run string) *runPod
	// ServiceAccountToken mints a token for the pod's ServiceAccount through
	// the TokenRequest API, bound to the pod, with the API server's default
	// audience, valid for about ttl. Returns the token and when it expires.
	ServiceAccountToken(ctx context.Context, namespace string, pod *runPod, ttl time.Duration) (string, time.Time, error)
}

// runPod is the identity of a run's pod: what a ServiceAccount token is
// minted for and bound to.
type runPod struct {
	Name           string
	UID            string
	ServiceAccount string
}

// errNotFound marks a run or revision that does not exist.
type errNotFound struct{ what string }

func (e *errNotFound) Error() string { return e.what + " not found" }

const group, version = "core.aktis.ai", "v1alpha2"

var (
	agentRunsGVR         = schema.GroupVersionResource{Group: group, Version: version, Resource: "agentruns"}
	agentRevisionsGVR    = schema.GroupVersionResource{Group: group, Version: version, Resource: "agentrevisions"}
	egressPoliciesGVR    = schema.GroupVersionResource{Group: group, Version: version, Resource: "egresspolicies"}
	identityProvidersGVR = schema.GroupVersionResource{Group: group, Version: version, Resource: "identityproviders"}
)

// AgentRunLabel is on every agent pod, valued with its AgentRun's name.
const AgentRunLabel = "core.aktis.ai/agentrun"

// K8sStore is the informer-backed Store for one namespace.
type K8sStore struct {
	namespace string
	core      kubernetes.Interface
	listers   map[schema.GroupVersionResource]cache.GenericLister
	pods      cache.Indexer
	synced    []cache.InformerSynced
	secrets   *secretCache
	start     func(stop <-chan struct{})
}

const podsByRun = "byRun"

// NewK8sStore watches the CRs and agent pods in namespace. Run starts the
// informers.
func NewK8sStore(dyn dynamic.Interface, core kubernetes.Interface, namespace string, secretTTL time.Duration) *K8sStore {
	s := &K8sStore{
		namespace: namespace,
		core:      core,
		listers:   map[schema.GroupVersionResource]cache.GenericLister{},
		secrets:   &secretCache{ttl: secretTTL, entries: map[string]secretEntry{}},
	}
	df := dynamicinformer.NewFilteredDynamicSharedInformerFactory(dyn, 10*time.Minute, namespace, nil)
	for _, gvr := range []schema.GroupVersionResource{agentRunsGVR, agentRevisionsGVR, egressPoliciesGVR, identityProvidersGVR} {
		inf := df.ForResource(gvr)
		s.listers[gvr] = inf.Lister()
		s.synced = append(s.synced, inf.Informer().HasSynced)
	}
	pf := informers.NewSharedInformerFactoryWithOptions(core, 10*time.Minute, informers.WithNamespace(namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = AgentRunLabel }))
	podInf := pf.Core().V1().Pods().Informer()
	_ = podInf.AddIndexers(cache.Indexers{podsByRun: func(obj any) ([]string, error) {
		p, ok := obj.(*corev1.Pod)
		if !ok {
			return nil, nil
		}
		return []string{p.Labels[AgentRunLabel]}, nil
	}})
	s.pods = podInf.GetIndexer()
	s.synced = append(s.synced, podInf.HasSynced)
	s.start = func(stop <-chan struct{}) {
		df.Start(stop)
		pf.Start(stop)
	}
	return s
}

// Start starts the informers and waits for them to sync.
func (s *K8sStore) Start(ctx context.Context) error {
	s.start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), s.synced...) {
		return fmt.Errorf("egress proxy: informers did not sync")
	}
	return nil
}

func (s *K8sStore) get(gvr schema.GroupVersionResource, namespace, name string, out any) (bool, error) {
	if namespace != s.namespace {
		return false, nil
	}
	obj, err := s.listers[gvr].ByNamespace(namespace).Get(name)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return false, fmt.Errorf("unexpected %T", obj)
	}
	raw, err := json.Marshal(u.Object)
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal(raw, out)
}

func (s *K8sStore) AgentRun(namespace, name string) (*agentRun, error) {
	var r agentRun
	ok, err := s.get(agentRunsGVR, namespace, name, &r)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &errNotFound{"AgentRun " + namespace + "/" + name}
	}
	return &r, nil
}

func (s *K8sStore) Revision(namespace, name string) (*agentRevision, error) {
	var r agentRevision
	ok, err := s.get(agentRevisionsGVR, namespace, name, &r)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &errNotFound{"AgentRevision " + namespace + "/" + name}
	}
	return &r, nil
}

func (s *K8sStore) Policy(namespace, name string) (*egressPolicy, error) {
	var p egressPolicy
	ok, err := s.get(egressPoliciesGVR, namespace, name, &p)
	if err != nil || !ok {
		return nil, err
	}
	return &p, nil
}

func (s *K8sStore) IdentityProvider(namespace, name string) (*identityProvider, error) {
	var p identityProvider
	ok, err := s.get(identityProvidersGVR, namespace, name, &p)
	if err != nil || !ok {
		return nil, err
	}
	return &p, nil
}

func (s *K8sStore) PodIPs(namespace, run string) []string {
	if namespace != s.namespace {
		return nil
	}
	objs, _ := s.pods.ByIndex(podsByRun, run)
	var ips []string
	for _, o := range objs {
		p := o.(*corev1.Pod)
		if p.Status.Phase != corev1.PodRunning && p.Status.Phase != corev1.PodPending {
			continue
		}
		for _, ip := range p.Status.PodIPs {
			ips = append(ips, ip.IP)
		}
	}
	return ips
}

func (s *K8sStore) RunPod(namespace, run string) *runPod {
	if namespace != s.namespace {
		return nil
	}
	objs, _ := s.pods.ByIndex(podsByRun, run)
	var live []*corev1.Pod
	for _, o := range objs {
		p := o.(*corev1.Pod)
		if p.DeletionTimestamp == nil && (p.Status.Phase == corev1.PodRunning || p.Status.Phase == corev1.PodPending) {
			live = append(live, p)
		}
	}
	if len(live) == 0 {
		return nil
	}
	// A run's Job has backoffLimit 0, so normally one pod; pick deterministically.
	sort.Slice(live, func(i, j int) bool { return live[i].Name < live[j].Name })
	p := live[0]
	sa := p.Spec.ServiceAccountName
	if sa == "" {
		sa = "default"
	}
	return &runPod{Name: p.Name, UID: string(p.UID), ServiceAccount: sa}
}

func (s *K8sStore) ServiceAccountToken(ctx context.Context, namespace string, pod *runPod, ttl time.Duration) (string, time.Time, error) {
	if namespace != s.namespace {
		return "", time.Time{}, fmt.Errorf("namespace %q is not served", namespace)
	}
	secs := int64(ttl / time.Second)
	tr, err := s.core.CoreV1().ServiceAccounts(namespace).CreateToken(ctx, pod.ServiceAccount, &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			// No audiences: the API server's own.
			ExpirationSeconds: &secs,
			BoundObjectRef:    &authenticationv1.BoundObjectReference{APIVersion: "v1", Kind: "Pod", Name: pod.Name, UID: types.UID(pod.UID)},
		},
	}, metav1.CreateOptions{})
	if apierrors.IsForbidden(err) {
		return "", time.Time{}, fmt.Errorf("TokenRequest for ServiceAccount %s/%s: the proxy may not mint its tokens; list %q in the aktis chart's egress.tokenServiceAccounts: %w", namespace, pod.ServiceAccount, pod.ServiceAccount, err)
	}
	if err != nil {
		return "", time.Time{}, fmt.Errorf("TokenRequest for ServiceAccount %s/%s: %w", namespace, pod.ServiceAccount, err)
	}
	if tr.Status.Token == "" {
		return "", time.Time{}, fmt.Errorf("TokenRequest for ServiceAccount %s/%s returned no token", namespace, pod.ServiceAccount)
	}
	return tr.Status.Token, tr.Status.ExpirationTimestamp.Time, nil
}

func (s *K8sStore) SecretValue(ctx context.Context, namespace, name, key string) ([]byte, error) {
	return s.secrets.value(ctx, s.core, namespace, name, key)
}

// secretCache keeps Secrets for ttl: rotation is picked up within ttl with
// no restart, and the proxy needs only `get` on Secrets, never a
// namespace-wide list/watch of every credential.
type secretCache struct {
	ttl     time.Duration
	mu      sync.Mutex
	entries map[string]secretEntry
}

type secretEntry struct {
	data    map[string][]byte
	fetched time.Time
	missing bool
}

func (c *secretCache) value(ctx context.Context, core kubernetes.Interface, namespace, name, key string) ([]byte, error) {
	k := namespace + "/" + name
	c.mu.Lock()
	e, ok := c.entries[k]
	c.mu.Unlock()
	if !ok || time.Since(e.fetched) > c.ttl {
		sec, err := core.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			e = secretEntry{missing: true, fetched: time.Now()}
		case err != nil:
			return nil, fmt.Errorf("read Secret %s: %w", k, err)
		default:
			e = secretEntry{data: sec.Data, fetched: time.Now()}
		}
		c.mu.Lock()
		c.entries[k] = e
		c.mu.Unlock()
	}
	if e.missing {
		return nil, fmt.Errorf("Secret %s not found", k)
	}
	v, ok := e.data[key]
	if !ok || len(v) == 0 {
		return nil, fmt.Errorf("Secret %s has no key %q", k, key)
	}
	return v, nil
}
