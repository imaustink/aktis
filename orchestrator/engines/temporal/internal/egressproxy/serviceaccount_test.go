package egressproxy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

func saAuth() *egressAuth {
	return &egressAuth{Header: "Authorization", Scheme: "bearer", ServiceAccountToken: &struct{}{}}
}

func (f *fakeStore) setPod(run string, p *runPod) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pods[testNS+"/"+run] = p
}

func TestServiceAccountToken(t *testing.T) {
	api := newUpstream(t)   // the cluster's API server, under its own CA
	other := newUpstream(t) // any other intercepted origin
	h := newHarnessWith(t, Config{UpstreamRoots: other.pool(), ClusterRoots: api.pool()}, nil)
	h.store.setSecret("s", "k", "secret")
	h.store.addPolicy("cluster",
		egressDestination{Origin: api.origin(), Auth: saAuth()},
		egressDestination{Origin: other.origin(), Auth: &egressAuth{Header: "Authorization", Scheme: "bearer", SecretKeyRef: &secretKeySelector{Name: "s", Key: "k"}}},
	)
	h.store.addRun("run-a", false, nil, "cluster")

	// No pod (yet): nothing to mint for, nothing sent.
	code, body := get(t, h.runClient("run-a"), api.URL+"/api", nil)
	if code != http.StatusBadGateway || !strings.Contains(body, "no running pod") || api.last() != nil || len(h.store.mints()) != 0 {
		t.Fatalf("no pod: got %d %q, mints %v", code, body, h.store.mints())
	}

	h.store.setPod("run-a", &runPod{Name: "run-a-x1", UID: "uid-1", ServiceAccount: "agent-sa"})

	// The origin is an IP (https://127.0.0.1:port), so the leaf the client
	// verifies against the egress CA must carry an IP SAN. Whatever the pod
	// sends in Authorization is replaced.
	code, body = get(t, h.runClient("run-a"), api.URL+"/api/v1/pods", map[string]string{"Authorization": "Bearer " + serviceAccountTokenPlaceholder})
	if code != 200 || body != "hello /api/v1/pods" {
		t.Fatalf("got %d %q", code, body)
	}
	if got := api.last().Get("Authorization"); got != "Bearer sa-token-agent-sa-1" {
		t.Fatalf("API server got %q", got)
	}
	if m := h.store.mints(); len(m) != 1 || m[0] != testNS+"/agent-sa/run-a-x1/uid-1 30m0s" {
		t.Fatalf("mints: %v", m)
	}
	if h.metrics.Get(`aktis_egress_injections_total{source="serviceAccountToken"}`) != 1 || h.metrics.Get("aktis_egress_serviceaccount_tokens_minted_total") != 1 {
		t.Fatal("injection or mint not counted")
	}

	// Cached: a new connection reuses the token.
	if code, _ := get(t, h.runClient("run-a"), api.URL+"/api", nil); code != 200 {
		t.Fatal(code)
	}
	if got := api.last().Get("Authorization"); got != "Bearer sa-token-agent-sa-1" || len(h.store.mints()) != 1 {
		t.Fatalf("not cached: %q, mints %v", got, h.store.mints())
	}

	// Only this auth kind gets the token: another origin gets its own credential.
	if code, _ := get(t, h.runClient("run-a"), other.URL+"/x", nil); code != 200 {
		t.Fatal(code)
	}
	if got := other.last().Get("Authorization"); got != "Bearer secret" || len(h.store.mints()) != 1 {
		t.Fatalf("other origin got %q, mints %v", got, h.store.mints())
	}

	// Refreshed before it expires.
	sat := h.server.creds.serviceAccounts
	sat.mu.Lock()
	sat.now = func() time.Time {
		return time.Now().Add(serviceAccountTokenTTL - serviceAccountTokenRefresh + time.Minute)
	}
	sat.mu.Unlock()
	if code, _ := get(t, h.runClient("run-a"), api.URL+"/api", nil); code != 200 {
		t.Fatal(code)
	}
	if got := api.last().Get("Authorization"); got != "Bearer sa-token-agent-sa-2" {
		t.Fatalf("not refreshed: %q", got)
	}
	sat.mu.Lock()
	sat.now = time.Now
	sat.mu.Unlock()

	// A replaced pod gets a token of its own, bound to it.
	h.store.setPod("run-a", &runPod{Name: "run-a-x2", UID: "uid-2", ServiceAccount: "agent-sa"})
	if code, _ := get(t, h.runClient("run-a"), api.URL+"/api", nil); code != 200 {
		t.Fatal(code)
	}
	if m := h.store.mints(); len(m) != 3 || m[2] != testNS+"/agent-sa/run-a-x2/uid-2 30m0s" {
		t.Fatalf("mints: %v", m)
	}
}

// newOwnCAUpstream is an upstream whose certificate comes from a CA of its
// own (every httptest TLS server shares one built-in certificate), returned
// with a pool trusting only that CA.
func newOwnCAUpstream(t *testing.T) (*upstream, *x509.CertPool) {
	t.Helper()
	certPEM, keyPEM, err := NewCA(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	ca, err := LoadCA(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.leaf("127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	u := &upstream{}
	u.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.seen = append(u.seen, r.Header.Clone())
		u.mu.Unlock()
		fmt.Fprintf(w, "hello %s", r.URL.Path)
	}))
	u.TLS = &tls.Config{Certificates: []tls.Certificate{*leaf}}
	u.StartTLS()
	t.Cleanup(u.Close)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	return u, pool
}

func TestServiceAccountTokenOnlyToTheCluster(t *testing.T) {
	api := newUpstream(t)
	impostor, impostorPool := newOwnCAUpstream(t)

	// The upstream's certificate is trusted as an ordinary upstream but not
	// by the cluster CA: the TLS handshake fails, so the token is never sent.
	h := newHarnessWith(t, Config{UpstreamRoots: impostorPool, ClusterRoots: api.pool()}, nil)
	h.store.addPolicy("cluster", egressDestination{Origin: impostor.origin(), Auth: saAuth()})
	h.store.addRun("run-a", false, nil, "cluster")
	h.store.setPod("run-a", &runPod{Name: "p", UID: "u", ServiceAccount: "sa"})
	if code, _ := get(t, h.runClient("run-a"), impostor.URL+"/api", nil); code != http.StatusBadGateway || impostor.last() != nil {
		t.Fatalf("got %d, upstream saw %v", code, impostor.last())
	}

	// No cluster CA configured: refused before anything is minted.
	h2 := newHarnessWith(t, Config{UpstreamRoots: api.pool()}, nil)
	h2.store.addPolicy("cluster", egressDestination{Origin: api.origin(), Auth: saAuth()})
	h2.store.addRun("run-a", false, nil, "cluster")
	h2.store.setPod("run-a", &runPod{Name: "p", UID: "u", ServiceAccount: "sa"})
	code, body := get(t, h2.runClient("run-a"), api.URL+"/api", nil)
	if code != http.StatusBadGateway || !strings.Contains(body, "cluster CA") || len(h2.store.mints()) != 0 || api.last() != nil {
		t.Fatalf("got %d %q, mints %v", code, body, h2.store.mints())
	}
}

func TestK8sStoreServiceAccountToken(t *testing.T) {
	cs := fake.NewSimpleClientset()
	var got *authenticationv1.TokenRequest
	var gotSA string
	cs.PrependReactor("create", "serviceaccounts", func(a k8stesting.Action) (bool, runtime.Object, error) {
		ca, ok := a.(k8stesting.CreateActionImpl)
		if !ok || a.GetSubresource() != "token" {
			return false, nil, nil
		}
		got = ca.GetObject().(*authenticationv1.TokenRequest).DeepCopy()
		gotSA = ca.Name
		out := got.DeepCopy()
		out.Status = authenticationv1.TokenRequestStatus{Token: "minted", ExpirationTimestamp: metav1.NewTime(time.Unix(2000000000, 0))}
		return true, out, nil
	})
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{podsByRun: func(obj any) ([]string, error) {
		return []string{obj.(*corev1.Pod).Labels[AgentRunLabel]}, nil
	}})
	for _, p := range []*corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "run-a-done", Namespace: testNS, UID: "u0", Labels: map[string]string{AgentRunLabel: "run-a"}}, Status: corev1.PodStatus{Phase: corev1.PodFailed}},
		{ObjectMeta: metav1.ObjectMeta{Name: "run-a-live", Namespace: testNS, UID: "u1", Labels: map[string]string{AgentRunLabel: "run-a"}}, Spec: corev1.PodSpec{ServiceAccountName: "agent-sa"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
	} {
		if err := pods.Add(p); err != nil {
			t.Fatal(err)
		}
	}
	s := &K8sStore{namespace: testNS, core: cs, pods: pods}

	if s.RunPod(testNS, "run-b") != nil || s.RunPod("elsewhere", "run-a") != nil {
		t.Fatal("a pod for a run without one")
	}
	pod := s.RunPod(testNS, "run-a")
	if pod == nil || *pod != (runPod{Name: "run-a-live", UID: "u1", ServiceAccount: "agent-sa"}) {
		t.Fatalf("RunPod = %+v", pod)
	}
	tok, exp, err := s.ServiceAccountToken(context.Background(), testNS, pod, 30*time.Minute)
	if err != nil || tok != "minted" || exp.Unix() != 2000000000 {
		t.Fatalf("got %q %v %v", tok, exp, err)
	}
	if gotSA != "agent-sa" {
		t.Fatalf("minted for %q", gotSA)
	}
	ref := got.Spec.BoundObjectRef
	if ref == nil || ref.Kind != "Pod" || ref.Name != "run-a-live" || string(ref.UID) != "u1" {
		t.Fatalf("not bound to the pod: %+v", ref)
	}
	if got.Spec.ExpirationSeconds == nil || *got.Spec.ExpirationSeconds != 1800 || len(got.Spec.Audiences) != 0 {
		t.Fatalf("spec: %+v", got.Spec)
	}
	if _, _, err := s.ServiceAccountToken(context.Background(), "elsewhere", pod, time.Hour); err == nil {
		t.Fatal("minted outside the served namespace")
	}
}

// blockingMints is a store whose TokenRequests for one pod wait for release.
type blockingMints struct {
	*fakeStore
	pod     string
	started chan struct{}
	release chan struct{}
}

func (b *blockingMints) ServiceAccountToken(ctx context.Context, ns string, pod *runPod, ttl time.Duration) (string, time.Time, error) {
	if pod.UID == b.pod {
		b.started <- struct{}{}
		<-b.release
	}
	return b.fakeStore.ServiceAccountToken(ctx, ns, pod, ttl)
}

// Dropping expired tokens never drops a pod's mint lock that is in use: a
// mint finishing for another pod must not let a second mint for a pod start
// alongside the first.
func TestServiceAccountTokenSweepKeepsLocksInUse(t *testing.T) {
	fs := newFakeStore()
	st := &blockingMints{fakeStore: fs, pod: "uid-p", started: make(chan struct{}, 4), release: make(chan struct{})}
	fs.setPod("run-p", &runPod{Name: "p", UID: "uid-p", ServiceAccount: "sa"})
	fs.setPod("run-q", &runPod{Name: "q", UID: "uid-q", ServiceAccount: "sa"})
	runP, runQ := fs.addRun("run-p", false, nil), fs.addRun("run-q", false, nil)
	s := newServiceAccountTokens(st)
	// P's token has expired, so a sweep would pick its key.
	s.tokens[testNS+"/sa/uid-p"] = cachedToken{token: "old", expires: time.Now().Add(-time.Minute)}

	var wg sync.WaitGroup
	mintP := func() {
		defer wg.Done()
		if _, err := s.token(context.Background(), runP); err != nil {
			t.Error(err)
		}
	}
	wg.Add(1)
	go mintP() // A: holds P's lock, blocked in the TokenRequest
	<-st.started
	if _, err := s.token(context.Background(), runQ); err != nil { // B: sweeps
		t.Fatal(err)
	}
	wg.Add(1)
	go mintP() // C: must wait for A, not mint alongside it
	select {
	case <-st.started:
		t.Fatal("a second mint for the pod started while the first was in flight")
	case <-time.After(200 * time.Millisecond):
	}
	close(st.release)
	wg.Wait()
	if n := len(fs.mints()); n != 2 {
		t.Fatalf("mints: %v, want one for each pod", fs.mints())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.inflight) != 0 {
		t.Fatalf("locks left behind: %v", s.inflight)
	}
}
