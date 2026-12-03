package githubapp

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var (
	keyOnce    sync.Once
	testKey    *rsa.PrivateKey
	testKeyPEM string // PKCS#8
)

func rsaKey(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	keyOnce.Do(func() {
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			panic(err)
		}
		der, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			panic(err)
		}
		testKey = k
		testKeyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	})
	return testKey, testKeyPEM
}

// fixedNow is 1_700_000_000_000 ms, the instant the TS tests use.
var fixedNow = time.UnixMilli(1_700_000_000_000)

type recordedRequest struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   string
}

type cannedResponse struct {
	status int
	body   string
}

// fakeGitHub answers requests from a queue of canned responses (the last one
// repeats) and records every request it saw.
type fakeGitHub struct {
	mu        sync.Mutex
	server    *httptest.Server
	responses []cannedResponse
	requests  []recordedRequest
}

func newFakeGitHub(t *testing.T, responses ...cannedResponse) *fakeGitHub {
	t.Helper()
	f := &fakeGitHub{responses: responses}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.requests = append(f.requests, recordedRequest{Method: r.Method, Path: r.URL.Path, Query: r.URL.RawQuery, Header: r.Header.Clone(), Body: string(body)})
		resp := f.responses[0]
		if len(f.responses) > 1 {
			f.responses = f.responses[1:]
		}
		f.mu.Unlock()
		w.WriteHeader(resp.status)
		_, _ = io.WriteString(w, resp.body)
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeGitHub) URL() string { return f.server.URL }

func (f *fakeGitHub) Requests() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedRequest(nil), f.requests...)
}

func (f *fakeGitHub) only(t *testing.T) recordedRequest {
	t.Helper()
	reqs := f.Requests()
	require.Len(t, reqs, 1)
	return reqs[0]
}
