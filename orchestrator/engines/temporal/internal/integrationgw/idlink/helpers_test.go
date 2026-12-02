package idlink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// canned is one queued HTTP answer; err makes the round trip itself fail.
type canned struct {
	status int
	body   string
	err    error
}

type seenRequest struct {
	Method string
	URL    string
	Header http.Header
	Body   string
}

// queueTransport answers requests from a queue (the last entry repeats) and
// records them -- the vi.fn().mockResolvedValueOnce chains of the TS tests.
type queueTransport struct {
	mu    sync.Mutex
	queue []canned
	seen  []seenRequest
}

func newQueue(c ...canned) *queueTransport { return &queueTransport{queue: c} }

func (q *queueTransport) client() *http.Client { return &http.Client{Transport: q} }

func (q *queueTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.seen = append(q.seen, seenRequest{r.Method, r.URL.String(), r.Header.Clone(), string(body)})
	if len(q.queue) == 0 {
		return nil, errors.New("unexpected request to " + r.URL.String())
	}
	c := q.queue[0]
	if len(q.queue) > 1 {
		q.queue = q.queue[1:]
	}
	if c.err != nil {
		return nil, c.err
	}
	return &http.Response{
		StatusCode: c.status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(c.body)),
		Request:    r,
	}, nil
}

func (q *queueTransport) requests() []seenRequest {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]seenRequest(nil), q.seen...)
}

// memStore is the TS tests' in-memory IdentityLinkStore, optionally failing
// writes.
type memStore struct {
	mu         sync.Mutex
	records    map[string]LinkedCredential
	failWrites bool
	sets       int
}

func newMemStore() *memStore { return &memStore{records: map[string]LinkedCredential{}} }

func (m *memStore) Get(_ context.Context, provider, subject string) (*LinkedCredential, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.records[provider+"/"+subject]
	if !ok {
		return nil, nil
	}
	return &c, nil
}

func (m *memStore) Set(_ context.Context, provider, subject string, cred LinkedCredential) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failWrites {
		return errors.New("secret write failed")
	}
	m.sets++
	m.records[provider+"/"+subject] = cred
	return nil
}

func (m *memStore) WaitForCompletion(ctx context.Context, provider, subject string, _ time.Duration) (*LinkedCredential, error) {
	return m.Get(ctx, provider, subject)
}

func (m *memStore) Delete(_ context.Context, provider, subject string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.records, provider+"/"+subject)
	return nil
}

// logSink captures Logf lines.
type logSink struct {
	mu    sync.Mutex
	lines []string
}

func (l *logSink) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logSink) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}
