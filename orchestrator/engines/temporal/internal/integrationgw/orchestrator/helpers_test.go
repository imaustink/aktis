package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// recorded is one request the scripted transport saw.
type recorded struct {
	Method  string
	URL     string
	Headers http.Header
	Body    string
}

// step answers one request: a response, or a transport error.
type step func(req *http.Request) (*http.Response, error)

// scripted is an http.RoundTripper answering requests from a script, like the
// TS tests' vi.fn().mockResolvedValueOnce(...) chains. Once the script runs
// out, the last step repeats (mockResolvedValue).
type scripted struct {
	mu    sync.Mutex
	steps []step
	calls []recorded
}

func (s *scripted) RoundTrip(req *http.Request) (*http.Response, error) {
	var body string
	if req.Body != nil {
		b, _ := io.ReadAll(req.Body)
		body = string(b)
	}
	s.mu.Lock()
	s.calls = append(s.calls, recorded{Method: req.Method, URL: req.URL.String(), Headers: req.Header.Clone(), Body: body})
	var st step
	if len(s.steps) > 1 {
		st, s.steps = s.steps[0], s.steps[1:]
	} else if len(s.steps) == 1 {
		st = s.steps[0]
	}
	s.mu.Unlock()
	if st == nil {
		return nil, errors.New("script exhausted")
	}
	return st(req)
}

func (s *scripted) Calls() []recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recorded(nil), s.calls...)
}

func respond(status int, body string) step {
	return func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}, Request: req}, nil
	}
}

func respondJSON(status int, v any) step {
	b, _ := json.Marshal(v)
	return respond(status, string(b))
}

func fail(msg string) step {
	return func(*http.Request) (*http.Response, error) { return nil, errors.New(msg) }
}

// hang blocks until the request's context ends, like a pod that accepted the
// connection and never answers.
func hang() step {
	return func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
}

func noSleep(context.Context, time.Duration) error { return nil }

func newTestClient(t *testing.T, s *scripted, mutate ...func(*Options)) *Client {
	t.Helper()
	o := Options{
		BaseURL:      "http://orchestrator:8081",
		Token:        StaticToken("tok"),
		PollInterval: time.Millisecond,
		PollTimeout:  time.Second,
		Sleep:        noSleep,
		HTTPClient:   &http.Client{Transport: s},
	}
	for _, m := range mutate {
		m(&o)
	}
	return New(o)
}

func decode(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatalf("decode %q: %v", s, err)
	}
	return m
}
