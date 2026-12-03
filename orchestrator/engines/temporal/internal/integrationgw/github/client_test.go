package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

type seenRequest struct {
	Method string
	URI    string // escaped path + "?" + raw query, as sent
	Header http.Header
	Body   string
}

// fakeAPI is a GitHub REST stand-in: handler answers each request, and every
// request is recorded. Requests whose call index (0-based) is in dropCalls
// fail at the transport, like a reset connection.
type fakeAPI struct {
	t         *testing.T
	server    *httptest.Server
	handler   func(call int, r *http.Request) (int, string)
	dropCalls map[int]bool

	mu    sync.Mutex
	calls []seenRequest
	n     atomic.Int32
}

func newFakeAPI(t *testing.T, handler func(call int, r *http.Request) (int, string)) *fakeAPI {
	t.Helper()
	f := &fakeAPI{t: t, handler: handler, dropCalls: map[int]bool{}}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		call := len(f.calls)
		f.calls = append(f.calls, seenRequest{Method: r.Method, URI: r.URL.RequestURI(), Header: r.Header.Clone(), Body: string(body)})
		f.mu.Unlock()
		status, resp := f.handler(call, r)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, resp)
	}))
	t.Cleanup(f.server.Close)
	return f
}

// sequence answers the i-th request with responses[i] (the last repeats).
func sequence(responses ...[2]any) func(int, *http.Request) (int, string) {
	return func(call int, _ *http.Request) (int, string) {
		if call >= len(responses) {
			call = len(responses) - 1
		}
		return responses[call][0].(int), responses[call][1].(string)
	}
}

func always(status int, body string) func(int, *http.Request) (int, string) {
	return sequence([2]any{status, body})
}

func (f *fakeAPI) RoundTrip(r *http.Request) (*http.Response, error) {
	n := int(f.n.Add(1)) - 1
	if f.dropCalls[n] {
		return nil, errors.New("ECONNRESET")
	}
	return http.DefaultTransport.RoundTrip(r)
}

func (f *fakeAPI) Calls() []seenRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]seenRequest(nil), f.calls...)
}

type sleepRecorder struct {
	mu    sync.Mutex
	waits []time.Duration
}

func (s *sleepRecorder) Sleep(_ context.Context, d time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waits = append(s.waits, d)
	return nil
}

func (s *sleepRecorder) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.waits)
}

func (f *fakeAPI) client(sleep *sleepRecorder) *Client {
	opts := ClientOptions{
		Auth:       githubapp.AuthConfig{GithubToken: "pat_123", GithubAPIURL: f.server.URL},
		HTTPClient: &http.Client{Transport: f},
	}
	if sleep != nil {
		opts.Sleep = sleep.Sleep
	}
	return NewClient(opts)
}

func jsonBody(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

var ctx = context.Background()

func TestConflictSweepReads(t *testing.T) {
	t.Run("SearchOpenPullRequests queries by author and splits repository_url", func(t *testing.T) {
		api := newFakeAPI(t, always(200, `{"items":[{"number":12,"repository_url":"https://api.github.com/repos/acme/widgets"},{"number":"x"}]}`))
		got, err := api.client(nil).SearchOpenPullRequests(ctx, "app/k5s-bot")
		require.NoError(t, err)
		assert.Equal(t, []PullRequestRef{{Owner: "acme", Repo: "widgets", Number: 12}}, got)
		call := api.Calls()[0]
		assert.Equal(t, "/search/issues?q=is%3Apr%20is%3Aopen%20archived%3Afalse%20author%3Aapp%2Fk5s-bot&per_page=100&sort=updated&order=desc", call.URI)
		decoded, _ := url.QueryUnescape(call.URI)
		assert.Contains(t, decoded, "/search/issues?q=is:pr is:open archived:false author:app/k5s-bot")
		assert.Equal(t, "Bearer pat_123", call.Header.Get("Authorization"))
		assert.Equal(t, "application/vnd.github+json", call.Header.Get("Accept"))
		assert.Equal(t, "2022-11-28", call.Header.Get("X-GitHub-Api-Version"))
	})

	t.Run("GetPullRequest maps merge state, refs, labels and assignees; nil on 404", func(t *testing.T) {
		api := newFakeAPI(t, sequence(
			[2]any{200, jsonBody(map[string]any{
				"state": "open", "draft": false, "title": "T", "html_url": "u", "mergeable": false, "mergeable_state": "dirty",
				"base": map[string]any{"ref": "main", "sha": "b"}, "head": map[string]any{"ref": "f", "sha": "h"},
				"labels": []any{map[string]any{"name": "ai-review"}}, "assignees": []any{map[string]any{"login": "alice", "id": 42}},
			})},
			[2]any{404, `{}`},
		))
		c := api.client(nil)
		got, err := c.GetPullRequest(ctx, "acme", "widgets", 12)
		require.NoError(t, err)
		f := false
		assert.Equal(t, &PullRequestState{
			Number: 12, State: "open", Draft: false, Title: "T", URL: "u", Mergeable: &f, MergeableState: "dirty",
			BaseRef: "main", BaseSHA: "b", HeadRef: "f", HeadSHA: "h",
			Labels: []string{"ai-review"}, Assignees: []Assignee{{Login: "alice", ID: 42}},
		}, got)
		assert.Equal(t, "/repos/acme/widgets/pulls/12", api.Calls()[0].URI)
		gone, err := c.GetPullRequest(ctx, "acme", "widgets", 13)
		require.NoError(t, err)
		assert.Nil(t, gone)
	})

	t.Run("GetPullRequest defaults: closed, unknown mergeability, empty lists", func(t *testing.T) {
		api := newFakeAPI(t, always(200, `{"state":"weird","assignees":[{"id":1},{"login":"bob"}]}`))
		got, err := api.client(nil).GetPullRequest(ctx, "acme", "widgets", 1)
		require.NoError(t, err)
		assert.Equal(t, "closed", got.State)
		assert.Nil(t, got.Mergeable)
		assert.Equal(t, "unknown", got.MergeableState)
		assert.Equal(t, []string{}, got.Labels)
		assert.Equal(t, []Assignee{{Login: "bob"}}, got.Assignees)
	})

	t.Run("ListOpenWork: open PRs, and open issues with any of the labels (not the PRs the issues endpoint also lists)", func(t *testing.T) {
		api := newFakeAPI(t, func(_ int, r *http.Request) (int, string) {
			uri := r.URL.RequestURI()
			switch {
			case strings.Contains(uri, "/pulls?"):
				return 200, `[{"number":12},{"number":14}]`
			case strings.Contains(uri, "labels=ai-triage"):
				return 200, `[{"number":9},{"number":12,"pull_request":{}},{"number":7}]`
			case strings.Contains(uri, "labels=ai-waiting"):
				return 200, `[{"number":3},{"number":9}]`
			}
			return 500, `{}`
		})
		got, err := api.client(nil).ListOpenWork(ctx, "acme", "widgets", []string{"ai-triage", "ai-waiting"})
		require.NoError(t, err)
		assert.Equal(t, OpenWork{PullRequests: []int{12, 14}, Issues: []int{3, 7, 9}}, got)
		assert.Equal(t, "/repos/acme/widgets/pulls?state=open&per_page=100", api.Calls()[0].URI)
	})

	t.Run("GetIssueState: open / closed / missing, and errors on other failures", func(t *testing.T) {
		api := newFakeAPI(t, sequence([2]any{200, `{"state":"open"}`}, [2]any{200, `{"state":"closed"}`}, [2]any{404, `{}`}, [2]any{410, `{}`}, [2]any{500, `{}`}))
		c := api.client(nil)
		for _, want := range []IssueState{IssueOpen, IssueClosed, IssueMissing, IssueMissing} {
			got, err := c.GetIssueState(ctx, "a", "b", 1)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		}
		_, err := c.GetIssueState(ctx, "a", "b", 1)
		require.ErrorContains(t, err, "GitHub GET /repos/a/b/issues/1 failed: 500")
	})

	t.Run("GetCommitChecks: check runs (filter=latest, paginated) and commit statuses on a commit; errors on failure", func(t *testing.T) {
		runs := make([]any, 100)
		for i := range runs {
			runs[i] = map[string]any{"id": i + 1, "name": fmt.Sprintf("job-%d", i+1), "status": "completed", "conclusion": "success", "app": map[string]any{"id": 15368}}
		}
		api := newFakeAPI(t, sequence(
			[2]any{200, jsonBody(map[string]any{"total_count": 101, "check_runs": runs})},
			[2]any{200, `{"total_count":101,"check_runs":[{"id":500,"name":"test","status":"in_progress","conclusion":null},{"bogus":true}]}`},
			[2]any{200, `{"state":"pending","total_count":1,"statuses":[{"context":"ci/legacy","state":"pending"}]}`},
		))
		got, err := api.client(nil).GetCommitChecks(ctx, "acme", "widgets", "abc123")
		require.NoError(t, err)
		require.Len(t, got.CheckRuns, 101)
		assert.Equal(t, CheckRunInfo{ID: 1, Name: "job-1", AppID: 15368, Status: "completed", Conclusion: "success"}, got.CheckRuns[0])
		assert.Equal(t, CheckRunInfo{ID: 500, Name: "test", Status: "in_progress"}, got.CheckRuns[100])
		assert.Equal(t, []CommitStatusInfo{{Context: "ci/legacy", State: "pending"}}, got.Statuses)
		var uris []string
		for _, c := range api.Calls() {
			uris = append(uris, c.URI)
		}
		assert.Equal(t, []string{
			"/repos/acme/widgets/commits/abc123/check-runs?filter=latest&per_page=100&page=1",
			"/repos/acme/widgets/commits/abc123/check-runs?filter=latest&per_page=100&page=2",
			"/repos/acme/widgets/commits/abc123/status?per_page=100&page=1",
		}, uris)

		failing := newFakeAPI(t, always(502, `{}`))
		_, err = failing.client(nil).GetCommitChecks(ctx, "acme", "widgets", "abc123")
		require.ErrorContains(t, err, "502")
	})

	t.Run("GetAssignmentActors: the latest assigned event's actor per assignee, across pages", func(t *testing.T) {
		assigned := func(assignee, actor string) any {
			return map[string]any{"event": "assigned", "assignee": map[string]any{"login": assignee}, "actor": map[string]any{"login": actor}}
		}
		page1 := []any{assigned("Alice", "k5s-bot[bot]"), assigned("bob", "k5s-bot[bot]")}
		for range 98 {
			page1 = append(page1, map[string]any{"event": "commented", "actor": map[string]any{"login": "x"}})
		}
		page2 := []any{assigned("bob", "triager"), map[string]any{"event": "unassigned", "assignee": map[string]any{"login": "alice"}, "actor": map[string]any{"login": "y"}}}
		api := newFakeAPI(t, sequence([2]any{200, jsonBody(page1)}, [2]any{200, jsonBody(page2)}))
		got, err := api.client(nil).GetAssignmentActors(ctx, "acme", "widgets", 12)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"alice": "k5s-bot[bot]", "bob": "triager"}, got)
		calls := api.Calls()
		require.Len(t, calls, 2)
		assert.Equal(t, "/repos/acme/widgets/issues/12/timeline?per_page=100&page=1", calls[0].URI)
		assert.Contains(t, calls[1].URI, "page=2")
	})
}

func TestPostIssueComment(t *testing.T) {
	t.Run("posts a marker-prefixed comment using the resolved token", func(t *testing.T) {
		api := newFakeAPI(t, always(201, ``))
		_, err := api.client(nil).PostIssueComment(ctx, "acme", "widgets", 42, "What branch should this target?")
		require.NoError(t, err)
		call := api.Calls()[0]
		assert.Equal(t, "POST", call.Method)
		assert.Equal(t, "/repos/acme/widgets/issues/42/comments", call.URI)
		assert.Equal(t, "Bearer pat_123", call.Header.Get("Authorization"))
		assert.Equal(t, "application/json", call.Header.Get("Content-Type"))
		assert.Equal(t, jsonBody(map[string]string{"body": ReplyMarker + "\nWhat branch should this target?"}), call.Body)
	})

	t.Run("errors with response detail on a non-2xx response", func(t *testing.T) {
		api := newFakeAPI(t, always(403, "forbidden"))
		_, err := api.client(nil).PostIssueComment(ctx, "acme", "widgets", 42, "hi")
		require.Error(t, err)
		assert.Regexp(t, `403.*forbidden`, err.Error())
	})

	t.Run("returns the new comment's id, or 0 when the response has none", func(t *testing.T) {
		for body, want := range map[string]int64{`{"id":987}`: 987, ``: 0, `{"id":"987"}`: 0, `{"id":1.5}`: 0, `{"id":9007199254740993}`: 0, `null`: 0} {
			api := newFakeAPI(t, always(201, body))
			got, err := api.client(nil).PostIssueComment(ctx, "acme", "widgets", 42, "hi")
			require.NoError(t, err)
			assert.Equal(t, want, got, body)
		}
	})
}

func TestUpdateIssueComment(t *testing.T) {
	t.Run("PATCHes the comment with a marker-prefixed body", func(t *testing.T) {
		api := newFakeAPI(t, always(200, `{}`))
		require.NoError(t, api.client(nil).UpdateIssueComment(ctx, "acme", "widgets", 987, "Starting.\n\nWatch live: x"))
		call := api.Calls()[0]
		assert.Equal(t, "PATCH", call.Method)
		assert.Equal(t, "/repos/acme/widgets/issues/comments/987", call.URI)
		assert.Equal(t, "Bearer pat_123", call.Header.Get("Authorization"))
		assert.Equal(t, jsonBody(map[string]string{"body": ReplyMarker + "\nStarting.\n\nWatch live: x"}), call.Body)
	})

	t.Run("errors with response detail on a non-2xx response", func(t *testing.T) {
		api := newFakeAPI(t, always(404, "Not Found"))
		err := api.client(nil).UpdateIssueComment(ctx, "acme", "widgets", 987, "hi")
		require.Error(t, err)
		assert.Regexp(t, `987.*404.*Not Found`, err.Error())
	})
}

func TestRemoveIssueLabel(t *testing.T) {
	t.Run("DELETEs the single label, URL-encoding its name", func(t *testing.T) {
		api := newFakeAPI(t, always(200, `[]`))
		require.NoError(t, api.client(nil).RemoveIssueLabel(ctx, "acme", "widgets", 42, "ai triage/pr"))
		call := api.Calls()[0]
		assert.Equal(t, "DELETE", call.Method)
		assert.Equal(t, "/repos/acme/widgets/issues/42/labels/ai%20triage%2Fpr", call.URI)
		assert.Equal(t, "Bearer pat_123", call.Header.Get("Authorization"))
		assert.Empty(t, call.Header.Get("Content-Type"))
	})

	// The label already being gone is the outcome this call wants, so a 404
	// is success: a human removing it mid-run must not fail the turn. It is
	// success on the FIRST try and never retried.
	t.Run("treats a 404 as immediate success, without retrying", func(t *testing.T) {
		api := newFakeAPI(t, always(404, "not found"))
		sleep := &sleepRecorder{}
		require.NoError(t, api.client(sleep).RemoveIssueLabel(ctx, "acme", "widgets", 42, "ai-triage"))
		assert.Len(t, api.Calls(), 1)
		assert.Zero(t, sleep.Count())
	})

	t.Run("errors with response detail on any other non-2xx response, after exhausting its retries", func(t *testing.T) {
		api := newFakeAPI(t, always(403, "forbidden"))
		err := api.client(&sleepRecorder{}).RemoveIssueLabel(ctx, "acme", "widgets", 42, "ai-triage")
		require.Error(t, err)
		assert.Regexp(t, `403.*forbidden`, err.Error())
		assert.Contains(t, err.Error(), `Failed to remove label "ai-triage"`)
		// Three attempts (the default), not one: the headline reliability fix.
		assert.Len(t, api.Calls(), 3)
	})

	// The core determinism fix: a transient non-404 failure must not strand
	// the label. The DELETE is retried with backoff and succeeds later.
	t.Run("retries a transient non-404 failure and succeeds, so the label is not stranded", func(t *testing.T) {
		api := newFakeAPI(t, sequence([2]any{502, "bad gateway"}, [2]any{500, "server error"}, [2]any{200, `[]`}))
		sleep := &sleepRecorder{}
		require.NoError(t, api.client(sleep).RemoveIssueLabel(ctx, "acme", "widgets", 42, "ai-triage"))
		assert.Len(t, api.Calls(), 3)
		// Linear backoff between attempts (twice, not after the final success).
		assert.Equal(t, []time.Duration{500 * time.Millisecond, time.Second}, sleep.waits)
	})

	// A dropped connection (mid-rollout reset) is retryable too.
	t.Run("retries a transport failure and succeeds", func(t *testing.T) {
		api := newFakeAPI(t, always(200, `[]`))
		api.dropCalls[0] = true
		require.NoError(t, api.client(&sleepRecorder{}).RemoveIssueLabel(ctx, "acme", "widgets", 42, "ai-triage"))
		assert.Equal(t, int32(2), api.n.Load())
		assert.Len(t, api.Calls(), 1, "only the second attempt reached the server")
	})

	t.Run("stops retrying once the context is done", func(t *testing.T) {
		api := newFakeAPI(t, always(503, "unavailable"))
		cctx, cancel := context.WithCancel(ctx)
		c := api.client(nil)
		c.opts.Sleep = func(context.Context, time.Duration) error { cancel(); return context.Canceled }
		err := c.RemoveIssueLabel(cctx, "acme", "widgets", 42, "ai-triage")
		require.ErrorIs(t, err, context.Canceled)
		assert.Contains(t, err.Error(), "503")
		assert.Len(t, api.Calls(), 1)
	})
}

func TestAddIssueLabelsAndAssignees(t *testing.T) {
	for _, tc := range []struct {
		field  string
		call   func(*Client, []string) error
		values []string
	}{
		{"labels", func(c *Client, v []string) error { return c.AddIssueLabels(ctx, "acme", "widgets", 12, v) }, []string{"ai-review", "factory"}},
		{"assignees", func(c *Client, v []string) error { return c.AddIssueAssignees(ctx, "acme", "widgets", 12, v) }, []string{"alice"}},
	} {
		t.Run("POSTs {"+tc.field+"} to the issue's endpoint", func(t *testing.T) {
			api := newFakeAPI(t, always(200, `[]`))
			require.NoError(t, tc.call(api.client(nil), tc.values))
			call := api.Calls()[0]
			assert.Equal(t, "POST", call.Method)
			assert.Equal(t, "/repos/acme/widgets/issues/12/"+tc.field, call.URI)
			assert.Equal(t, "Bearer pat_123", call.Header.Get("Authorization"))
			assert.Equal(t, jsonBody(map[string][]string{tc.field: tc.values}), call.Body)
		})
	}

	t.Run("retries a transient failure (5xx, dropped connection) like RemoveIssueLabel, then succeeds", func(t *testing.T) {
		api := newFakeAPI(t, sequence([2]any{502, "bad gateway"}, [2]any{200, `[]`}))
		api.dropCalls[1] = true
		require.NoError(t, api.client(&sleepRecorder{}).AddIssueLabels(ctx, "acme", "widgets", 12, []string{"ai-review"}))
		assert.Equal(t, int32(3), api.n.Load())
	})

	t.Run("errors after exhausting retries", func(t *testing.T) {
		api := newFakeAPI(t, always(503, "unavailable"))
		err := api.client(&sleepRecorder{}).AddIssueAssignees(ctx, "acme", "widgets", 12, []string{"alice"})
		require.Error(t, err)
		assert.Regexp(t, `503.*unavailable`, err.Error())
		assert.Contains(t, err.Error(), `Failed to add assignees ["alice"]`)
		assert.Len(t, api.Calls(), 3)
	})

	for _, status := range []int{404, 422} {
		t.Run(fmt.Sprintf("does not retry a %d (a deterministic refusal), and errors", status), func(t *testing.T) {
			api := newFakeAPI(t, always(status, "nope"))
			sleep := &sleepRecorder{}
			err := api.client(sleep).AddIssueLabels(ctx, "acme", "widgets", 12, []string{"x"})
			require.ErrorContains(t, err, fmt.Sprint(status))
			assert.Len(t, api.Calls(), 1)
			assert.Zero(t, sleep.Count())
		})
	}

	t.Run("sends nothing for an empty list", func(t *testing.T) {
		api := newFakeAPI(t, always(200, `[]`))
		require.NoError(t, api.client(nil).AddIssueLabels(ctx, "acme", "widgets", 12, nil))
		assert.Empty(t, api.Calls())
	})
}

func TestTokenResolutionFailureSurfaces(t *testing.T) {
	c := NewClient(ClientOptions{Auth: githubapp.AuthConfig{GithubAppID: "1", GithubAPIURL: "http://unused.invalid"}})
	_, err := c.GetIssueState(ctx, "a", "b", 1)
	require.ErrorContains(t, err, "Partial GitHub App configuration")
}

func TestEncodeURIComponent(t *testing.T) {
	assert.Equal(t, "ai%20triage%2Fpr", EncodeURIComponent("ai triage/pr"))
	assert.Equal(t, "-_.!~*'()", EncodeURIComponent("-_.!~*'()"))
	assert.Equal(t, "%3A%40%26%3D%2B%24%2C%3F%23%C3%A9", EncodeURIComponent(":@&=+$,?#é"))
}
