// Package github is the integration gateway's minimal GitHub REST client
// (replies, labels, assignees and the conflict-sweep / checks reads) plus the
// pure waitForChecks classification the run workflows use.
package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
)

// ReplyMarker is prefixed onto every comment this gateway posts. It lets
// identity resolution / webhook parsing detect and skip the gateway's own
// replies even where the sender-type/login check alone isn't reliable (e.g. a
// PAT-based bot without a distinct GitHub actor type): a second,
// belt-and-suspenders loop guard.
const ReplyMarker = "<!-- agent-controller:reply -->"

const (
	// DefaultRemoveLabelRetryAttempts and DefaultRemoveLabelRetryDelay are a
	// few attempts over a few seconds: a transient-blip retry, not a general
	// backoff policy.
	DefaultRemoveLabelRetryAttempts = 3
	DefaultRemoveLabelRetryDelay    = 500 * time.Millisecond

	// timelineMaxPages bounds GetAssignmentActors: 1000 events is far past
	// any factory PR's.
	timelineMaxPages = 10
	// checksMaxPages bounds each list GetCommitChecks reads (pages of 100):
	// far past any real CI matrix.
	checksMaxPages = 10
)

// ClientOptions configures a Client.
type ClientOptions struct {
	// Auth is the credential configuration; Auth.GithubAPIURL is the REST
	// base URL. A token is resolved (an App installation token minted, or the
	// PAT used) before every call, as the TS client did: nothing is cached.
	Auth githubapp.AuthConfig
	// HTTPClient defaults to http.DefaultClient.
	HTTPClient *http.Client
	// RemoveLabelRetryAttempts is how many times the label/assignee writes
	// attempt in total before giving up on a NON-404 failure (a transient
	// 5xx, a secondary-rate-limit 403, a dropped connection). Label removal
	// is the one GitHub call whose failure strands a trigger label (a human
	// then has to remove-then-re-add it by hand to run again), so unlike the
	// comment POST it gets a bounded retry rather than failing on the first
	// blip. 0 means DefaultRemoveLabelRetryAttempts.
	RemoveLabelRetryAttempts int
	// RemoveLabelRetryDelay is the base delay between attempts; it grows
	// linearly per attempt. 0 means DefaultRemoveLabelRetryDelay.
	RemoveLabelRetryDelay time.Duration
	// Sleep is the retry backoff; it defaults to a context-aware timer. Tests
	// pass a no-op to avoid real waits.
	Sleep func(ctx context.Context, d time.Duration) error
	// Now is the clock used to sign App JWTs; it defaults to time.Now.
	Now func() time.Time
}

// Client is a minimal GitHub REST client: it posts reply comments, manages
// trigger/status labels and assignees, and reads PR / checks state.
type Client struct {
	opts ClientOptions
}

// NewClient returns a Client, filling defaults into opts.
func NewClient(opts ClientOptions) *Client {
	if opts.HTTPClient == nil {
		opts.HTTPClient = http.DefaultClient
	}
	if opts.RemoveLabelRetryAttempts <= 0 {
		opts.RemoveLabelRetryAttempts = DefaultRemoveLabelRetryAttempts
	}
	if opts.RemoveLabelRetryDelay <= 0 {
		opts.RemoveLabelRetryDelay = DefaultRemoveLabelRetryDelay
	}
	if opts.Sleep == nil {
		opts.Sleep = sleepCtx
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &Client{opts: opts}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// PullRequestState is what the conflict sweep reads off a pull request
// (docs/adr/0055 §1).
type PullRequestState struct {
	Number int `json:"number"`
	// State is "open" or "closed".
	State string `json:"state"`
	Draft bool   `json:"draft"`
	Title string `json:"title"`
	URL   string `json:"url"`
	// Mergeable is nil until GitHub has computed it (it does so lazily, right
	// after the base moved).
	Mergeable *bool `json:"mergeable"`
	// MergeableState "dirty" means merge conflicts.
	MergeableState string     `json:"mergeableState"`
	BaseRef        string     `json:"baseRef"`
	BaseSHA        string     `json:"baseSha"`
	HeadRef        string     `json:"headRef"`
	HeadSHA        string     `json:"headSha"`
	Labels         []string   `json:"labels"`
	Assignees      []Assignee `json:"assignees"`
}

// Assignee is one assignee of an issue or pull request.
type Assignee struct {
	Login string `json:"login"`
	// ID is 0 when GitHub did not report one.
	ID int64 `json:"id,omitempty"`
}

// PullRequestRef identifies one pull request.
type PullRequestRef struct {
	Owner  string `json:"owner"`
	Repo   string `json:"repo"`
	Number int    `json:"number"`
}

// IssueState is whether an issue or pull request is open, closed or gone.
type IssueState string

// The IssueState values.
const (
	IssueOpen    IssueState = "open"
	IssueClosed  IssueState = "closed"
	IssueMissing IssueState = "missing"
)

// OpenWork is a repository's open work (docs/adr/0055 §3).
type OpenWork struct {
	PullRequests []int `json:"pullRequests"`
	Issues       []int `json:"issues"`
}

// CommitChecks are the check runs and legacy statuses on one commit.
type CommitChecks struct {
	CheckRuns []CheckRunInfo     `json:"checkRuns"`
	Statuses  []CommitStatusInfo `json:"statuses"`
}

// PostIssueComment posts a ReplyMarker-prefixed comment and returns its id,
// for a later UpdateIssueComment. The id is 0 when the response body doesn't
// carry one; the comment was still posted.
func (c *Client) PostIssueComment(ctx context.Context, owner, repo string, issueNumber int, body string) (int64, error) {
	token, err := c.token(ctx)
	if err != nil {
		return 0, err
	}
	payload, _ := json.Marshal(map[string]string{"body": ReplyMarker + "\n" + body})
	res, err := c.send(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/%s/issues/%d/comments", owner, repo, issueNumber), token, payload)
	if err != nil {
		return 0, err
	}
	if !res.ok() {
		return 0, fmt.Errorf("Failed to post issue comment: %d %s", res.status, res.body)
	}
	var parsed struct {
		ID any `json:"id"`
	}
	if json.Unmarshal(res.body, &parsed) != nil {
		return 0, nil
	}
	if id, ok := safeInteger(parsed.ID); ok {
		return id, nil
	}
	return 0, nil
}

// UpdateIssueComment replaces the body of a comment this client posted,
// keeping the ReplyMarker loop guard.
func (c *Client) UpdateIssueComment(ctx context.Context, owner, repo string, commentID int64, body string) error {
	token, err := c.token(ctx)
	if err != nil {
		return err
	}
	payload, _ := json.Marshal(map[string]string{"body": ReplyMarker + "\n" + body})
	res, err := c.send(ctx, http.MethodPatch, fmt.Sprintf("/repos/%s/%s/issues/comments/%d", owner, repo, commentID), token, payload)
	if err != nil {
		return err
	}
	if !res.ok() {
		return fmt.Errorf("Failed to update issue comment %d: %d %s", commentID, res.status, res.body)
	}
	return nil
}

// RemoveIssueLabel removes one label from an issue or pull request (one
// number space, one labels endpoint). It runs once a label-triggered run
// finishes so the same label can simply be re-applied to run again: GitHub
// emits no `labeled` event for a label already present.
//
// A 404 is success: the label already being gone (a human removed it
// mid-run, or two runs raced) is the desired end state.
//
// A non-404 failure is RETRIED a bounded number of times with a short linear
// backoff, because this call's one-shot failure was the headline bug: the
// trigger label was only removed "about 3/4 of the time", stranding it so a
// re-apply emitted no `labeled` event. The operation is idempotent (a 404 on
// a later attempt is success), so retrying is always safe. A durable
// reconciling sweep is the backstop for what this retry cannot reach (the
// process dying before it ran at all).
func (c *Client) RemoveIssueLabel(ctx context.Context, owner, repo string, issueNumber int, label string) error {
	token, err := c.token(ctx)
	if err != nil {
		return err
	}
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/labels/%s", owner, repo, issueNumber, EncodeURIComponent(label))
	return c.withRetry(ctx, fmt.Sprintf("remove label \"%s\"", label),
		func() (response, error) { return c.send(ctx, http.MethodDelete, path, token, nil) },
		func(status int) retryVerdict {
			if status == http.StatusNotFound {
				return verdictDone
			}
			return verdictRetry
		})
}

// AddIssueLabels adds labels to an issue or PR (reply.github.addLabels,
// docs/adr/0052 §3), the factory's status markers. It has the same bounded
// retry as RemoveIssueLabel (a lost add would leave the PR showing the wrong
// stage; re-adding is a no-op, so retrying is safe). A 404/422 is final.
// An empty list sends nothing.
func (c *Client) AddIssueLabels(ctx context.Context, owner, repo string, issueNumber int, labels []string) error {
	return c.postIssueField(ctx, owner, repo, issueNumber, "labels", labels)
}

// AddIssueAssignees assigns logins to an issue or PR (reply.github.assignees,
// docs/adr/0052 §3), e.g. the factory's handoff to the human. Same retry
// policy as AddIssueLabels. GitHub silently skips a login that can't be
// assigned, so success does not prove the assignment happened.
func (c *Client) AddIssueAssignees(ctx context.Context, owner, repo string, issueNumber int, assignees []string) error {
	return c.postIssueField(ctx, owner, repo, issueNumber, "assignees", assignees)
}

var repoURLPattern = regexp.MustCompile(`/repos/([^/]+)/([^/]+)$`)

// SearchOpenPullRequests lists open, non-archived pull requests by author (a
// search author: qualifier, e.g. "app/k5s-bot") across every repository the
// credential can see: the conflict sweep's candidates (docs/adr/0055 §1).
// One page of 100: more open bot PRs than that is a backlog no sweep should
// be resyncing anyway.
func (c *Client) SearchOpenPullRequests(ctx context.Context, author string) ([]PullRequestRef, error) {
	q := "is:pr is:open archived:false author:" + author
	body, err := c.getJSON(ctx, "/search/issues?q="+EncodeURIComponent(q)+"&per_page=100&sort=updated&order=desc", false)
	if err != nil {
		return nil, err
	}
	out := []PullRequestRef{}
	rec, _ := body.(map[string]any)
	items, _ := rec["items"].([]any)
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		number, okN := item["number"].(float64)
		repoURL, okU := item["repository_url"].(string)
		if !okN || !okU {
			continue
		}
		if m := repoURLPattern.FindStringSubmatch(repoURL); m != nil {
			out = append(out, PullRequestRef{Owner: m[1], Repo: m[2], Number: int(number)})
		}
	}
	return out, nil
}

// GetPullRequest reads one pull request's merge state, labels and assignees
// (docs/adr/0055 §1). It returns nil, nil when the PR is gone (404/410).
func (c *Client) GetPullRequest(ctx context.Context, owner, repo string, number int) (*PullRequestState, error) {
	raw, err := c.getJSON(ctx, fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, repo, number), true)
	if err != nil {
		return nil, err
	}
	body, ok := raw.(map[string]any)
	if !ok {
		return nil, nil
	}
	base, _ := body["base"].(map[string]any)
	head, _ := body["head"].(map[string]any)
	pr := &PullRequestState{
		Number:         number,
		State:          "closed",
		Draft:          body["draft"] == true,
		Title:          str(body["title"], ""),
		URL:            str(body["html_url"], ""),
		MergeableState: str(body["mergeable_state"], "unknown"),
		BaseRef:        str(base["ref"], ""),
		BaseSHA:        str(base["sha"], ""),
		HeadRef:        str(head["ref"], ""),
		HeadSHA:        str(head["sha"], ""),
		Labels:         []string{},
		Assignees:      []Assignee{},
	}
	if body["state"] == "open" {
		pr.State = "open"
	}
	if m, ok := body["mergeable"].(bool); ok {
		pr.Mergeable = &m
	}
	labels, _ := body["labels"].([]any)
	for _, l := range labels {
		if rec, ok := l.(map[string]any); ok {
			if name, ok := rec["name"].(string); ok {
				pr.Labels = append(pr.Labels, name)
			}
		}
	}
	assignees, _ := body["assignees"].([]any)
	for _, a := range assignees {
		rec, ok := a.(map[string]any)
		if !ok {
			continue
		}
		login, ok := rec["login"].(string)
		if !ok {
			continue
		}
		as := Assignee{Login: login}
		if id, ok := rec["id"].(float64); ok {
			as.ID = int64(id)
		}
		pr.Assignees = append(pr.Assignees, as)
	}
	return pr, nil
}

// GetAssignmentActors reports who most recently assigned each login to an
// issue or pull request, from its timeline's `assigned` events: assignee
// login (lowercased) -> the actor's login. The conflict sweep only runs as an
// assignee the App itself assigned (docs/adr/0055 §1), since anyone with
// triage access can set assignees. Reads up to 10 pages of 100.
func (c *Client) GetAssignmentActors(ctx context.Context, owner, repo string, number int) (map[string]string, error) {
	out := map[string]string{}
	for page := 1; page <= timelineMaxPages; page++ {
		raw, err := c.getJSON(ctx, fmt.Sprintf("/repos/%s/%s/issues/%d/timeline?per_page=100&page=%d", owner, repo, number, page), true)
		if err != nil {
			return nil, err
		}
		items, _ := raw.([]any)
		for _, it := range items {
			item, ok := it.(map[string]any)
			if !ok || item["event"] != "assigned" {
				continue
			}
			assignee, _ := item["assignee"].(map[string]any)
			actor, _ := item["actor"].(map[string]any)
			a, _ := assignee["login"].(string)
			b, _ := actor["login"].(string)
			// Chronological: a later assignment overwrites an earlier one.
			if a != "" && b != "" {
				out[strings.ToLower(a)] = b
			}
		}
		if len(items) < 100 {
			break
		}
	}
	return out, nil
}

// GetIssueState reports whether an issue or pull request (one number space)
// is open, closed, or gone: what a held waitUntilClosed completion waits on
// (docs/adr/0055 §2).
func (c *Client) GetIssueState(ctx context.Context, owner, repo string, number int) (IssueState, error) {
	raw, err := c.getJSON(ctx, fmt.Sprintf("/repos/%s/%s/issues/%d", owner, repo, number), true)
	if err != nil {
		return "", err
	}
	body, ok := raw.(map[string]any)
	if !ok {
		return IssueMissing, nil
	}
	if body["state"] == "open" {
		return IssueOpen, nil
	}
	return IssueClosed, nil
}

// ListOpenWork lists a repository's open work (docs/adr/0055 §3): its open
// pull requests, and its open issues carrying any of issueLabels (sorted
// ascending, deduplicated). One page of 100 per list: what this is read for
// is whether the board is empty, and a page cut short is not.
func (c *Client) ListOpenWork(ctx context.Context, owner, repo string, issueLabels []string) (OpenWork, error) {
	numbers := func(raw any, keep func(map[string]any) bool) []int {
		out := []int{}
		items, _ := raw.([]any)
		for _, it := range items {
			item, ok := it.(map[string]any)
			if !ok {
				continue
			}
			if n, ok := item["number"].(float64); ok && keep(item) {
				out = append(out, int(n))
			}
		}
		return out
	}
	pulls, err := c.getJSON(ctx, fmt.Sprintf("/repos/%s/%s/pulls?state=open&per_page=100", owner, repo), false)
	if err != nil {
		return OpenWork{}, err
	}
	seen := map[int]bool{}
	issues := []int{}
	for _, label := range issueLabels {
		raw, err := c.getJSON(ctx, fmt.Sprintf("/repos/%s/%s/issues?state=open&labels=%s&per_page=100", owner, repo, EncodeURIComponent(label)), false)
		if err != nil {
			return OpenWork{}, err
		}
		// The issues endpoint lists pull requests too; those are counted above.
		for _, n := range numbers(raw, func(item map[string]any) bool { _, isPR := item["pull_request"]; return !isPR }) {
			if !seen[n] {
				seen[n] = true
				issues = append(issues, n)
			}
		}
	}
	slices.Sort(issues)
	return OpenWork{PullRequests: numbers(pulls, func(map[string]any) bool { return true }), Issues: issues}, nil
}

// GetCommitChecks reads the check runs and legacy commit statuses on one
// commit: what a held waitForChecks completion waits on
// (docs/event-triggers.md §10). Check runs with filter=latest (a re-run
// supersedes the attempt it re-ran), and the combined status's statuses (the
// latest per context), each read up to 10 pages of 100. Any failure is an
// error: a partial read must never be classified.
func (c *Client) GetCommitChecks(ctx context.Context, owner, repo, sha string) (CommitChecks, error) {
	base := fmt.Sprintf("/repos/%s/%s/commits/%s", owner, repo, EncodeURIComponent(sha))
	out := CommitChecks{CheckRuns: []CheckRunInfo{}, Statuses: []CommitStatusInfo{}}
	for page := 1; page <= checksMaxPages; page++ {
		raw, err := c.getJSON(ctx, fmt.Sprintf("%s/check-runs?filter=latest&per_page=100&page=%d", base, page), false)
		if err != nil {
			return CommitChecks{}, err
		}
		body, _ := raw.(map[string]any)
		items, _ := body["check_runs"].([]any)
		for _, it := range items {
			run, ok := it.(map[string]any)
			if !ok {
				continue
			}
			id, okID := run["id"].(float64)
			name, okName := run["name"].(string)
			if !okID || !okName {
				continue
			}
			info := CheckRunInfo{ID: int64(id), Name: name, Status: str(run["status"], "queued"), Conclusion: str(run["conclusion"], "")}
			if app, ok := run["app"].(map[string]any); ok {
				if appID, ok := app["id"].(float64); ok {
					info.AppID = int64(appID)
				}
			}
			out.CheckRuns = append(out.CheckRuns, info)
		}
		total, _ := body["total_count"].(float64)
		if len(items) < 100 || float64(page*100) >= total {
			break
		}
	}
	for page := 1; page <= checksMaxPages; page++ {
		raw, err := c.getJSON(ctx, fmt.Sprintf("%s/status?per_page=100&page=%d", base, page), false)
		if err != nil {
			return CommitChecks{}, err
		}
		body, _ := raw.(map[string]any)
		items, _ := body["statuses"].([]any)
		for _, it := range items {
			s, ok := it.(map[string]any)
			if !ok {
				continue
			}
			name, ok := s["context"].(string)
			if !ok {
				continue
			}
			out.Statuses = append(out.Statuses, CommitStatusInfo{Context: name, State: str(s["state"], "pending")})
		}
		total, _ := body["total_count"].(float64)
		if len(items) < 100 || float64(page*100) >= total {
			break
		}
	}
	return out, nil
}

// ---- internals ----

type response struct {
	status int
	body   []byte
}

func (r response) ok() bool { return r.status >= 200 && r.status < 300 }

func (c *Client) token(ctx context.Context) (string, error) {
	return githubapp.ResolveToken(ctx, c.opts.HTTPClient, c.opts.Auth, c.opts.Now())
}

// send issues one authenticated REST call (path is relative to the API base)
// and reads the whole body. A transport error is returned as-is.
func (c *Client) send(ctx context.Context, method, path, token string, body []byte) (response, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.opts.Auth.GithubAPIURL+path, reader)
	if err != nil {
		return response{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.opts.HTTPClient.Do(req)
	if err != nil {
		return response{}, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return response{}, err
	}
	return response{status: res.StatusCode, body: data}, nil
}

// getJSON GETs a REST path and decodes it. With allow404, a 404 or 410
// yields (nil, nil); any other failure is an error.
func (c *Client) getJSON(ctx context.Context, path string, allow404 bool) (any, error) {
	token, err := c.token(ctx)
	if err != nil {
		return nil, err
	}
	res, err := c.send(ctx, http.MethodGet, path, token, nil)
	if err != nil {
		return nil, err
	}
	if allow404 && (res.status == http.StatusNotFound || res.status == http.StatusGone) {
		return nil, nil
	}
	if !res.ok() {
		return nil, fmt.Errorf("GitHub GET %s failed: %d %s", strings.SplitN(path, "?", 2)[0], res.status, res.body)
	}
	var out any
	if err := json.Unmarshal(res.body, &out); err != nil {
		return nil, fmt.Errorf("GitHub GET %s: decode response: %w", strings.SplitN(path, "?", 2)[0], err)
	}
	return out, nil
}

func (c *Client) postIssueField(ctx context.Context, owner, repo string, issueNumber int, field string, values []string) error {
	if len(values) == 0 {
		return nil
	}
	token, err := c.token(ctx)
	if err != nil {
		return err
	}
	payload, _ := json.Marshal(map[string][]string{field: values})
	list, _ := json.Marshal(values)
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/%s", owner, repo, issueNumber, field)
	return c.withRetry(ctx, fmt.Sprintf("add %s %s", field, list),
		func() (response, error) { return c.send(ctx, http.MethodPost, path, token, payload) },
		func(status int) retryVerdict {
			if status == http.StatusNotFound || status == http.StatusUnprocessableEntity {
				return verdictFail
			}
			return verdictRetry
		})
}

type retryVerdict int

const (
	verdictRetry retryVerdict = iota // transient: try again
	verdictDone                      // treat as success
	verdictFail                      // final: fail now
)

// withRetry is the label/assignee writes' shared retry: up to
// RemoveLabelRetryAttempts attempts with linear backoff. A 2xx is success;
// any other status is classified by onStatus. A transport error (connection
// reset/refused) is retryable too, unless the context itself is done.
func (c *Client) withRetry(ctx context.Context, what string, send func() (response, error), onStatus func(int) retryVerdict) error {
	var lastErr error
	attempts := c.opts.RemoveLabelRetryAttempts
	for attempt := 1; attempt <= attempts; attempt++ {
		res, err := send()
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				return lastErr
			}
		} else {
			if res.ok() {
				return nil
			}
			verdict := onStatus(res.status)
			if verdict == verdictDone {
				return nil
			}
			lastErr = fmt.Errorf("Failed to %s: %d %s", what, res.status, res.body)
			if verdict == verdictFail {
				return lastErr
			}
		}
		if attempt < attempts {
			if err := c.opts.Sleep(ctx, c.opts.RemoveLabelRetryDelay*time.Duration(attempt)); err != nil {
				return errors.Join(lastErr, err)
			}
		}
	}
	return lastErr
}

// EncodeURIComponent escapes s as JavaScript's encodeURIComponent does
// (everything but A-Z a-z 0-9 - _ . ! ~ * ' ( ) is percent-encoded), so
// request paths and queries stay byte-identical to the TS gateway's.
func EncodeURIComponent(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || strings.IndexByte("-_.!~*'()", ch) >= 0 {
			b.WriteByte(ch)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[ch>>4])
		b.WriteByte(hex[ch&15])
	}
	return b.String()
}

func str(v any, fallback string) string {
	if s, ok := v.(string); ok {
		return s
	}
	return fallback
}

// safeInteger mirrors Number.isSafeInteger on a decoded JSON value.
func safeInteger(v any) (int64, bool) {
	f, ok := v.(float64)
	if !ok || f != math.Trunc(f) || math.Abs(f) > 1<<53-1 {
		return 0, false
	}
	return int64(f), true
}
