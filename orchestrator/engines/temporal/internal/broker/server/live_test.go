package server_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/corpus"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/slack"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/livetest"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/server"
)

// TestLiveReadSurface exercises the broker's READ surface over real HTTP
// against a real provider (the port of the TypeScript broker's
// scripts/e2e-read-surface.mjs):
//
//	server.New + auth -> route -> driver -> live Slack
//
// The drivers are verified live by their own tests and the routes by unit
// tests with fake drivers. This is the seam between them: that a route hands
// the driver the credential authorization granted and not another, that the
// scope reaches SearchAsUser and not ReadAsUser, and that a real refusal
// survives the trip as a refusal.
//
// Needs BROKER_LIVE=1 and SLACK_BOT_TOKEN, SLACK_USER_TOKEN, SLACK_CHANNEL_ID,
// SLACK_WORKSPACE_URL (the user token needs search and history scopes; see
// TestLiveSlack). No Qdrant, no embeddings: nothing here writes or costs
// anything.
func TestLiveReadSurface(t *testing.T) {
	env := livetest.Load(t)
	env.Require(t, "SLACK_BOT_TOKEN", "SLACK_USER_TOKEN", "SLACK_CHANNEL_ID", "SLACK_WORKSPACE_URL")
	channel := env.Get("SLACK_CHANNEL_ID")
	const orchestratorToken, syncToken = "orchestrator-secret", "sync-secret"

	binding := livetest.Bind(t, "slack", slack.Factory,
		env.Sample(t, "core_v1alpha1_corpus_slack.yaml", map[string]any{"spec.scope.channel": channel}),
		env.Sample(t, "core_v1alpha1_connection_slack.yaml", map[string]any{"spec.site.baseURL": env.Get("SLACK_WORKSPACE_URL")}),
		env.Get("SLACK_BOT_TOKEN"))
	registry, err := corpus.NewStatic(binding)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	srv := httptest.NewServer(server.New(server.Options{
		Auth: server.AuthConfig{
			OrchestratorToken: orchestratorToken,
			SyncTokens:        map[string]string{binding.Name: syncToken},
		},
		Registry: registry,
		Logf:     t.Logf,
	}))
	defer srv.Close()
	t.Logf("broker read surface: %s on %s", binding.Name, srv.URL)

	asUser := map[string]string{
		"Authorization":             "Bearer " + orchestratorToken,
		server.DelegatedTokenHeader: env.Get("SLACK_USER_TOKEN"),
	}
	asSync := map[string]string{"Authorization": "Bearer " + syncToken}
	call := func(path string, headers map[string]string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatalf("request %s: %v", path, err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		return res.StatusCode, body
	}
	searchPath := "/corpora/" + binding.Name + "/search?q=deploy"
	documentPath := func(id string) string { return "/corpora/" + binding.Name + "/documents/" + url.PathEscape(id) }

	t.Log("1. GET /corpora/:name/search — live, through the route")
	status, raw := call(searchPath, asUser)
	if status != http.StatusOK {
		t.Fatalf("search: %d %s", status, raw)
	}
	var search struct {
		Hits []driver.SearchHit `json:"hits"`
	}
	if err := json.Unmarshal(raw, &search); err != nil || search.Hits == nil {
		t.Fatalf("search: no hits array in the response: %s", raw)
	}
	t.Logf("  ✓ %d hit(s) over HTTP", len(search.Hits))
	// The scope reaches SearchAsUser, proven by the result: an unbounded
	// search of the workspace returns thousands from elsewhere.
	for _, hit := range search.Hits {
		if !strings.HasPrefix(hit.ID, channel+"/") {
			t.Fatalf("search: hit %s is from another channel", hit.ID)
		}
	}
	t.Log("  ✓ every hit is inside the corpus scope")

	t.Log("2. the limit a caller asks for is capped, not obeyed")
	status, raw = call(searchPath+"&limit=5000", asUser)
	if status != http.StatusOK {
		t.Fatalf("limit: %d %s", status, raw)
	}
	var many struct {
		Hits []driver.SearchHit `json:"hits"`
	}
	_ = json.Unmarshal(raw, &many)
	if len(many.Hits) > driver.QueryMaxLimit {
		t.Fatalf("limit: %d hits, over the cap of %d", len(many.Hits), driver.QueryMaxLimit)
	}
	t.Logf("  ✓ asked for 5000, got %d", len(many.Hits))

	t.Log("3. GET /corpora/:name/documents/:id — identity-bounded read")
	if len(search.Hits) == 0 {
		t.Log("  ! no hit to read back; skipping")
	} else {
		status, raw = call(documentPath(search.Hits[0].ID), asUser)
		if status != http.StatusOK {
			t.Fatalf("documents: %d %s", status, raw)
		}
		var doc driver.Document
		if err := json.Unmarshal(raw, &doc); err != nil || strings.TrimSpace(doc.Markdown) == "" {
			t.Fatalf("documents: read returned empty markdown")
		}
		t.Logf("  ✓ read %d chars back through the route", len(doc.Markdown))
	}

	t.Log("4. a SYNC worker is refused both user reads")
	// Authorized as a fetch, which a sync worker legitimately performs — so
	// the route refuses non-delegated credentials itself rather than trusting
	// every driver to notice.
	for _, path := range []string{searchPath, documentPath(channel + "/1.1")} {
		if status, _ := call(path, asSync); status != http.StatusForbidden {
			t.Fatalf("credential boundary: %s answered %d, expected 403", path, status)
		}
	}
	t.Log("  ✓ search and documents both 403 for the ingestion credential")

	t.Log("5. the orchestrator with NO delegated token is refused")
	if status, _ := call(searchPath, map[string]string{"Authorization": "Bearer " + orchestratorToken}); status != http.StatusForbidden {
		t.Fatalf("credential boundary: expected 403, got %d", status)
	}
	t.Log("  ✓ 403 without a caller to act as")

	t.Log("6. an unknown corpus is a 404, not a leak")
	if status, _ := call("/corpora/not-a-corpus/search?q=deploy", asUser); status != http.StatusNotFound {
		t.Fatalf("routing: expected 404, got %d", status)
	}
	t.Log("  ✓ 404 for a corpus that does not exist")

	t.Log("7. a real provider refusal survives the trip as a refusal")
	// A syntactically valid id in a channel this corpus does not cover. The
	// driver refuses it; the route must not turn that into a success.
	status, raw = call(documentPath("C00000000/1.1"), asUser)
	if status >= 200 && status <= 299 {
		t.Fatalf("scope: read a thread from another channel: %s", raw)
	}
	t.Logf("  ✓ refused with %d", status)
	if status == http.StatusInternalServerError {
		t.Log("  ! …but as a 500: Slack's answer was not classified as a refusal")
	}
}
