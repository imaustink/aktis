package slack_test

import (
	"context"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/slack"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/livetest"
)

// TestLiveSlack drives the REAL Slack driver against a real workspace (the
// port of the TypeScript broker's scripts/e2e-slack.mjs).
//
// Every other Slack test is a mock answering whatever it was asked. Until this
// passes, the driver's assumptions — thread grouping, the replies shape, what
// a channel probe returns, which error strings mean what — are guesses.
//
// No OAuth dance: Slack issues both tokens from the app page. Nothing is
// written to Qdrant. Needs BROKER_LIVE=1 and SLACK_BOT_TOKEN,
// SLACK_USER_TOKEN, SLACK_CHANNEL_ID, SLACK_WORKSPACE_URL; SLACK_SEARCH_TERM
// (default "deploy") picks the live search term.
//
// The DENY path is only as tested as the identity used: proving we withhold
// correctly needs a second Slack user who cannot see this channel (the
// fake-backed fidelity test covers that shape).
func TestLiveSlack(t *testing.T) {
	env := livetest.Load(t)
	env.Require(t, "SLACK_BOT_TOKEN", "SLACK_USER_TOKEN", "SLACK_CHANNEL_ID", "SLACK_WORKSPACE_URL")
	ctx := context.Background()
	channel := env.Get("SLACK_CHANNEL_ID")
	botToken := env.Get("SLACK_BOT_TOKEN")

	t.Log("0. bind the Corpus to its Connection")
	binding := livetest.Bind(t, "slack", slack.Factory,
		env.Sample(t, "core_v1alpha1_corpus_slack.yaml", map[string]any{"spec.scope.channel": channel}),
		env.Sample(t, "core_v1alpha1_connection_slack.yaml", map[string]any{"spec.site.baseURL": env.Get("SLACK_WORKSPACE_URL")}),
		botToken)
	d, scope := binding.Driver, binding.Scope
	service := driver.Credentials{Service: binding.ServiceToken}
	delegated := driver.Credentials{Delegated: env.Get("SLACK_USER_TOKEN")}

	t.Log("1. List — thread parents only")
	page, err := d.List(ctx, scope, service, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	t.Logf("  %d thread(s), cursor present=%v", len(page.Resources), page.Cursor != "")
	if len(page.Resources) == 0 {
		t.Fatal("List: no threads — is the app in the channel, and does it have history?")
	}
	first := page.Resources[0]
	t.Logf("  first: id=%s version=%s title=%q", first.ID, first.Version, first.Title)
	t.Logf("  citation url: %s, acl: %+v", first.URL, first.ACL)

	// Deliberately NOT asserted against SLACK_WORKSPACE_URL: the same value
	// builds the URL and would then validate it, so the check could never
	// fail. It passed while every citation pointed at example.slack.com. The
	// check is that the citation is somewhere a person could actually go.
	if regexp.MustCompile(`example\.slack\.com|example\.com`).MatchString(first.URL) {
		t.Fatalf("citations point at %s — SLACK_WORKSPACE_URL is still the .env.example placeholder, so every citation is unopenable", first.URL)
	}
	if !regexp.MustCompile(`^https://[a-z0-9-]+\.slack\.com/archives/`).MatchString(first.URL) {
		t.Fatalf("citation does not look like a Slack permalink: %s", first.URL)
	}
	t.Log("  ✓ citation is a resolvable Slack permalink")

	// List returns thread PARENTS, not every message: a reply indexed on its
	// own would be duplicated and stranded from its context.
	seen := map[string]bool{}
	for _, r := range page.Resources {
		if seen[r.ID] {
			t.Fatalf("List returned duplicate id %s, so replies are leaking in as resources", r.ID)
		}
		seen[r.ID] = true
	}

	t.Log("2. Fetch — the whole thread as one document")
	// A thread that actually HAS replies, asked of Slack directly rather than
	// fetched-until-one-looks-right: fetching whichever thread came first left
	// thread assembly untested on every run.
	target, replies := threadWithReplies(ctx, t, botToken, channel)
	if target == "" {
		target = first.ID
		t.Log("  ! no thread in this channel has replies, so assembly cannot be tested here")
	} else {
		t.Logf("  fetching a thread with %d repl(ies), not just the first one", replies)
	}
	doc, err := d.Fetch(ctx, scope, service, target)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	t.Logf("  markdown length: %d\n  --- first 300 chars ---\n  %s", len(doc.Markdown), strings.ReplaceAll(truncate(doc.Markdown, 300), "\n", "\n  "))

	// `**<@` was the pre-renderText shape and matched nothing once brackets
	// were stripped, so the old check reported 0 messages and passed anyway.
	messageCount := len(regexp.MustCompile(`(?m)^\*\*@`).FindAllString(doc.Markdown, -1))
	if messageCount == 0 {
		t.Fatal("Fetch: no messages rendered in the thread")
	}
	t.Logf("  ✓ %d message(s) rendered in the thread", messageCount)
	// The whole point of indexing a thread: the answer lives in the replies.
	if replies > 0 {
		if messageCount < 2 {
			t.Fatalf("thread assembly: thread has %d repl(ies) but only %d message(s) rendered", replies, messageCount)
		}
		t.Log("  ✓ the replies are in the document, not just the parent")
	}

	if raw := regexp.MustCompile(`@[UW][A-Z0-9]{6,}`).FindAllString(doc.Markdown, -1); len(raw) > 0 {
		t.Logf("  ! %d unresolved author/mention id(s), e.g. %s — the token lacks `users:read`, or Slack declined; the read still succeeds", len(raw), raw[0])
	}

	// System messages are machine chatter that arrives as an ordinary message
	// and would be embedded as though somebody wrote it.
	system := regexp.MustCompile(`has joined the channel|has left the channel|set the channel (topic|purpose)|renamed the channel`)
	var systemish []string
	for _, r := range page.Resources {
		if system.MatchString(r.Title) {
			systemish = append(systemish, r.Title)
		}
	}
	if len(systemish) > 0 {
		t.Fatalf("%d of %d indexed threads are system messages, e.g. %q", len(systemish), len(page.Resources), systemish[0])
	}
	t.Logf("  ✓ none of %d threads is a join/leave/topic event", len(page.Resources))

	if leaked := regexp.MustCompile(`<#C[A-Z0-9]+\||<https?:[^>]*\||&amp;|&lt;`).FindAllString(doc.Markdown, 5); len(leaked) > 0 {
		t.Logf("  ! unrendered slack markup in the text: %q — it will be embedded as written", leaked)
	} else {
		t.Log("  ✓ no raw slack markup leaked into the text")
	}

	t.Log("3. scope enforcement")
	if _, err := d.Fetch(ctx, driver.Scope{Channel: "C000000000"}, service, first.ID); err == nil {
		t.Fatal("scope: a thread in another channel was NOT refused")
	} else {
		t.Logf("  ✓ a foreign channel is refused: %s", errorClass(err))
	}

	t.Log("4. Probe — as the USER, at channel granularity")
	if g := d.ProbeGranularity(); g != driver.GranularityConnection {
		t.Fatalf("probe: expected connection granularity, got %s", g)
	}
	probe, err := d.Probe(ctx, scope, delegated, "")
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	t.Logf("  allowed=%v title=%q url=%s", probe.Allowed, probe.Title, probe.URL)
	if probe.Version != "" {
		t.Logf("  ! probe reported a version (%s); a Slack channel has none, so this is a bug", probe.Version)
	}

	t.Log("5. the probe refuses the service credential")
	// It would answer a different question, permissively (ADR 0040).
	if _, err := d.Probe(ctx, scope, service, ""); err == nil {
		t.Fatal("probe: probing on the ingestion credential was allowed")
	} else {
		t.Logf("  ✓ refused: %v", err)
	}

	t.Log("6. a channel the user cannot see")
	// Reported rather than asserted, as the harness did: it needs a channel
	// that does not exist or that this user is not in.
	if result, err := d.Probe(ctx, driver.Scope{Channel: "C000000000"}, delegated, ""); err == nil {
		t.Logf("  ! a nonexistent channel probed as allowed=%v, which should not happen", result.Allowed)
	} else {
		t.Logf("  ✓ refused: %s", errorClass(err))
	}

	t.Log("7. SearchAsUser — live, scoped to the channel and to the caller")
	searcher := d.(driver.UserSearcher)
	reader := d.(driver.UserReader)
	term := env.GetDefault("SLACK_SEARCH_TERM", "deploy")
	hits, err := searcher.SearchAsUser(ctx, delegated, scope, term, driver.QueryDefaultLimit)
	if err != nil {
		if strings.Contains(err.Error(), "missing_scope") {
			// A User Token Scope, separate from users:read; needs a reinstall.
			// Reported, not failed, as the harness did: steps 1-6 stand.
			t.Log("  ! the user token lacks `search:read`, so live lookup (steps 7-9) went UNTESTED")
			return
		}
		t.Fatalf("SearchAsUser: %v", err)
	}
	t.Logf("  %d hit(s) for %q", len(hits), term)
	for _, hit := range hits[:min(3, len(hits))] {
		t.Logf("    - %s\n      %s", truncate(hit.Title, 70), hit.ID)
	}
	// THE check. `in:` matches a channel NAME and names are mutable, so the
	// id filter, not the query, is the boundary.
	assertInChannel(t, "search scope", hits, channel)
	t.Logf("  ✓ every hit is in %s", channel)

	if len(hits) > 0 {
		// A hit the read face cannot serve is a reference that always fails.
		// Also the ONLY read here on a real user token: the bot can read
		// history and cannot search; the user can search and, without
		// `channels:history`, cannot read.
		doc, err := reader.ReadAsUser(ctx, delegated, hits[0].ID)
		switch {
		case err == nil:
			t.Logf("  ✓ the first hit reads back as the USER: %d chars", len(doc.Markdown))
		case strings.Contains(err.Error(), "missing_scope"):
			t.Log("  ! the user token can SEARCH but cannot READ a thread: add `channels:history` " +
				"(and `groups:history`) as USER Token Scopes — this is a half-working corpus")
		default:
			t.Fatalf("ReadAsUser: %v", err)
		}
	}

	t.Log("8. a caller's own operators must not widen the search")
	crafted, err := searcher.SearchAsUser(ctx, delegated, scope, "in:#general deploy", driver.QueryDefaultLimit)
	if err != nil {
		t.Fatalf("SearchAsUser (crafted): %v", err)
	}
	assertInChannel(t, "search scope (crafted query)", crafted, channel)
	t.Logf("  ✓ handled as plain terms: %d hit(s), none outside the channel", len(crafted))

	t.Log("9. the service credential is refused")
	if _, err := searcher.SearchAsUser(ctx, service, scope, term, driver.QueryDefaultLimit); err == nil {
		t.Fatal("credential check: searched on the SERVICE credential")
	} else {
		t.Logf("  ✓ refused: %v", err)
	}
}

// threadWithReplies asks Slack directly (ground truth, not the code under
// test) for a thread parent in channel whose reply_count is positive.
func threadWithReplies(ctx context.Context, t *testing.T, botToken, channel string) (string, int) {
	t.Helper()
	var body struct {
		OK       bool `json:"ok"`
		Messages []struct {
			TS         string `json:"ts"`
			ReplyCount int    `json:"reply_count"`
		} `json:"messages"`
	}
	u := "https://slack.com/api/conversations.history?" + url.Values{"channel": {channel}, "limit": {"200"}}.Encode()
	if _, err := livetest.GetJSON(ctx, u, botToken, &body); err != nil || !body.OK {
		return "", 0
	}
	for _, m := range body.Messages {
		if m.ReplyCount > 0 {
			return m.TS, m.ReplyCount
		}
	}
	return "", 0
}

func assertInChannel(t *testing.T, step string, hits []driver.SearchHit, channel string) {
	t.Helper()
	var strays []string
	for _, hit := range hits {
		if !strings.HasPrefix(hit.ID, channel+"/") {
			strays = append(strays, hit.ID)
		}
	}
	if len(strays) > 0 {
		t.Fatalf("%s: %d hit(s) came from another channel, e.g. %v", step, len(strays), strays[:min(3, len(strays))])
	}
}

func errorClass(err error) string {
	switch {
	case driver.IsDenied(err):
		return "PermissionDeniedError: " + err.Error()
	case driver.IsTransient(err):
		return "TransientError: " + err.Error()
	case driver.IsPermanent(err):
		return "PermanentError: " + err.Error()
	default:
		return "error: " + err.Error()
	}
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}
