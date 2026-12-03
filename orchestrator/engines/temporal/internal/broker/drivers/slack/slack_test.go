package slack

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

var scope = driver.Scope{Channel: "C123ABC"}

// request is one call the fake Slack received.
type request struct {
	method string // the Web API method, e.g. "conversations.history"
	query  url.Values
	auth   string
}

// fakeSlack is an httptest server answering each Web API call with handle's
// (status, body), recording every request.
type fakeSlack struct {
	srv *httptest.Server

	mu       sync.Mutex
	requests []request
}

func newFake(t *testing.T, handle func(r request) (int, any)) *fakeSlack {
	t.Helper()
	f := &fakeSlack{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := request{method: strings.TrimPrefix(r.URL.Path, "/"), query: r.URL.Query(), auth: r.Header.Get("Authorization")}
		f.mu.Lock()
		f.requests = append(f.requests, req)
		f.mu.Unlock()
		status, body := handle(req)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

// always answers every call the same way.
func always(t *testing.T, body any) *fakeSlack {
	return newFake(t, func(request) (int, any) { return 200, body })
}

func (f *fakeSlack) calls() []request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]request(nil), f.requests...)
}

func (f *fakeSlack) methods() []string {
	var out []string
	for _, r := range f.calls() {
		out = append(out, r.method)
	}
	return out
}

func (f *fakeSlack) called(method string) []request {
	var out []request
	for _, r := range f.calls() {
		if r.method == method {
			out = append(out, r)
		}
	}
	return out
}

func (f *fakeSlack) driver(o Options) *Driver {
	o.APIOrigin = f.srv.URL
	if o.WorkspaceURL == "" {
		o.WorkspaceURL = "https://bitovi.slack.com"
	}
	return New(o)
}

// unreachable is a driver whose every request fails the test.
func unreachable(t *testing.T) (*Driver, *fakeSlack) {
	f := newFake(t, func(r request) (int, any) {
		t.Errorf("unexpected call to %s", r.method)
		return 200, map[string]any{"ok": false}
	})
	return f.driver(Options{}), f
}

type obj = map[string]any

func msg(ts string, over ...obj) obj {
	m := obj{"ts": ts, "text": "How do we rotate the signing key?", "user": "U1"}
	for _, o := range over {
		for k, v := range o {
			if v == nil {
				delete(m, k)
				continue
			}
			m[k] = v
		}
	}
	return m
}

func messages(ms ...obj) obj { return obj{"ok": true, "messages": ms} }

func ids(refs []driver.ResourceRef) []string {
	out := []string{}
	for _, r := range refs {
		out = append(out, r.ID)
	}
	return out
}

var (
	ctx     = context.Background()
	service = driver.Credentials{Service: "xoxb"}
)

func TestScopeValidation(t *testing.T) {
	d := New(Options{})
	t.Run("requires a channel", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{}), "exactly one of scope.channel or scope.all")
	})
	t.Run("rejects a scope naming another provider's unit", func(t *testing.T) {
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{Channel: "C1", Space: "GLOBEX"}), "nothing else")
	})
	t.Run("rejects a channel id that is not one", func(t *testing.T) {
		// The id reaches a query parameter, so it is constrained, not trusted.
		assert.ErrorContains(t, d.ValidateScope(driver.Scope{Channel: "../../admin"}), "illegal")
	})
	t.Run("rejects both a channel and the wildcard", func(t *testing.T) {
		assert.Error(t, d.ValidateScope(driver.Scope{Channel: "C1", All: true}))
	})
	t.Run("accepts one channel, or the wildcard", func(t *testing.T) {
		assert.NoError(t, d.ValidateScope(scope))
		assert.NoError(t, d.ValidateScope(driver.Scope{All: true}))
	})
}

func TestProbeGranularity(t *testing.T) {
	// Probing per message would issue one request per thread to ask a question
	// Slack answers once per channel.
	assert.Equal(t, driver.GranularityConnection, New(Options{}).ProbeGranularity())
}

func TestFactory(t *testing.T) {
	f := always(t, obj{"ok": true, "channel": obj{"name": "eng"}})
	d, err := Factory(driver.ConnectionConfig{
		SiteBaseURL: "https://acme.slack.com/", AutoJoin: true, ServiceToken: "bot",
		Getenv: func(k string) string {
			if k == "SLACK_API_ORIGIN" {
				return f.srv.URL + "/"
			}
			return ""
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "slack", d.Provider())
	probe, err := d.Probe(ctx, scope, driver.Credentials{Delegated: "u"}, "")
	require.NoError(t, err)
	// The API origin override was used, and the workspace URL builds citations.
	assert.Equal(t, "https://acme.slack.com/archives/C123ABC", probe.URL)
	assert.Equal(t, []string{"conversations.info"}, f.methods())
	assert.True(t, d.(*Driver).autoJoin)
	assert.Equal(t, "bot", d.(*Driver).directoryToken)

	// No Getenv at all still builds, pointed at Slack itself.
	d, err = Factory(driver.ConnectionConfig{})
	require.NoError(t, err)
	assert.Equal(t, DefaultAPIOrigin, d.(*Driver).apiOrigin)
}

func TestList(t *testing.T) {
	t.Run("returns thread parents, not every message", func(t *testing.T) {
		f := always(t, messages(
			msg("1700000001.0001"),
			// A reply: belongs to its thread, not to the index separately.
			msg("1700000002.0002", obj{"thread_ts": "1700000001.0001"}),
			msg("1700000003.0003"),
		))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"1700000001.0001", "1700000003.0003"}, ids(page.Resources))
	})

	t.Run("keeps a thread parent that names itself as its thread", func(t *testing.T) {
		f := always(t, messages(msg("1.1", obj{"thread_ts": "1.1"})))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"1.1"}, ids(page.Resources))
	})

	t.Run("uses the message ts as the version, and its time as updatedAt", func(t *testing.T) {
		f := always(t, messages(msg("1700000001.0001")))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		// Any edit produces a new ts on the message that changed.
		assert.Equal(t, "1700000001.0001", page.Resources[0].Version)
		assert.Equal(t, "2023-11-14T22:13:21.000Z", page.Resources[0].UpdatedAt)
		assert.Equal(t, "https://bitovi.slack.com/archives/C123ABC/p17000000010001", page.Resources[0].URL)
	})

	t.Run("marks membership-governed chunks permissive rather than guessing", func(t *testing.T) {
		f := always(t, messages(msg("1.1")))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, &driver.ACL{Principals: []string{}, Permissive: true}, page.Resources[0].ACL)
	})

	t.Run("ends the walk when Slack reports no more", func(t *testing.T) {
		f := always(t, obj{"ok": true, "messages": []obj{msg("1.1")}, "has_more": false})
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Empty(t, page.Cursor)
	})

	t.Run("resumes from the oldest ts on the page when there is more", func(t *testing.T) {
		f := always(t, obj{"ok": true, "messages": []obj{msg("3.3"), msg("2.2")}, "has_more": true})
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, "2.2", page.Cursor)
	})

	t.Run("asks for messages older than the cursor, exclusively", func(t *testing.T) {
		f := always(t, messages())
		_, err := f.driver(Options{PageSize: 7}).List(ctx, scope, service, "5.5")
		require.NoError(t, err)
		q := f.calls()[0].query
		assert.Equal(t, "5.5", q.Get("latest"))
		assert.Empty(t, q.Get("oldest"))
		assert.Equal(t, "false", q.Get("inclusive"))
		assert.Equal(t, "7", q.Get("limit"))
		assert.Equal(t, "C123ABC", q.Get("channel"))
		assert.Equal(t, "Bearer xoxb", f.calls()[0].auth)
	})

	t.Run("wildcard: enumerates the bot's channels and lists each", func(t *testing.T) {
		f := newFake(t, func(r request) (int, any) {
			if r.method == "users.conversations" {
				return 200, obj{"ok": true, "channels": []obj{{"id": "C1"}, {"id": "C2"}}}
			}
			return 200, messages(msg(r.query.Get("channel") + ".1"))
		})
		page, err := f.driver(Options{}).List(ctx, driver.Scope{All: true}, service, "")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"C1/C1.1", "C2/C2.1"}, ids(page.Resources))
		assert.Empty(t, page.Cursor)
	})

	t.Run("wildcard: follows users.conversations' cursor", func(t *testing.T) {
		f := newFake(t, func(r request) (int, any) {
			if r.method == "users.conversations" {
				if r.query.Get("cursor") == "" {
					return 200, obj{"ok": true, "channels": []obj{{"id": "C1"}}, "response_metadata": obj{"next_cursor": "n2"}}
				}
				return 200, obj{"ok": true, "channels": []obj{{"id": "C2"}}, "response_metadata": obj{"next_cursor": ""}}
			}
			return 200, messages(msg(r.query.Get("channel") + ".1"))
		})
		page, err := f.driver(Options{}).List(ctx, driver.Scope{All: true}, service, "")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"C1/C1.1", "C2/C2.1"}, ids(page.Resources))
	})

	t.Run("wildcard: a cap is listed as given, without enumerating", func(t *testing.T) {
		f := always(t, messages(msg("1.1")))
		_, err := f.driver(Options{}).List(ctx, driver.Scope{All: true, AllowedUnits: []string{"C9"}}, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"conversations.history"}, f.methods())
		assert.Equal(t, "C9", f.calls()[0].query.Get("channel"))
	})

	t.Run("refuses to list with no credential", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.List(ctx, scope, driver.Credentials{}, "")
		assert.ErrorContains(t, err, "no credential")
	})
}

func TestFetch(t *testing.T) {
	t.Run("returns the WHOLE thread as one document", func(t *testing.T) {
		f := always(t, messages(
			msg("1.1", obj{"text": "How do we rotate the signing key?"}),
			msg("1.2", obj{"user": "U2", "text": "Run the rotate script, then restart."}),
		))
		doc, err := f.driver(Options{}).Fetch(ctx, scope, driver.Credentials{Service: "x"}, "1.1")
		require.NoError(t, err)
		// A question and its answer belong together.
		assert.Equal(t, "**@U1**: How do we rotate the signing key?\n\n**@U2**: Run the rotate script, then restart.", doc.Markdown)
		assert.Equal(t, "1.1", doc.ID)
		// Slack text is used verbatim: no extractor ran.
		assert.Empty(t, doc.Extraction)
		q := f.called("conversations.replies")[0].query
		assert.Equal(t, "1.1", q.Get("ts"))
		assert.Equal(t, "C123ABC", q.Get("channel"))
	})

	t.Run("prefers the delegated token when a user is reading", func(t *testing.T) {
		f := always(t, messages(msg("1.1")))
		_, err := f.driver(Options{}).Fetch(ctx, scope, driver.Credentials{Service: "svc", Delegated: "user"}, "1.1")
		require.NoError(t, err)
		assert.Equal(t, "Bearer user", f.calls()[0].auth)
	})

	t.Run("follows conversations.replies past its first page", func(t *testing.T) {
		f := newFake(t, func(r request) (int, any) {
			if r.query.Get("cursor") == "" {
				return 200, obj{"ok": true, "messages": []obj{msg("1.1")}, "has_more": true, "response_metadata": obj{"next_cursor": "p2"}}
			}
			return 200, obj{"ok": true, "messages": []obj{msg("1.2", obj{"user": "U2", "text": "the answer, at the end"})}, "has_more": false}
		})
		doc, err := f.driver(Options{}).Fetch(ctx, scope, service, "1.1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "the answer, at the end")
		assert.Len(t, f.called("conversations.replies"), 2)
	})

	t.Run("wildcard: reads the channel the id names, and keeps the id qualified", func(t *testing.T) {
		f := always(t, messages(msg("1.1")))
		doc, err := f.driver(Options{}).Fetch(ctx, driver.Scope{All: true}, service, "C9/1.1")
		require.NoError(t, err)
		assert.Equal(t, "C9/1.1", doc.ID)
		q := f.called("conversations.replies")[0].query
		assert.Equal(t, "C9", q.Get("channel"))
		assert.Equal(t, "1.1", q.Get("ts"))
	})

	t.Run("wildcard: refuses a bare ts and a channel outside the cap", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.Fetch(ctx, driver.Scope{All: true}, service, "1.1")
		assert.True(t, driver.IsDenied(err), "%v", err)
		_, err = d.Fetch(ctx, driver.Scope{All: true, AllowedUnits: []string{"C1"}}, service, "C9/1.1")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("refuses an empty thread", func(t *testing.T) {
		f := always(t, messages())
		_, err := f.driver(Options{}).Fetch(ctx, scope, service, "1.1")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("renders a message with no author as unknown", func(t *testing.T) {
		f := always(t, messages(msg("1.1", obj{"user": nil, "text": "deploy done"})))
		doc, err := f.driver(Options{}).Fetch(ctx, scope, service, "1.1")
		require.NoError(t, err)
		assert.Equal(t, "**unknown**: deploy done", doc.Markdown)
	})

	t.Run("prefers Slack's own permalink", func(t *testing.T) {
		f := always(t, messages(msg("1.1", obj{"permalink": "https://x.slack.com/archives/C/p11"})))
		doc, err := f.driver(Options{}).Fetch(ctx, scope, service, "1.1")
		require.NoError(t, err)
		assert.Equal(t, "https://x.slack.com/archives/C/p11", doc.URL)
	})

	t.Run("builds a slack:// link when no workspace URL is known", func(t *testing.T) {
		f := always(t, messages(msg("1.1")))
		doc, err := New(Options{APIOrigin: f.srv.URL}).Fetch(ctx, scope, service, "1.1")
		require.NoError(t, err)
		assert.Equal(t, "slack://channel/C123ABC/p11", doc.URL)
	})
}

func TestProbe(t *testing.T) {
	t.Run("asks about the channel and needs no message id", func(t *testing.T) {
		f := always(t, obj{"ok": true, "channel": obj{"name": "globex-eng"}})
		result, err := f.driver(Options{}).Probe(ctx, scope, driver.Credentials{Delegated: "xoxp"}, "")
		require.NoError(t, err)
		assert.Equal(t, driver.ProbeResult{Allowed: true, Title: "#globex-eng", URL: "https://bitovi.slack.com/archives/C123ABC"}, result)
		assert.Equal(t, "Bearer xoxp", f.calls()[0].auth)
	})

	t.Run("wildcard: asks about the channel the id names", func(t *testing.T) {
		f := always(t, obj{"ok": true, "channel": obj{"name": "eng"}})
		result, err := f.driver(Options{}).Probe(ctx, driver.Scope{All: true}, driver.Credentials{Delegated: "xoxp"}, "C9/1.1")
		require.NoError(t, err)
		assert.Equal(t, "C9", f.calls()[0].query.Get("channel"))
		assert.Equal(t, "#eng", result.Title)
	})

	t.Run("wildcard: refuses a probe with no channel to ask about", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.Probe(ctx, driver.Scope{All: true}, driver.Credentials{Delegated: "xoxp"}, "")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("falls back to the channel id for a title", func(t *testing.T) {
		f := always(t, obj{"ok": true, "channel": obj{}})
		result, err := f.driver(Options{}).Probe(ctx, scope, driver.Credentials{Delegated: "xoxp"}, "")
		require.NoError(t, err)
		assert.Equal(t, "#C123ABC", result.Title)
	})

	t.Run("refuses to probe without a delegated token", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.Probe(ctx, scope, driver.Credentials{Service: "svc"}, "")
		assert.ErrorContains(t, err, "delegated token")
	})
}

func TestErrorClassification(t *testing.T) {
	probeWith := func(t *testing.T, status int, body any) error {
		f := newFake(t, func(request) (int, any) { return status, body })
		_, err := f.driver(Options{}).Probe(ctx, scope, driver.Credentials{Delegated: "u"}, "")
		return err
	}

	t.Run("treats a 200 with ok:false as the real answer", func(t *testing.T) {
		// Slack answers 200 for most failures, so the HTTP status is not the answer.
		assert.True(t, driver.IsDenied(probeWith(t, 200, obj{"ok": false, "error": "channel_not_found"})))
	})
	for _, code := range []string{"not_in_channel", "is_archived", "thread_not_found", "message_not_found"} {
		t.Run("treats "+code+" as a denial", func(t *testing.T) {
			assert.True(t, driver.IsDenied(probeWith(t, 200, obj{"ok": false, "error": code})))
		})
	}
	for _, code := range []string{"invalid_auth", "account_inactive", "token_revoked", "missing_scope", "not_allowed_token_type"} {
		t.Run("treats "+code+" as permanent, not transient", func(t *testing.T) {
			// Retrying cannot help: the token or app is wrong, not busy.
			err := probeWith(t, 200, obj{"ok": false, "error": code})
			assert.True(t, driver.IsPermanent(err), "%v", err)
		})
	}
	t.Run("treats rate limiting as transient", func(t *testing.T) {
		assert.True(t, driver.IsTransient(probeWith(t, 429, obj{})))
	})
	t.Run("treats a 5xx as transient", func(t *testing.T) {
		err := probeWith(t, 502, obj{})
		assert.True(t, driver.IsTransient(err))
		assert.ErrorContains(t, err, "502")
	})
	t.Run("treats an unrecognised slack error as transient, not a denial", func(t *testing.T) {
		// Counting an unknown failure as a denial would silently shrink an answer.
		assert.True(t, driver.IsTransient(probeWith(t, 200, obj{"ok": false, "error": "something_new"})))
	})
	t.Run("treats ok:false with no error string as transient", func(t *testing.T) {
		err := probeWith(t, 200, obj{"ok": false})
		assert.True(t, driver.IsTransient(err))
		assert.ErrorContains(t, err, "unknown_error")
	})
	t.Run("treats an unreadable body as transient", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("<html>gateway</html>"))
		}))
		t.Cleanup(srv.Close)
		_, err := New(Options{APIOrigin: srv.URL}).Probe(ctx, scope, driver.Credentials{Delegated: "u"}, "")
		assert.True(t, driver.IsTransient(err))
	})
	t.Run("treats an unreachable Slack as transient, without echoing the token", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		origin := srv.URL
		srv.Close()
		_, err := New(Options{APIOrigin: origin}).Probe(ctx, scope, driver.Credentials{Delegated: "secret-user-token"}, "")
		assert.True(t, driver.IsTransient(err))
		assert.NotContains(t, err.Error(), "secret-user-token")
	})
	t.Run("refuses a response past the size bound rather than buffering it", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprintf(w, `{"ok":true,"pad":"%s"}`, strings.Repeat("x", MaxResponseBytes))
		}))
		t.Cleanup(srv.Close)
		_, err := New(Options{APIOrigin: srv.URL}).Probe(ctx, scope, driver.Credentials{Delegated: "u"}, "")
		assert.True(t, driver.IsPermanent(err), "%v", err)
	})
}

func TestAutoJoin(t *testing.T) {
	// refuseThenAllow refuses reads for want of membership until a join.
	refuseThenAllow := func(t *testing.T) *fakeSlack {
		var mu sync.Mutex
		joined := false
		return newFake(t, func(r request) (int, any) {
			mu.Lock()
			defer mu.Unlock()
			if r.method == "conversations.join" {
				joined = true
				return 200, obj{"ok": true, "channel": obj{"id": "C123ABC"}}
			}
			if !joined {
				return 200, obj{"ok": false, "error": "not_in_channel"}
			}
			return 200, messages(msg("1.1"))
		})
	}
	alwaysRefused := func(t *testing.T) *fakeSlack {
		return newFake(t, func(r request) (int, any) {
			if r.method == "conversations.join" {
				return 200, obj{"ok": true}
			}
			return 200, obj{"ok": false, "error": "not_in_channel"}
		})
	}

	t.Run("joins and retries when a read is refused for want of membership", func(t *testing.T) {
		f := refuseThenAllow(t)
		page, err := f.driver(Options{AutoJoin: true}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Len(t, page.Resources, 1)
		assert.Equal(t, []string{"conversations.history", "conversations.join", "conversations.history"}, f.methods())
	})

	t.Run("joins on a fetch too", func(t *testing.T) {
		f := refuseThenAllow(t)
		_, err := f.driver(Options{AutoJoin: true}).Fetch(ctx, scope, service, "1.1")
		require.NoError(t, err)
		assert.Equal(t, []string{"conversations.replies", "conversations.join", "conversations.replies"}, f.methods()[:3])
	})

	t.Run("does not join when the read already works", func(t *testing.T) {
		// Lazy on purpose: the ordinary path stays read-only.
		f := always(t, messages(msg("1.1")))
		_, err := f.driver(Options{AutoJoin: true}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Empty(t, f.called("conversations.join"))
	})

	t.Run("does not join at all when the Connection did not ask for it", func(t *testing.T) {
		f := refuseThenAllow(t)
		_, err := f.driver(Options{}).List(ctx, scope, service, "")
		assert.True(t, driver.IsDenied(err))
		assert.Equal(t, []string{"conversations.history"}, f.methods())
	})

	t.Run("retries exactly once, then gives up", func(t *testing.T) {
		// Still refused after a successful join: the refusal is about
		// something else, and repeating would spin against Slack.
		f := alwaysRefused(t)
		_, err := f.driver(Options{AutoJoin: true}).List(ctx, scope, service, "")
		assert.True(t, driver.IsDenied(err))
		assert.Len(t, f.called("conversations.join"), 1)
	})

	t.Run("reports a join that was itself refused", func(t *testing.T) {
		f := newFake(t, func(r request) (int, any) {
			if r.method == "conversations.join" {
				return 200, obj{"ok": false, "error": "missing_scope"}
			}
			return 200, obj{"ok": false, "error": "not_in_channel"}
		})
		_, err := f.driver(Options{AutoJoin: true}).List(ctx, scope, service, "")
		assert.True(t, driver.IsPermanent(err))
		assert.Equal(t, []string{"conversations.history", "conversations.join"}, f.methods())
	})

	t.Run("never joins on a PROBE, whatever the Connection says", func(t *testing.T) {
		// A probe asks whether a USER may read something. Joining on their
		// behalf changes the answer rather than reporting it.
		f := alwaysRefused(t)
		_, err := f.driver(Options{AutoJoin: true}).Probe(ctx, scope, driver.Credentials{Delegated: "xoxp"}, "")
		assert.True(t, driver.IsDenied(err))
		assert.Empty(t, f.called("conversations.join"))
	})

	t.Run("does not try to join a channel it cannot see", func(t *testing.T) {
		// channel_not_found covers "does not exist" and "private, invisible to
		// us". Joining either is a request that cannot succeed.
		f := always(t, obj{"ok": false, "error": "channel_not_found"})
		_, err := f.driver(Options{AutoJoin: true}).List(ctx, scope, service, "")
		assert.True(t, driver.IsDenied(err))
		assert.Empty(t, f.called("conversations.join"))
	})

	t.Run("joins only the channel in scope", func(t *testing.T) {
		f := refuseThenAllow(t)
		_, err := f.driver(Options{AutoJoin: true}).List(ctx, scope, service, "")
		require.NoError(t, err)
		joins := f.called("conversations.join")
		require.Len(t, joins, 1)
		assert.Equal(t, "C123ABC", joins[0].query.Get("channel"))
	})
}

func TestSystemMessages(t *testing.T) {
	joined := func(ts string) obj {
		return msg(ts, obj{"subtype": "channel_join", "text": "<@U1> has joined the channel"})
	}

	t.Run("does not index a join as a document", func(t *testing.T) {
		f := always(t, messages(joined("1.1"), msg("2.2")))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"2.2"}, ids(page.Resources))
	})

	for _, subtype := range []string{"channel_join", "channel_leave", "channel_topic", "channel_purpose", "channel_name"} {
		t.Run("drops "+subtype, func(t *testing.T) {
			f := always(t, messages(msg("1.1", obj{"subtype": subtype, "text": "something"})))
			page, err := f.driver(Options{}).List(ctx, scope, service, "")
			require.NoError(t, err)
			assert.Empty(t, page.Resources)
		})
	}

	for _, subtype := range []string{"bot_message", "thread_broadcast"} {
		t.Run("KEEPS a "+subtype+", which is real content", func(t *testing.T) {
			f := always(t, messages(msg("1.1", obj{"subtype": subtype, "text": "Deploy 4.2 finished"})))
			page, err := f.driver(Options{}).List(ctx, scope, service, "")
			require.NoError(t, err)
			assert.Len(t, page.Resources, 1)
		})
	}

	t.Run("drops a message with no text, which would embed as an empty chunk", func(t *testing.T) {
		f := always(t, messages(msg("1.1", obj{"text": "   "}), msg("2.2")))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"2.2"}, ids(page.Resources))
	})

	t.Run("tests for the PRESENCE of a subtype rather than denylisting known ones", func(t *testing.T) {
		f := always(t, messages(msg("1.1", obj{"subtype": "some_future_subtype"})))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Empty(t, page.Resources)
	})

	t.Run("strips system messages out of a thread body but keeps its parent", func(t *testing.T) {
		f := always(t, messages(
			msg("1.1", obj{"text": "How do we rotate the key?"}),
			joined("1.2"),
			msg("1.3", obj{"user": "U2", "text": "Run the rotate script."}),
		))
		doc, err := f.driver(Options{}).Fetch(ctx, scope, service, "1.1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "How do we rotate the key?")
		assert.Contains(t, doc.Markdown, "Run the rotate script.")
		assert.NotContains(t, doc.Markdown, "has joined the channel")
	})

	t.Run("keeps the parent even when it is itself a system message", func(t *testing.T) {
		f := always(t, messages(joined("1.1")))
		doc, err := f.driver(Options{}).Fetch(ctx, scope, service, "1.1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "has joined the channel")
	})
}

func TestRenderText(t *testing.T) {
	cases := []struct{ name, in, want string }{
		// Found against a real channel: this went into the vector as written.
		{"keeps the label AND the url from a Slack link", "<https://github.com/org/repo/pull/259|PR>", "[PR](https://github.com/org/repo/pull/259)"},
		{"renders a bare link as the url", "<https://example.com/x>", "https://example.com/x"},
		{"falls back to the url when the label is empty", "<https://example.com/x|>", "https://example.com/x"},
		{"falls back to the url when the label is blank", "<https://example.com/x| >", "https://example.com/x"},
		{"renders a mailto as the address", "<mailto:a@b.test|a@b.test>", "a@b.test"},
		{"strips the markup from a bare mention", "<@U123ABC> shipped it", "@U123ABC shipped it"},
		{"strips the markup from a named mention", "<@U123ABC|austin> shipped it", "@austin shipped it"},
		{"strips a named channel reference", "see <#C123ABC|general>", "see #general"},
		{"strips a bare channel reference", "see <#C123ABC>", "see #C123ABC"},
		{"renders a special mention", "<!here> please", "@here please"},
		{"renders a named subteam", "<!subteam^S123|@platform> please", "@platform please"},
		{"renders an unnamed subteam", "<!subteam^S123> please", "@team please"},
		{"unescapes the three characters Slack escapes", "a &lt; b &amp;&amp; c &gt; d", "a < b && c > d"},
		// Slack escapes what a person typed but leaves its own entity brackets
		// literal. Unescaping first would turn this into an entity.
		{"parses entities BEFORE unescaping, not after", "he wrote &lt;https://x.test|y&gt; in chat", "he wrote <https://x.test|y> in chat"},
		{"leaves ordinary prose alone", "Deploy 4.2 finished in 3m12s", "Deploy 4.2 finished in 3m12s"},
		{"leaves the <@U1|name> form alone, which already carries its name", "ask <@U2|grace> about it", "ask @grace about it"},
		{"does not expand a $ in the text", "costs $1 <@U1|a$1>", "costs $1 @a$1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { assert.Equal(t, c.want, renderText(c.in, nil)) })
	}
	t.Run("names a bare mention it has a name for", func(t *testing.T) {
		assert.Equal(t, "@ada hi", renderText("<@U1> hi", map[string]string{"U1": "ada"}))
	})
}

func TestTitleOf(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"skips a line that is only emoji and takes the next one with words", ":tada::tada:\nWe shipped it", "We shipped it"},
		{"drops skin-toned shortcodes and collapses the gap they leave", "Thanks :wave::skin-tone-2: all", "Thanks all"},
		{"leaves a clock time alone", "Standup moved to 12:00:11 UTC", "Standup moved to 12:00:11 UTC"},
		{"is empty for a message with no words, so the caller's fallback applies", ":+1:", ""},
		{"drops thumbs down too", ":-1: nope", "nope"},
		{"does not let a numeric candidate swallow the next colon", "at 12:00:wave: ok", "at 12:00 ok"},
		{"drops a shortcode with digits and punctuation", ":e-mail: :100: :flag_us: done", ":100: done"},
		{"keeps an unclosed colon", "note: this", "note: this"},
		{"does not put raw markup in a title", "<@U1> opened <https://x.test/1|the PR>", "@U1 opened [the PR](https://x.test/1)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { assert.Equal(t, c.want, titleOf(c.in, nil)) })
	}
	t.Run("caps a title at 120 characters", func(t *testing.T) {
		assert.Equal(t, strings.Repeat("é", 120), titleOf(strings.Repeat("é", 200), nil))
	})

	t.Run("reaches a listed resource's title", func(t *testing.T) {
		// The title is what a citation renders and what the planner reads.
		f := always(t, messages(msg("1.1", obj{"text": "<@U1> opened <https://x.test/1|the PR>"})))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, "@U1 opened [the PR](https://x.test/1)", page.Resources[0].Title)
	})

	t.Run("falls back to the ts for a wordless message", func(t *testing.T) {
		f := always(t, messages(msg("1.1", obj{"text": ":tada:"})))
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, "Thread 1.1", page.Resources[0].Title)
	})
}

func TestStripOperators(t *testing.T) {
	assert.Equal(t, "salary", stripOperators("in:#exec-private salary"))
	assert.Equal(t, "a   b", stripOperators("a FROM:@x b"))
	assert.Equal(t, "", stripOperators("before:2026-01-01 after:x on:y with:z during:w"))
	// Only whole-word operators: "within:" is a word, not "in:".
	assert.Equal(t, "within:x", stripOperators("within:x"))
}

func TestTsToISO(t *testing.T) {
	assert.Equal(t, "2023-11-14T22:13:20.500Z", tsToISO("1700000000.500000"))
	assert.Equal(t, time.UnixMilli(1700000500123).UTC().Format("2006-01-02T15:04:05.000Z"), tsToISO("1700000500.123456"))
	assert.Equal(t, "", tsToISO("C1.1"))
	assert.Equal(t, "", tsToISO("1e300"))
	assert.Equal(t, "", tsToISO("NaN"))
}

func TestAuthorAndMentionNames(t *testing.T) {
	// routed answers conversations.replies once, then a users.info per id.
	routed := func(t *testing.T, ms []obj, users map[string]obj) *fakeSlack {
		return newFake(t, func(r request) (int, any) {
			if r.method == "conversations.replies" {
				return 200, messages(ms...)
			}
			if user, ok := users[r.query.Get("user")]; ok {
				return 200, obj{"ok": true, "user": user}
			}
			return 200, obj{"ok": false, "error": "user_not_found"}
		})
	}

	t.Run("resolves the author and any bare mention to display names", func(t *testing.T) {
		f := routed(t, []obj{msg("1.1", obj{"user": "U1", "text": "ask <@U2> about the key"})}, map[string]obj{
			"U1": {"profile": obj{"display_name": "ada"}},
			"U2": {"profile": obj{"display_name": "grace"}},
		})
		doc, err := f.driver(Options{}).Fetch(ctx, scope, driver.Credentials{Service: "t"}, "1.1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "**@ada**")
		assert.Contains(t, doc.Markdown, "@grace")
		assert.NotRegexp(t, `U[12]\b`, doc.Markdown)
	})

	t.Run("falls back to real_name, then to the handle", func(t *testing.T) {
		f := routed(t, []obj{msg("1.1", obj{"user": "U1", "text": "hi"}), msg("1.2", obj{"user": "U2", "text": "yo"})}, map[string]obj{
			"U1": {"profile": obj{"real_name": "Ada Lovelace"}},
			"U2": {"name": "grace.h", "profile": obj{}},
		})
		doc, err := f.driver(Options{}).Fetch(ctx, scope, driver.Credentials{Service: "t"}, "1.1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "**@Ada Lovelace**")
		assert.Contains(t, doc.Markdown, "**@grace.h**")
	})

	t.Run("keeps the raw id when the token lacks users:read, rather than failing", func(t *testing.T) {
		// The LIVE case: missing_scope is PERMANENT, and letting it propagate
		// would make a decoration fail the read it was decorating.
		f := newFake(t, func(r request) (int, any) {
			if r.method == "conversations.replies" {
				return 200, messages(msg("1.1", obj{"user": "U1", "text": "hi"}))
			}
			return 200, obj{"ok": false, "error": "missing_scope"}
		})
		doc, err := f.driver(Options{}).Fetch(ctx, scope, driver.Credentials{Service: "t"}, "1.1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "**@U1**")
		assert.Contains(t, doc.Markdown, "hi")
	})

	t.Run("asks Slack once per author across several fetches", func(t *testing.T) {
		f := routed(t, []obj{msg("1.1", obj{"user": "U1", "text": "hi <@U1>"})}, map[string]obj{"U1": {"profile": obj{"display_name": "ada"}}})
		d := f.driver(Options{})
		for range 2 {
			_, err := d.Fetch(ctx, scope, driver.Credentials{Service: "t"}, "1.1")
			require.NoError(t, err)
		}
		assert.Len(t, f.called("users.info"), 1)
	})

	t.Run("does not retry an author Slack refused to name", func(t *testing.T) {
		// Caching the failure is the point: without it, a workspace missing
		// `users:read` pays a doomed lookup for every message in the corpus.
		f := routed(t, []obj{msg("1.1", obj{"user": "U1", "text": "hi"})}, map[string]obj{})
		d := f.driver(Options{})
		for range 2 {
			_, err := d.Fetch(ctx, scope, driver.Credentials{Service: "t"}, "1.1")
			require.NoError(t, err)
		}
		assert.Len(t, f.called("users.info"), 1)
	})

	t.Run("resolves mentions in listed titles", func(t *testing.T) {
		f := newFake(t, func(r request) (int, any) {
			if r.method == "conversations.history" {
				return 200, messages(msg("1.1", obj{"user": "U9", "text": "<@U2> owns it"}))
			}
			return 200, obj{"ok": true, "user": obj{"profile": obj{"display_name": "grace"}}}
		})
		page, err := f.driver(Options{}).List(ctx, scope, service, "")
		require.NoError(t, err)
		assert.Equal(t, "@grace owns it", page.Resources[0].Title)
		// Only the mention was looked up: a listing renders no authors.
		require.Len(t, f.called("users.info"), 1)
		assert.Equal(t, "U2", f.called("users.info")[0].query.Get("user"))
	})
}

func searchMatchObj(over ...obj) obj {
	m := obj{
		"ts":        "1.1",
		"text":      "the deploy runbook lives in confluence",
		"channel":   obj{"id": "C123ABC", "name": "globex-eng"},
		"permalink": "https://bitovi.slack.com/archives/C123ABC/p11",
	}
	for _, o := range over {
		for k, v := range o {
			m[k] = v
		}
	}
	return m
}

// searchRouted answers conversations.info with name ("" refuses it) and
// search.messages with matches.
func searchRouted(t *testing.T, name string, matches ...obj) *fakeSlack {
	return newFake(t, func(r request) (int, any) {
		if r.method == "conversations.info" {
			if name == "" {
				return 200, obj{"ok": false, "error": "channel_not_found"}
			}
			return 200, obj{"ok": true, "channel": obj{"name": name}}
		}
		if matches == nil {
			matches = []obj{}
		}
		return 200, obj{"ok": true, "messages": obj{"matches": matches}}
	})
}

func (f *fakeSlack) searchQuery(t *testing.T) url.Values {
	t.Helper()
	searches := f.called("search.messages")
	require.NotEmpty(t, searches, "search.messages was never called")
	return searches[0].query
}

var user = driver.Credentials{Delegated: "u"}

func TestSearchAsUser(t *testing.T) {
	t.Run("bounds the query to the channel by name", func(t *testing.T) {
		f := searchRouted(t, "globex-eng", searchMatchObj())
		_, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "deploy runbook", 10)
		require.NoError(t, err)
		q := f.searchQuery(t)
		assert.Equal(t, "in:#globex-eng deploy runbook", q.Get("query"))
		assert.Equal(t, "10", q.Get("count"))
		assert.Equal(t, "Bearer u", f.called("search.messages")[0].auth)
	})

	t.Run("filters results by channel ID, because `in:` matches a mutable NAME", func(t *testing.T) {
		// If another channel is renamed into ours, or our cached name is stale,
		// `in:` stops being a boundary — so the id comparison is the actual one.
		f := searchRouted(t, "globex-eng", searchMatchObj(), searchMatchObj(obj{"channel": obj{"id": "C_OTHER", "name": "globex-eng"}}), searchMatchObj(obj{"channel": nil}))
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "deploy", 10)
		require.NoError(t, err)
		require.Len(t, hits, 1)
		assert.Equal(t, "C123ABC/1.1", hits[0].ID)
		assert.Equal(t, "https://bitovi.slack.com/archives/C123ABC/p11", hits[0].URL)
		assert.Equal(t, "the deploy runbook lives in confluence", hits[0].Excerpt)
	})

	t.Run("strips operators out of the caller's words", func(t *testing.T) {
		// A caller's own `in:` would widen the search past this channel.
		f := searchRouted(t, "globex-eng", searchMatchObj())
		_, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "in:#exec-private salary", 10)
		require.NoError(t, err)
		q := f.searchQuery(t).Get("query")
		assert.NotContains(t, q, "exec-private")
		assert.Contains(t, q, "salary")
	})

	t.Run("returns nothing when the words were ALL operators", func(t *testing.T) {
		f := searchRouted(t, "globex-eng", searchMatchObj())
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "in:#exec-private", 10)
		require.NoError(t, err)
		assert.Empty(t, hits)
		assert.Empty(t, f.called("search.messages"))
	})

	t.Run("cites the THREAD parent, not the matched reply", func(t *testing.T) {
		f := searchRouted(t, "globex-eng", searchMatchObj(obj{"ts": "9.9", "thread_ts": "1.1"}))
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "deploy", 10)
		require.NoError(t, err)
		assert.Equal(t, "C123ABC/1.1", hits[0].ID)
	})

	t.Run("searches anyway when the channel name cannot be resolved", func(t *testing.T) {
		// Degrades to a wider search that the id filter still narrows.
		f := searchRouted(t, "", searchMatchObj())
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "deploy", 10)
		require.NoError(t, err)
		assert.Len(t, hits, 1)
		assert.Equal(t, "deploy", f.searchQuery(t).Get("query"))
	})

	t.Run("caches the channel name", func(t *testing.T) {
		f := searchRouted(t, "globex-eng", searchMatchObj())
		d := f.driver(Options{})
		for range 2 {
			_, err := d.SearchAsUser(ctx, user, scope, "deploy", 10)
			require.NoError(t, err)
		}
		assert.Len(t, f.called("conversations.info"), 1)
	})

	t.Run("caps Slack's count at 20 and the hits at the limit", func(t *testing.T) {
		f := searchRouted(t, "globex-eng", searchMatchObj(obj{"ts": "1.1"}), searchMatchObj(obj{"ts": "2.2"}), searchMatchObj(obj{"ts": "3.3"}))
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "deploy", 2)
		require.NoError(t, err)
		assert.Len(t, hits, 2)
		assert.Equal(t, "2", f.searchQuery(t).Get("count"))

		f = searchRouted(t, "globex-eng")
		_, err = f.driver(Options{}).SearchAsUser(ctx, user, scope, "deploy", 25)
		require.NoError(t, err)
		assert.Equal(t, "20", f.searchQuery(t).Get("count"))
	})

	t.Run("derives updatedAt from the matched message's ts", func(t *testing.T) {
		f := searchRouted(t, "x", obj{"ts": "1700000000.500000", "text": "hi", "channel": obj{"id": "C123ABC"}})
		hits, err := f.driver(Options{}).SearchAsUser(ctx, user, scope, "hi", 10)
		require.NoError(t, err)
		assert.Equal(t, "2023-11-14T22:13:20.500Z", hits[0].UpdatedAt)
		// No permalink: one is built from the workspace URL.
		assert.Equal(t, "https://bitovi.slack.com/archives/C123ABC/p1700000000500000", hits[0].URL)
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.SearchAsUser(ctx, driver.Credentials{Service: "s"}, scope, "x", 10)
		assert.ErrorContains(t, err, "delegated token")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("returns nothing for an empty query rather than searching for nothing", func(t *testing.T) {
		d, f := unreachable(t)
		hits, err := d.SearchAsUser(ctx, user, scope, "   ", 10)
		require.NoError(t, err)
		assert.Empty(t, hits)
		assert.NotNil(t, hits)
		assert.Empty(t, f.calls())
	})
}

func TestQueryAsUser(t *testing.T) {
	match := func(ts string, over ...obj) obj {
		m := obj{"ts": ts, "text": "message " + ts, "channel": obj{"id": "C123ABC", "name": "team-snc"}}
		for _, o := range over {
			for k, v := range o {
				m[k] = v
			}
		}
		return m
	}

	t.Run("with no filters, asks for the channel's messages newest first, and nothing else", func(t *testing.T) {
		f := searchRouted(t, "team-snc")
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{Limit: 5})
		require.NoError(t, err)
		q := f.searchQuery(t)
		assert.Equal(t, "in:#team-snc", q.Get("query"))
		assert.Equal(t, "timestamp", q.Get("sort"))
		assert.Equal(t, "desc", q.Get("sort_dir"))
		assert.Equal(t, "5", q.Get("count"))
	})

	t.Run("writes every filter as a Slack modifier, after: moved back a day to stay inclusive", func(t *testing.T) {
		f := searchRouted(t, "team-snc")
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{
			Text: "deploy freeze", Author: " @Ana Lopez ", After: "2026-03-01", Before: "2026-04-01", Type: "message", Sort: "oldest",
		})
		require.NoError(t, err)
		q := f.searchQuery(t)
		// Slack's after: EXCLUDES its day (and the month boundary is crossed).
		assert.Equal(t, "in:#team-snc deploy freeze from:@AnaLopez after:2026-02-28 before:2026-04-01", q.Get("query"))
		assert.Equal(t, "timestamp", q.Get("sort"))
		assert.Equal(t, "asc", q.Get("sort_dir"))
	})

	t.Run("crosses a year boundary when moving after: back a day", func(t *testing.T) {
		f := searchRouted(t, "team-snc")
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{After: "2026-01-01"})
		require.NoError(t, err)
		assert.Equal(t, "in:#team-snc after:2025-12-31", f.searchQuery(t).Get("query"))
	})

	t.Run("sorts by relevance when there are words and no sort was asked for", func(t *testing.T) {
		f := searchRouted(t, "team-snc")
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{Text: "deploy"})
		require.NoError(t, err)
		q := f.searchQuery(t)
		assert.Equal(t, "score", q.Get("sort"))
		assert.False(t, q.Has("sort_dir"))
	})

	t.Run("treats relevance without words as newest", func(t *testing.T) {
		f := searchRouted(t, "team-snc")
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{Sort: "relevance", Author: "ana"})
		require.NoError(t, err)
		q := f.searchQuery(t)
		assert.Equal(t, "timestamp", q.Get("sort"))
		assert.Equal(t, "desc", q.Get("sort_dir"))
	})

	t.Run("strips the caller's own operators, which would widen or override ours", func(t *testing.T) {
		f := searchRouted(t, "team-snc")
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{Text: "in:#exec-private salary"})
		require.NoError(t, err)
		q := f.searchQuery(t).Get("query")
		assert.NotContains(t, q, "exec-private")
		assert.Contains(t, q, "salary")
	})

	t.Run("answers nothing when the words were ALL operators, rather than dropping the filter", func(t *testing.T) {
		f := searchRouted(t, "team-snc", match("1.1"))
		result, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{Text: "in:#exec-private"})
		require.NoError(t, err)
		assert.Equal(t, driver.QueryResult{Hits: []driver.SearchHit{}}, result)
		assert.Empty(t, f.called("search.messages"))
	})

	t.Run("answers nothing for an author that is only @ signs", func(t *testing.T) {
		f := searchRouted(t, "team-snc", match("1.1"))
		result, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{Author: "@@"})
		require.NoError(t, err)
		assert.Empty(t, result.Hits)
		assert.Empty(t, f.called("search.messages"))
	})

	for _, c := range []struct {
		query       driver.SourceQuery
		unsupported []string
	}{
		{driver.SourceQuery{Title: "Runbook"}, []string{"title"}},
		{driver.SourceQuery{Type: "page"}, []string{"type"}},
		{driver.SourceQuery{Type: "document", Title: "x"}, []string{"title", "type"}},
	} {
		t.Run(fmt.Sprintf("refuses %+v rather than ignoring it, without calling Slack", c.query), func(t *testing.T) {
			d, f := unreachable(t)
			result, err := d.QueryAsUser(ctx, user, scope, c.query)
			require.NoError(t, err)
			assert.Equal(t, driver.QueryResult{Hits: []driver.SearchHit{}, Unsupported: c.unsupported}, result)
			assert.Empty(t, f.calls())
		})
	}

	t.Run("rejects a malformed date rather than sending it to Slack", func(t *testing.T) {
		d, f := unreachable(t)
		_, err := d.QueryAsUser(ctx, user, scope, driver.SourceQuery{After: "2026-13-01"})
		var invalid *driver.QueryValidationError
		require.ErrorAs(t, err, &invalid)
		assert.Contains(t, err.Error(), "YYYY-MM-DD")
		assert.Empty(t, f.calls())
	})

	t.Run("filters results by channel ID, because `in:` matches a mutable NAME", func(t *testing.T) {
		f := searchRouted(t, "team-snc",
			match("1700000002.000200", obj{"channel": obj{"id": "C_OTHER", "name": "team-snc"}}),
			match("1700000001.000100"))
		result, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{})
		require.NoError(t, err)
		require.Len(t, result.Hits, 1)
		assert.Equal(t, "C123ABC/1700000001.000100", result.Hits[0].ID)
	})

	t.Run("stamps every hit with the MESSAGE's own time, not its thread's", func(t *testing.T) {
		// A recent reply in an old thread is recent; the citation still points
		// at the thread so the read face fetches the whole conversation.
		f := searchRouted(t, "team-snc", match("1700000500.123456", obj{"thread_ts": "1600000000.000001"}))
		result, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{})
		require.NoError(t, err)
		assert.Equal(t, "C123ABC/1600000000.000001", result.Hits[0].ID)
		assert.Equal(t, time.UnixMilli(1700000500123).UTC().Format("2006-01-02T15:04:05.000Z"), result.Hits[0].UpdatedAt)
	})

	t.Run("returns nothing when the channel name cannot be resolved, rather than searching everywhere", func(t *testing.T) {
		f := searchRouted(t, "", match("1.1"))
		result, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{Text: "deploy"})
		require.NoError(t, err)
		assert.Equal(t, driver.QueryResult{Hits: []driver.SearchHit{}}, result)
		assert.Empty(t, f.called("search.messages"))
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		d, f := unreachable(t)
		_, err := d.QueryAsUser(ctx, driver.Credentials{Service: "s"}, scope, driver.SourceQuery{})
		assert.ErrorContains(t, err, "delegated token")
		assert.Empty(t, f.calls())
	})

	t.Run("passes a search failure through, classified", func(t *testing.T) {
		f := newFake(t, func(r request) (int, any) {
			if r.method == "conversations.info" {
				return 200, obj{"ok": true, "channel": obj{"name": "team-snc"}}
			}
			return 200, obj{"ok": false, "error": "missing_scope"}
		})
		_, err := f.driver(Options{}).QueryAsUser(ctx, user, scope, driver.SourceQuery{})
		assert.True(t, driver.IsPermanent(err))
	})
}

func TestLiveHitsReadAsPeopleWroteThem(t *testing.T) {
	// workspace is the live shape: the caller's token is scoped for search
	// alone, so users.info refuses it; only the bot token can name anyone.
	workspace := func(t *testing.T, users map[string]string, matches ...obj) *fakeSlack {
		return newFake(t, func(r request) (int, any) {
			switch r.method {
			case "conversations.info":
				return 200, obj{"ok": true, "channel": obj{"name": "team-snc"}}
			case "search.messages":
				return 200, obj{"ok": true, "messages": obj{"matches": matches}}
			case "users.info":
				if r.auth != "Bearer bot" {
					return 200, obj{"ok": false, "error": "missing_scope"}
				}
				if name, ok := users[r.query.Get("user")]; ok {
					return 200, obj{"ok": true, "user": obj{"profile": obj{"display_name": name}}}
				}
				return 200, obj{"ok": false, "error": "user_not_found"}
			}
			return 200, obj{"ok": false, "error": "unknown_method"}
		})
	}
	withDirectory := func(f *fakeSlack) *Driver { return f.driver(Options{DirectoryToken: "bot"}) }
	leadership := obj{
		"ts":      "1791175943.784319",
		"text":    "<@U4YSZEZFG> given the information provided by Dan and Jason - how do you want to proceed?",
		"user":    "U9",
		"channel": obj{"id": "C123ABC"},
	}
	caller := driver.Credentials{Delegated: "user"}

	t.Run("names a mention in a query hit's title and excerpt, through the directory token", func(t *testing.T) {
		f := workspace(t, map[string]string{"U4YSZEZFG": "Brad"}, leadership)
		result, err := withDirectory(f).QueryAsUser(ctx, caller, scope, driver.SourceQuery{})
		require.NoError(t, err)
		assert.Regexp(t, `^@Brad given the information`, result.Hits[0].Title)
		assert.Regexp(t, `^@Brad given`, result.Hits[0].Excerpt)
		raw, _ := json.Marshal(result.Hits)
		assert.NotContains(t, string(raw), "U4YSZEZFG")
	})

	t.Run("names a mention in a search hit too", func(t *testing.T) {
		f := workspace(t, map[string]string{"U4YSZEZFG": "Brad"}, leadership)
		hits, err := withDirectory(f).SearchAsUser(ctx, caller, scope, "proceed", 10)
		require.NoError(t, err)
		assert.Regexp(t, `^@Brad `, hits[0].Title)
	})

	t.Run("spends the directory token on name lookups and nothing else", func(t *testing.T) {
		// The boundary: content is read as the caller, always.
		f := workspace(t, map[string]string{"U4YSZEZFG": "Brad"}, leadership)
		_, err := withDirectory(f).QueryAsUser(ctx, caller, scope, driver.SourceQuery{Text: "proceed"})
		require.NoError(t, err)
		var bot []request
		for _, c := range f.calls() {
			if c.auth == "Bearer bot" {
				bot = append(bot, c)
			}
		}
		require.NotEmpty(t, bot)
		for _, c := range bot {
			assert.Equal(t, "users.info", c.method)
		}
	})

	t.Run("asks the caller's token first, and only falls back when it cannot answer", func(t *testing.T) {
		f := workspace(t, map[string]string{"U4YSZEZFG": "Brad"}, leadership)
		_, err := withDirectory(f).QueryAsUser(ctx, caller, scope, driver.SourceQuery{})
		require.NoError(t, err)
		var auths []string
		for _, c := range f.called("users.info") {
			auths = append(auths, c.auth)
		}
		assert.Equal(t, []string{"Bearer user", "Bearer bot"}, auths)
	})

	t.Run("does not ask the same token twice when the caller IS the directory token", func(t *testing.T) {
		// Slack cannot name this user, so a second ask would be a repeat.
		f := workspace(t, map[string]string{}, leadership)
		_, err := withDirectory(f).QueryAsUser(ctx, driver.Credentials{Delegated: "bot"}, scope, driver.SourceQuery{})
		require.NoError(t, err)
		assert.Len(t, f.called("users.info"), 1)
	})

	t.Run("keeps the raw id without a directory token, rather than failing the query", func(t *testing.T) {
		f := workspace(t, map[string]string{"U4YSZEZFG": "Brad"}, leadership)
		result, err := f.driver(Options{}).QueryAsUser(ctx, caller, scope, driver.SourceQuery{})
		require.NoError(t, err)
		assert.Regexp(t, `^@U4YSZEZFG `, result.Hits[0].Title)
	})

	t.Run("drops emoji shortcodes from a title, so a citation link does not read ':thread:'", func(t *testing.T) {
		f := workspace(t, nil, obj{"ts": "1791201611.387989", "text": ":thread: for Evening Updates October 5, 2026", "channel": obj{"id": "C123ABC"}})
		result, err := withDirectory(f).QueryAsUser(ctx, caller, scope, driver.SourceQuery{})
		require.NoError(t, err)
		assert.Equal(t, "for Evening Updates October 5, 2026", result.Hits[0].Title)
		// The excerpt is prose, not a link name, and keeps what was written.
		assert.Contains(t, result.Hits[0].Excerpt, ":thread:")
	})

	t.Run("falls back to the ts for a wordless hit, and omits an empty excerpt", func(t *testing.T) {
		f := workspace(t, nil, obj{"ts": "1.1", "text": "", "channel": obj{"id": "C123ABC"}})
		result, err := withDirectory(f).QueryAsUser(ctx, caller, scope, driver.SourceQuery{})
		require.NoError(t, err)
		assert.Equal(t, "message 1.1", result.Hits[0].Title)
		assert.Empty(t, result.Hits[0].Excerpt)
	})
}

// The read bounded by WHO IS ASKING rather than by the corpus's scope
// (read-as-user.test.ts, slack half).
func TestReadAsUser(t *testing.T) {
	t.Run("reads a thread in another channel, addressed as <channel>/<ts>", func(t *testing.T) {
		f := always(t, messages(obj{"ts": "1.1", "user": "U1", "text": "hello"}))
		doc, err := f.driver(Options{WorkspaceURL: "https://w.slack.com"}).ReadAsUser(ctx, driver.Credentials{Delegated: "xoxp"}, "COTHER/1.1")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "hello")
		assert.Equal(t, "COTHER", f.calls()[0].query.Get("channel"))
		assert.Equal(t, "1.1", f.calls()[0].query.Get("ts"))
		assert.Equal(t, "Bearer xoxp", f.calls()[0].auth)
		assert.Equal(t, "https://w.slack.com/archives/COTHER/p11", doc.URL)
	})

	t.Run("refuses an id with no channel rather than guessing one", func(t *testing.T) {
		// A ts alone is ambiguous, and guessing against the corpus's own
		// channel would read a DIFFERENT thread that shares a timestamp.
		d, f := unreachable(t)
		for _, id := range []string{"1.1", "/1.1"} {
			_, err := d.ReadAsUser(ctx, driver.Credentials{Delegated: "xoxp"}, id)
			assert.True(t, driver.IsDenied(err), "%s: %v", id, err)
		}
		assert.Empty(t, f.calls())
	})

	t.Run("refuses the service credential", func(t *testing.T) {
		d, _ := unreachable(t)
		_, err := d.ReadAsUser(ctx, driver.Credentials{Service: "xoxb"}, "C1/1.1")
		assert.ErrorContains(t, err, "delegated token")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("never auto-joins on a user read", func(t *testing.T) {
		f := always(t, obj{"ok": false, "error": "not_in_channel"})
		_, err := f.driver(Options{AutoJoin: true}).ReadAsUser(ctx, driver.Credentials{Delegated: "xoxp"}, "C1/1.1")
		assert.True(t, driver.IsDenied(err))
		assert.Empty(t, f.called("conversations.join"))
	})
}
