package sessionpage

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/html"
)

func entryWith(turns ...Turn) Entry {
	return Entry{Token: "tok_123", SessionID: "s", Owner: "acme", Repo: "widgets", IssueNumber: 42, Turns: turns}
}

func TestRenderMarkdownBasics(t *testing.T) {
	assert.Equal(t, "<p><strong>bold</strong> and <em>it</em></p>\n", renderMarkdown("**bold** and *it*"))
	assert.Equal(t, "", renderMarkdown(""))
	assert.Contains(t, renderMarkdown("- a\n- b"), "<li>a</li>")
	assert.Contains(t, renderMarkdown("| h |\n|---|\n| 1 |"), "<td>1</td>")
	assert.Contains(t, renderMarkdown("~~gone~~"), "<del>gone</del>")
	assert.Contains(t, renderMarkdown("see https://example.com now"), `<a href="https://example.com">https://example.com</a>`)
	assert.Contains(t, renderMarkdown("[x](https://e.com?a=1&b=2)"), `href="https://e.com?a=1&amp;b=2"`)
	// Parity with the TS gateway, which escapes &<>"' before parsing: a code
	// span shows such characters entity-encoded, and `>` is not a blockquote.
	assert.Contains(t, renderMarkdown("`a < b`"), "<code>a &amp;lt; b</code>")
	assert.Equal(t, "<p>&gt; quote</p>\n", renderMarkdown("> quote"))
}

// Untrusted input (model output, caller prompts) must never produce live
// markup: every payload below is checked against the parsed DOM, not just by
// substring, so an injected element or handler attribute anywhere fails.
func TestRenderNeutralizesInjection(t *testing.T) {
	payloads := []string{
		"<script>alert(1)</script>",
		"</div><script>alert(1)</script>",
		`<img src=x onerror="alert(1)">`,
		`<a href="javascript:alert(1)">x</a>`,
		"[click](javascript:alert(1))",
		"[click](JaVaScRiPt:alert(1))",
		"[click](vbscript:msgbox(1))",
		"[click](data:text/html;base64,PHNjcmlwdD5hbGVydCgxKTwvc2NyaXB0Pg==)",
		"![x](javascript:alert(1))",
		"<javascript:alert(1)>",
		"```\n</code></pre><script>alert(1)</script>\n```",
		"`</code><script>alert(1)</script>`",
		`<svg onload=alert(1)>`,
		`<iframe src="https://evil.example"></iframe>`,
		"[x](https://ok.example \"\\\" onmouseover=\\\"alert(1)\")",
		"<!-- --><script>alert(1)</script>",
		"<style>body{display:none}</style>",
	}
	for _, p := range payloads {
		t.Run(p, func(t *testing.T) {
			for _, where := range []string{"request", "result", "error"} {
				turn := Turn{Request: "ok", Status: TurnSucceeded}
				switch where {
				case "request":
					turn.Request = p
				case "result":
					turn.Result = p
				case "error":
					turn.Status, turn.Error = TurnFailed, p
				}
				page := Render(entryWith(turn), RenderOptions{})
				assertNoInjectedMarkup(t, page)

				live := Render(entryWith(turn), RenderOptions{Live: true})
				assertNoInjectedMarkup(t, live)
			}
		})
	}
}

// assertNoInjectedMarkup parses page and fails on anything an attacker could
// use: a script beyond the page's own live-log script, an element the
// template never emits, an on* attribute, or a script-capable URL.
func assertNoInjectedMarkup(t *testing.T, page string) {
	t.Helper()
	doc, err := html.Parse(strings.NewReader(page))
	require.NoError(t, err)
	allowed := map[string]bool{
		"html": true, "head": true, "body": true, "meta": true, "title": true, "style": true,
		"h1": true, "h2": true, "p": true, "a": true, "article": true, "div": true, "span": true,
		"pre": true, "code": true, "form": true, "label": true, "textarea": true, "button": true,
		"script": true, "strong": true, "em": true, "ul": true, "ol": true, "li": true, "del": true,
		"img": true, "table": true, "thead": true, "tbody": true, "tr": true, "th": true, "td": true,
		"input": true, "hr": true, "br": true, "blockquote": true,
	}
	scripts, styles := 0, 0
	var walk func(n *html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode {
			assert.True(t, allowed[n.Data], "unexpected element <%s>", n.Data)
			switch n.Data {
			case "script":
				scripts++
				body := ""
				if n.FirstChild != nil {
					body = n.FirstChild.Data
				}
				assert.Contains(t, body, "new EventSource(", "only the page's own live-log script may exist")
				assert.NotContains(t, body, "alert(")
			case "style":
				styles++
			}
			for _, a := range n.Attr {
				assert.False(t, strings.HasPrefix(strings.ToLower(a.Key), "on"), "event handler attribute %s on <%s>", a.Key, n.Data)
				if a.Key == "href" || a.Key == "src" || a.Key == "action" {
					v := strings.ToLower(strings.TrimSpace(a.Val))
					for _, bad := range []string{"javascript:", "vbscript:", "data:"} {
						assert.False(t, strings.HasPrefix(v, bad), "%s=%q on <%s>", a.Key, a.Val, n.Data)
					}
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(doc)
	assert.LessOrEqual(t, scripts, 1)
	assert.Equal(t, 1, styles, "only the page's own <style>")
}

func TestRenderEscapesHeaderFields(t *testing.T) {
	e := entryWith()
	e.Owner = `<script>alert(1)</script>`
	e.Repo = `"><img src=x onerror=alert(1)>`
	page := Render(e, RenderOptions{})
	assertNoInjectedMarkup(t, page)
	assert.Contains(t, page, "<title>&lt;script&gt;alert(1)&lt;/script&gt;/&quot;&gt;&lt;img src=x onerror=alert(1)&gt; #42 -- agent session</title>")
}

func TestRenderPage(t *testing.T) {
	t.Run("empty history", func(t *testing.T) {
		page := Render(entryWith(), RenderOptions{})
		assert.Contains(t, page, "<p>No turns yet.</p>")
		assert.NotContains(t, page, `http-equiv="refresh"`)
		assert.Contains(t, page, `<a href="https://github.com/acme/widgets/issues/42">View issue on GitHub</a>`)
		assert.Contains(t, page, `<form method="post" action="/sessions/tok_123/prompts">`)
		assert.Contains(t, page, "<h1>acme/widgets #42 </h1>")
		assert.NotContains(t, page, "<script>")
		assert.True(t, strings.HasPrefix(page, "<!doctype html>\n"))
	})

	t.Run("pending turn meta-refreshes and shows no response", func(t *testing.T) {
		page := Render(entryWith(Turn{Request: "do it", Status: TurnPending}), RenderOptions{})
		assert.Contains(t, page, `<meta http-equiv="refresh" content="5">`)
		assert.Contains(t, page, `<p class="status status-pending">working…</p>`)
		assert.Contains(t, page, `<div class="request"><p>do it</p>`+"\n</div>")
		assert.Contains(t, page, `<p class="turn-index">#1</p>`)
		assert.NotContains(t, page, `class="response"`)
	})

	t.Run("completed turns render the result, else the error", func(t *testing.T) {
		page := Render(entryWith(
			Turn{Request: "a", Status: TurnSucceeded, Result: "**yes**"},
			Turn{Request: "b", Status: TurnFailed, Error: "it broke"},
			Turn{Request: "c", Status: TurnSucceeded},
		), RenderOptions{})
		assert.Contains(t, page, `<div class="response"><p><strong>yes</strong></p>`+"\n</div>")
		assert.Contains(t, page, `<p class="status status-failed">failed</p>`)
		assert.Contains(t, page, `<div class="response"><p>it broke</p>`)
		assert.Contains(t, page, `<p class="turn-index">#3</p>`)
		assert.Equal(t, 2, strings.Count(page, `class="response"`), "an empty outcome renders no response block")
		assert.NotContains(t, page, `http-equiv="refresh"`)
	})

	t.Run("live view streams instead of refreshing", func(t *testing.T) {
		page := Render(entryWith(Turn{Request: "do it", Status: TurnPending}), RenderOptions{Live: true})
		assert.NotContains(t, page, `http-equiv="refresh"`)
		assert.Contains(t, page, `<span class="live-badge">LIVE</span>`)
		assert.Contains(t, page, `new EventSource("/sessions/tok_123/live-events");`)
		assert.Contains(t, page, `log.textContent += e.data + "\n";`)
		assert.Contains(t, page, `<form method="post" action="/sessions/tok_123/live-prompt">`)
		assertNoInjectedMarkup(t, page)
	})
}
