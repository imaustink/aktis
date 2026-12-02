package sessionpage

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/extension"
)

// htmlEscaper matches the TypeScript gateway's escapeHtml exactly (including
// &quot; and &#39;, which html.EscapeString spells differently).
var htmlEscaper = strings.NewReplacer(
	"&", "&amp;",
	"<", "&lt;",
	">", "&gt;",
	`"`, "&quot;",
	"'", "&#39;",
)

func escapeHTML(raw string) string { return htmlEscaper.Replace(raw) }

// markdown is GFM (tables, strikethrough, autolinks, task lists), as `marked`
// renders by default. goldmark's HTML renderer is left in its safe default:
// raw HTML is omitted and dangerous link destinations (javascript:, vbscript:,
// file:, non-image data:) are dropped. Never add html.WithUnsafe() here -- the
// input is untrusted model output and caller prompts.
var markdown = goldmark.New(goldmark.WithExtensions(extension.GFM))

// renderMarkdown renders untrusted markdown to HTML.
//
// Escaping the raw text before handing it to the markdown renderer
// neutralizes any literal HTML in the source (e.g. a prompt containing
// "<script>") into inert entities, while most markdown syntax still renders.
// A side effect kept for parity with the TypeScript gateway: syntax that needs
// one of &<>"' (a `>` blockquote, a quoted link title) renders as literal
// text, and code spans/blocks show such characters entity-encoded.
func renderMarkdown(raw string) string {
	var buf bytes.Buffer
	if err := markdown.Convert([]byte(escapeHTML(raw)), &buf); err != nil {
		// Convert only fails on a writer error, which bytes.Buffer never
		// returns; fall back to plain escaped text regardless.
		return "<p>" + escapeHTML(raw) + "</p>\n"
	}
	return buf.String()
}

func turnHTML(turn Turn, index int) string {
	statusLabel := string(turn.Status)
	body := ""
	if turn.Status == TurnPending {
		statusLabel = "working…"
	} else {
		text := turn.Result
		if text == "" {
			text = turn.Error
		}
		body = renderMarkdown(text)
	}
	response := ""
	if body != "" {
		response = `<div class="response">` + body + `</div>`
	}
	return `<article class="turn">
  <p class="turn-index">#` + strconv.Itoa(index+1) + `</p>
  <div class="request">` + renderMarkdown(turn.Request) + `</div>
  <p class="status status-` + escapeHTML(string(turn.Status)) + `">` + escapeHTML(statusLabel) + `</p>
  ` + response + `
</article>`
}

// RenderOptions tunes [Render].
type RenderOptions struct {
	// Live renders the live-session view (ADR 0026): a LIVE badge, an inline
	// EventSource log, and a prompt form that posts to the live-prompt route.
	Live bool
}

// Render returns the session page's HTML: read-only turn history plus a form
// to send another prompt into the same session. Server-rendered; while a turn
// is pending (and not live) the page just meta-refreshes every 5s, the same
// "no new infra" spirit as the rest of the gateway.
//
// When Live is set, real-time streaming genuinely needs client JS -- the one
// deliberate exception to that spirit -- a small inline EventSource that
// appends each raw opencode event as one JSON line, deliberately NOT parsed
// into rich message/tool-call rendering (ADR 0026's "stays minimal" v1 scope),
// so it never breaks on an opencode event shape this code didn't anticipate.
// The log is written with textContent, so event data is never parsed as HTML.
func Render(entry Entry, opts RenderOptions) string {
	pending := false
	for _, t := range entry.Turns {
		if t.Status == TurnPending {
			pending = true
			break
		}
	}
	owner, repo := escapeHTML(entry.Owner), escapeHTML(entry.Repo)
	issueNumber := strconv.Itoa(entry.IssueNumber)
	// Owner/repo/token are escaped in attributes too: identical output for
	// any real GitHub name or generated token, and no attribute break-out if
	// a trigger's reply config ever renders something stranger.
	issueURL := escapeHTML("https://github.com/" + entry.Owner + "/" + entry.Repo + "/issues/" + issueNumber)
	promptAction := "/sessions/" + entry.Token + "/prompts"
	if opts.Live {
		promptAction = "/sessions/" + entry.Token + "/live-prompt"
	}

	refresh := ""
	if pending && !opts.Live {
		refresh = `<meta http-equiv="refresh" content="5">`
	}
	badge := ""
	if opts.Live {
		badge = `<span class="live-badge">LIVE</span>`
	}

	turns := make([]string, len(entry.Turns))
	for i, t := range entry.Turns {
		turns[i] = turnHTML(t, i)
	}
	history := strings.Join(turns, "\n")
	if history == "" {
		history = "<p>No turns yet.</p>"
	}

	live := ""
	if opts.Live {
		// json.Marshal escapes <, > and & as \u00XX, so the literal can never
		// close the <script> element.
		eventsURL, _ := json.Marshal("/sessions/" + entry.Token + "/live-events")
		live = `<h2>Live session</h2>
<pre id="live-log"></pre>
<script>
  (function () {
    var log = document.getElementById("live-log");
    var source = new EventSource(` + string(eventsURL) + `);
    source.onmessage = function (e) {
      log.textContent += e.data + "\n";
      log.scrollTop = log.scrollHeight;
    };
    source.addEventListener("session_ended", function (e) {
      log.textContent += "-- session ended: " + e.data + " --\n";
      source.close();
    });
  })();
</script>`
	}

	return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
` + refresh + `
<title>` + owner + `/` + repo + ` #` + issueNumber + ` -- agent session</title>
<style>
  body { font-family: system-ui, sans-serif; max-width: 48rem; margin: 2rem auto; padding: 0 1rem; color: #1a1a1a; }
  .turn { border: 1px solid #ddd; border-radius: 8px; padding: 0.75rem 1rem; margin-bottom: 1rem; }
  .status { text-transform: uppercase; font-size: 0.75rem; letter-spacing: 0.04em; color: #666; }
  .status-failed { color: #b00020; }
  .turn-index { font-weight: 600; margin: 0 0 0.25rem; }
  .request, .response { word-break: break-word; }
  .response { background: #f6f6f6; padding: 0.75rem; border-radius: 6px; }
  .request > :first-child, .response > :first-child { margin-top: 0; }
  .request > :last-child, .response > :last-child { margin-bottom: 0; }
  .request pre, .response pre { white-space: pre-wrap; }
  .live-badge { display: inline-block; background: #0a7a2f; color: #fff; font-size: 0.75rem; font-weight: 600; padding: 0.15rem 0.5rem; border-radius: 999px; vertical-align: middle; }
  #live-log { white-space: pre-wrap; word-break: break-word; background: #0d1117; color: #c9d1d9; padding: 0.75rem; border-radius: 6px; max-height: 24rem; overflow-y: auto; font-family: ui-monospace, monospace; font-size: 0.85rem; }
  textarea { width: 100%; box-sizing: border-box; font: inherit; padding: 0.5rem; }
  button { margin-top: 0.5rem; padding: 0.5rem 1.25rem; }
</style>
</head>
<body>
<h1>` + owner + `/` + repo + ` #` + issueNumber + ` ` + badge + `</h1>
<p><a href="` + issueURL + `">View issue on GitHub</a></p>
` + history + `
` + live + `
<form method="post" action="` + escapeHTML(promptAction) + `">
  <label for="prompt">Send another prompt into this session</label>
  <textarea id="prompt" name="prompt" rows="4" required></textarea>
  <button type="submit">Send</button>
</form>
</body>
</html>`
}
