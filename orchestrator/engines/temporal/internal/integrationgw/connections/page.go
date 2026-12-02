package connections

import "strings"

// Server-rendered HTML for the Connections page (docs/adr/0046). No framework
// and no client-side script, same as every other page this gateway serves --
// a list of cards with plain form posts is all it needs, and it keeps the
// page's CSP at `default-src 'none'`.

var htmlEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&#39;")

// EscapeHTML escapes &, <, >, " and '.
func EscapeHTML(raw string) string { return htmlEscaper.Replace(raw) }

const pageStyle = `
:root {
  --bg: #f6f7f9; --card: #ffffff; --text: #16181d; --muted: #5d6470; --border: #e2e5ea;
  --accent: #2f5bea; --accent-text: #ffffff; --ok: #1f8a4c; --warn: #b26a00; --danger: #c0362c;
  --highlight: #fff7e0; --chip: #eef0f4;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #111317; --card: #1a1d23; --text: #e8eaee; --muted: #9aa1ad; --border: #2b2f38;
    --accent: #6d8cff; --accent-text: #0b0d12; --ok: #4cc27f; --warn: #e3a33b; --danger: #ff6b5f;
    --highlight: #2a2412; --chip: #252a33;
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--bg); color: var(--text);
  font: 15px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }
main { max-width: 44rem; margin: 0 auto; padding: 2.5rem 1rem 4rem; }
header { display: flex; align-items: baseline; justify-content: space-between; gap: 1rem; flex-wrap: wrap; }
h1 { font-size: 1.5rem; margin: 0; }
.who { color: var(--muted); font-size: 0.875rem; display: flex; gap: 0.75rem; align-items: center; }
.lede { color: var(--muted); margin: 0.5rem 0 1.5rem; }
.flash { border: 1px solid var(--border); background: var(--card); border-radius: 10px; padding: 0.75rem 1rem; margin-bottom: 1rem; }
.flash.ok { border-color: var(--ok); }
.flash.error { border-color: var(--danger); }
.need { background: var(--highlight); border-radius: 10px; padding: 0.75rem 1rem; margin-bottom: 1rem; }
ul.cards { list-style: none; margin: 0; padding: 0; display: grid; gap: 0.75rem; }
.card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 1rem 1.25rem;
  display: grid; grid-template-columns: 1fr auto; gap: 0.25rem 1rem; align-items: center; }
.card.needed { border-color: var(--warn); box-shadow: 0 0 0 1px var(--warn); }
.card h2 { font-size: 1rem; margin: 0; display: flex; gap: 0.5rem; align-items: center; flex-wrap: wrap; }
.card p { margin: 0; color: var(--muted); font-size: 0.875rem; grid-column: 1; }
.status { font-size: 0.75rem; font-weight: 600; border-radius: 999px; padding: 0.1rem 0.55rem; background: var(--chip); }
.status.connected { color: var(--ok); }
.status.needs-reconnect { color: var(--warn); }
.status.not-connected, .status.blocked { color: var(--muted); }
.actions { grid-column: 2; grid-row: 1 / span 3; display: flex; gap: 0.5rem; }
form { margin: 0; }
button { font: inherit; font-size: 0.875rem; border-radius: 8px; padding: 0.45rem 0.9rem; cursor: pointer;
  border: 1px solid var(--border); background: transparent; color: var(--text); }
button.primary { background: var(--accent); border-color: var(--accent); color: var(--accent-text); font-weight: 600; }
button.link { border: none; padding: 0; color: var(--muted); text-decoration: underline; }
button:disabled { opacity: 0.5; cursor: not-allowed; }
.note { font-size: 0.8rem; color: var(--muted); }
.note a { color: inherit; }
footer { margin-top: 2rem; font-size: 0.8rem; color: var(--muted); }
@media (max-width: 34rem) {
  .card { grid-template-columns: 1fr; }
  .actions { grid-column: 1; grid-row: auto; margin-top: 0.5rem; }
}`

func pageShell(title, body string) string {
	return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>` + EscapeHTML(title) + `</title>
<style>` + pageStyle + `</style>
</head>
<body>
<main>
` + body + `
</main>
</body>
</html>`
}

// ConnectionRow is one provider and its status.
type ConnectionRow struct {
	Provider ConnectionProvider // ID, Label, Description, RevokeURL are read
	Status   ConnectionStatus
}

// Flash is a one-line outcome banner; Kind is "ok" or "error".
type Flash struct {
	Kind, Message string
}

// PageModel is what RenderConnectionsPage draws.
type PageModel struct {
	Email string
	Rows  []ConnectionRow
	// Needed are the providers a chat turn is waiting on, highlighted at the
	// top.
	Needed []string
	Flash  *Flash
	// CSRF is the opaque per-session token every form posts back, checked
	// against the session.
	CSRF string
}

var statusText = map[ConnectionState]string{
	StateConnected:      "Connected",
	StateNeedsReconnect: "Needs reconnecting",
	StateNotConnected:   "Not connected",
	StateBlocked:        "Not available yet",
}

func renderRow(row ConnectionRow, needed bool, m PageModel) string {
	p, s := row.Provider, row.Status
	id := EscapeHTML(p.ID)
	// `need` rides along so the page still highlights what chat is waiting on
	// when the provider sends the user back.
	csrfField := `<input type="hidden" name="csrf" value="` + EscapeHTML(m.CSRF) + `">`
	if len(m.Needed) > 0 {
		csrfField += `<input type="hidden" name="need" value="` + EscapeHTML(strings.Join(m.Needed, ",")) + `">`
	}
	account := ""
	if s.Account != "" {
		account = ` as <strong>` + EscapeHTML(s.Account) + `</strong>`
	}

	var actions string
	switch s.State {
	case StateConnected:
		actions = `<form method="post" action="/connections/` + id + `/connect">` + csrfField + `<button type="submit">Reconnect</button></form>
<form method="post" action="/connections/` + id + `/disconnect">` + csrfField + `<button type="submit">Disconnect</button></form>`
	case StateBlocked:
		actions = `<button type="button" disabled>Connect</button>`
	default:
		label := "Connect"
		if s.State == StateNeedsReconnect {
			label = "Reconnect"
		}
		actions = `<form method="post" action="/connections/` + id + `/connect">` + csrfField + `<button class="primary" type="submit">` + label + `</button></form>`
		if s.State == StateNeedsReconnect {
			actions += `<form method="post" action="/connections/` + id + `/disconnect">` + csrfField + `<button type="submit">Remove</button></form>`
		}
	}

	detail := ""
	switch {
	case s.State == StateBlocked && s.Detail != "":
		detail = `<p>` + EscapeHTML(s.Detail) + `</p>`
	case s.State == StateConnected && p.RevokeURL != "":
		detail = `<p class="note">Disconnect removes our copy. To revoke access completely, also remove it in your <a href="` + EscapeHTML(p.RevokeURL) + `" target="_blank" rel="noopener noreferrer">` + EscapeHTML(p.Label) + ` settings</a>.</p>`
	}

	cls := "card"
	if needed {
		cls += " needed"
	}
	shown := ""
	if s.State == StateConnected {
		shown = account
	}
	return `<li class="` + cls + `" id="` + id + `">
<h2>` + EscapeHTML(p.Label) + ` <span class="status ` + string(s.State) + `">` + statusText[s.State] + shown + `</span></h2>
<p>` + EscapeHTML(p.Description) + `</p>
` + detail + `
<div class="actions">` + actions + `</div>
</li>`
}

// RenderConnectionsPage draws the signed-in page.
func RenderConnectionsPage(m PageModel) string {
	neededSet := map[string]bool{}
	for _, id := range m.Needed {
		neededSet[id] = true
	}
	var outstanding []string
	for _, r := range m.Rows {
		if neededSet[r.Provider.ID] && r.Status.State != StateConnected {
			outstanding = append(outstanding, EscapeHTML(r.Provider.Label))
		}
	}
	flash := ""
	if m.Flash != nil {
		flash = `<div class="flash ` + m.Flash.Kind + `" role="status">` + EscapeHTML(m.Flash.Message) + `</div>`
	}
	need := ""
	switch {
	case len(outstanding) > 0:
		need = `<div class="need">Your chat is waiting on <strong>` + strings.Join(outstanding, "</strong> and <strong>") + `</strong>. Connect below, then go back to your chat.</div>`
	case len(m.Needed) > 0:
		need = `<div class="flash ok">Everything your chat needed is connected. You can go back to it now.</div>`
	}
	rows := `<p>No services are set up for linking on this deployment.</p>`
	if len(m.Rows) > 0 {
		parts := make([]string, len(m.Rows))
		for i, r := range m.Rows {
			parts[i] = renderRow(r, neededSet[r.Provider.ID], m)
		}
		rows = `<ul class="cards">` + strings.Join(parts, "\n") + `</ul>`
	}

	return pageShell("Connections", `<header>
<h1>Connections</h1>
<div class="who"><span>`+EscapeHTML(m.Email)+`</span>
<form method="post" action="/connections/logout"><input type="hidden" name="csrf" value="`+EscapeHTML(m.CSRF)+`"><button class="link" type="submit">Sign out</button></form></div>
</header>
<p class="lede">Accounts your agents can use on your behalf. Each one acts only as you, with your own access.</p>
`+flash+`
`+need+`
`+rows+`
<footer>Agents will still ask for a connection in chat if they need one you haven't set up here.</footer>`)
}

// PageAction is a message page's optional link.
type PageAction struct {
	Href, Label string
}

// RenderMessagePage is a standalone message page, for outcomes with no
// session to show the list under.
func RenderMessagePage(title, message string, action *PageAction) string {
	link := ""
	if action != nil {
		link = `<p><a href="` + EscapeHTML(action.Href) + `">` + EscapeHTML(action.Label) + `</a></p>`
	}
	return pageShell(title, `<h1>`+EscapeHTML(title)+`</h1>
<p class="lede">`+EscapeHTML(message)+`</p>
`+link)
}
