package slack

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// jsSpace is JavaScript's \s, which Slack text is matched against in the
// TypeScript driver: ASCII whitespace plus the Unicode space separators and
// U+FEFF. Go's \s is ASCII-only.
const jsSpace = `\t\n\v\f\r\p{Z}\x{FEFF}`

var (
	jsSpaces = regexp.MustCompile(`[` + jsSpace + `]+`)

	// stripOperators' pattern: Slack's search modifiers, case-insensitive.
	operators = regexp.MustCompile(`(?i)\b(in|from|with|during|before|after|on):[^` + jsSpace + `]*`)

	labelledLink   = regexp.MustCompile(`<(https?://[^|>]+)\|([^>]*)>`)
	bareLink       = regexp.MustCompile(`<(https?://[^|>]+)>`)
	mailto         = regexp.MustCompile(`<mailto:([^|>]+)(?:\|[^>]*)?>`)
	namedMention   = regexp.MustCompile(`<@([UW][A-Z0-9]+)\|([^>]+)>`)
	bareMention    = regexp.MustCompile(`<@([UW][A-Z0-9]+)>`)
	namedChannel   = regexp.MustCompile(`<#(C[A-Z0-9]+)\|([^>]+)>`)
	bareChannel    = regexp.MustCompile(`<#(C[A-Z0-9]+)>`)
	subteam        = regexp.MustCompile(`<!subteam\^[A-Z0-9]+(?:\|([^>]+))?>`)
	special        = regexp.MustCompile(`<!([a-z]+)(?:\|[^>]*)?>`)
	letterOrNumber = regexp.MustCompile(`[\p{L}\p{N}]`)
)

// jsTrim trims what JavaScript's String.prototype.trim trims.
func jsTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool {
		return r == '\uFEFF' || r == '\v' || (unicode.IsSpace(r) && r != '\u0085')
	})
}

// replaceSubmatch is ReplaceAllStringFunc with the submatches ("" for a group
// that did not participate).
func replaceSubmatch(re *regexp.Regexp, s string, fn func(groups []string) string) string {
	var b strings.Builder
	last := 0
	for _, loc := range re.FindAllStringSubmatchIndex(s, -1) {
		b.WriteString(s[last:loc[0]])
		groups := make([]string, len(loc)/2)
		for i := range groups {
			if loc[2*i] >= 0 {
				groups[i] = s[loc[2*i]:loc[2*i+1]]
			}
		}
		b.WriteString(fn(groups))
		last = loc[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

// renderText turns Slack's mrkdwn into text worth embedding.
//
// Found by running against a real channel: a message linking a pull request
// arrived as `<https://github.com/org/repo/pull/259|PR>` and went into the
// vector as written. The URL dominates the embedding and the word a human
// would search for is buried inside the markup.
//
// ORDER MATTERS. Slack escapes `&`, `<` and `>` in whatever a person typed,
// but the angle brackets around its OWN entities are literal. So entities are
// parsed first and the escapes undone afterwards — do it the other way and a
// message quoting "a <b|c> d" becomes an entity we then mangle.
func renderText(text string, names map[string]string) string {
	// <url|label> — keep both: the label is what a person searches for, the
	// URL is evidence a model may want to cite.
	text = replaceSubmatch(labelledLink, text, func(g []string) string {
		if jsTrim(g[2]) != "" {
			return "[" + g[2] + "](" + g[1] + ")"
		}
		return g[1]
	})
	text = bareLink.ReplaceAllString(text, "${1}")
	text = mailto.ReplaceAllString(text, "${1}")
	text = namedMention.ReplaceAllString(text, "@${2}")
	text = replaceSubmatch(bareMention, text, func(g []string) string {
		if name, ok := names[g[1]]; ok {
			return "@" + name
		}
		return "@" + g[1]
	})
	text = namedChannel.ReplaceAllString(text, "#${2}")
	text = bareChannel.ReplaceAllString(text, "#${1}")
	text = replaceSubmatch(subteam, text, func(g []string) string {
		if g[1] != "" {
			return g[1]
		}
		return "@team"
	})
	text = special.ReplaceAllString(text, "@${1}")
	// Only now the escapes, and only the three Slack actually applies.
	text = strings.ReplaceAll(text, "&lt;", "<")
	text = strings.ReplaceAll(text, "&gt;", ">")
	text = strings.ReplaceAll(text, "&amp;", "&")
	return jsTrim(text)
}

// titleOf is a message as a title: its first line with words in it, names
// resolved and emoji shortcodes dropped.
//
// A title becomes the text of a citation link, and Slack sends emoji as
// shortcodes — so a workflow post opening with 🧵 was cited as a link reading
// ":thread: for Evening Updates". Bodies keep their shortcodes.
func titleOf(text string, names map[string]string) string {
	for _, line := range strings.Split(renderText(text, names), "\n") {
		title := jsTrim(jsSpaces.ReplaceAllString(stripEmoji(line), " "))
		if letterOrNumber.MatchString(title) {
			return jsTrim(truncateRunes(title, 120))
		}
	}
	return ""
}

// stripEmoji removes Slack emoji shortcodes, skin tones included
// (`:wave::skin-tone-2:`).
//
// A shortcode must contain a letter, so a clock time like `12:00:11`
// survives; thumbs up and down (`:+1:`, `:-1:`) are the common ones without,
// and are named. Scanned by hand rather than by regexp because the rule needs
// a lookahead RE2 lacks, and a non-matching candidate must not consume its
// closing colon (`12:00:wave:` loses `:wave:`).
func stripEmoji(text string) string {
	var b strings.Builder
	i := 0
	for i < len(text) {
		if text[i] == ':' {
			if end := shortcodeEnd(text, i); end > 0 {
				i = end
				continue
			}
		}
		b.WriteByte(text[i])
		i++
	}
	return b.String()
}

// shortcodeEnd is the index just past a shortcode starting at text[start]
// (a ':'), or 0 for none.
func shortcodeEnd(text string, start int) int {
	rest := text[start+1:]
	if len(rest) >= 3 && (rest[0] == '+' || rest[0] == '-') && rest[1] == '1' && rest[2] == ':' {
		return start + 4
	}
	run, letter := 0, false
	for run < len(rest) && isShortcodeByte(rest[run]) {
		if rest[run] >= 'a' && rest[run] <= 'z' {
			letter = true
		}
		run++
	}
	if run > 0 && letter && run < len(rest) && rest[run] == ':' {
		return start + 1 + run + 1
	}
	return 0
}

func isShortcodeByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '+' || c == '\'' || c == '-'
}

// stripOperators is the caller's words with Slack's search modifiers removed.
//
// Slack has no quoting to escape into — the query is a term language, not a
// structured one — so a caller's own `in:` would widen the search past this
// channel, and their own `from:`/`after:` would quietly override ours.
func stripOperators(words string) string {
	return jsTrim(operators.ReplaceAllString(words, " "))
}

// previousDay is the day before a YYYY-MM-DD date (already validated by
// driver.ResolveQuery). Slack's `after:` excludes the day it names, so "on or
// after D" is `after:<D-1>`.
func previousDay(date string) string {
	day, err := time.Parse("2006-01-02", date)
	if err != nil {
		return date
	}
	return day.AddDate(0, 0, -1).Format("2006-01-02")
}

// tsToISO is a Slack ts (`<seconds>.<micros>`) as ISO 8601, at millisecond
// precision (truncated, as a JavaScript Date holds it); "" when it is not a
// timestamp.
func tsToISO(ts string) string {
	trimmed := jsTrim(ts)
	seconds := 0.0
	if trimmed != "" {
		var err error
		if seconds, err = strconv.ParseFloat(trimmed, 64); err != nil {
			return ""
		}
	}
	millis := math.Trunc(seconds * 1000)
	// Years 0..9999 only: past that an ISO timestamp needs an expanded year,
	// and no message was posted then.
	if math.IsNaN(millis) || millis < -62167219200000 || millis > 253402300799999 {
		return ""
	}
	return time.UnixMilli(int64(millis)).UTC().Format("2006-01-02T15:04:05.000Z")
}

func truncateRunes(s string, n int) string {
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}
	return s
}

// proseSubtypes are the subtypes that ARE content: a bot posting a deploy
// summary or an alert is often exactly what somebody later searches for.
var proseSubtypes = map[string]bool{"bot_message": true, "thread_broadcast": true}

// isProse reports whether a message is something a person wrote, rather than
// something Slack emitted about the channel.
//
// Joins, leaves, topic and purpose changes, pins and channel renames all
// arrive as ordinary messages carrying a `subtype`. A plain human message has
// no subtype at all, which makes the test a presence check rather than a
// denylist — a denylist would silently start indexing whatever subtype Slack
// adds next.
func isProse(m message) bool {
	if m.Subtype != nil && !proseSubtypes[*m.Subtype] {
		return false
	}
	// A message with no text is a file share or an attachment-only post; there
	// is nothing to embed, and an empty chunk is worse than no chunk.
	return jsTrim(m.Text) != ""
}

// renderMessage is one message as Markdown; an unresolved id falls back to the
// raw id, which is ugly but never wrong.
func renderMessage(m message, names map[string]string) string {
	author := "unknown"
	if m.User != "" {
		author = "@" + m.User
		if name, ok := names[m.User]; ok {
			author = "@" + name
		}
	}
	return jsTrim("**" + author + "**: " + renderText(m.Text, names))
}

// renderThread is a thread as Markdown, one message per paragraph.
func renderThread(messages []message, names map[string]string) string {
	parts := make([]string, len(messages))
	for i, m := range messages {
		parts[i] = renderMessage(m, names)
	}
	return strings.Join(parts, "\n\n")
}

// referencedUserIDs is every user id a rendered thread would otherwise
// expose: authors and mentions.
func referencedUserIDs(messages []message) []string {
	var ids []string
	for _, m := range messages {
		if m.User != "" {
			ids = append(ids, m.User)
		}
	}
	return append(ids, mentionedUserIDs(texts(messages))...)
}

// mentionedUserIDs is every id MENTIONED in the texts — what a title or
// excerpt would expose. Bare `<@U123>` only; `<@U123|name>` carries its name.
func mentionedUserIDs(texts []string) []string {
	var ids []string
	for _, text := range texts {
		for _, m := range bareMention.FindAllStringSubmatch(text, -1) {
			ids = append(ids, m[1])
		}
	}
	return ids
}

func texts(messages []message) []string {
	out := make([]string, len(messages))
	for i, m := range messages {
		out[i] = m.Text
	}
	return out
}
