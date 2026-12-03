package extract

import (
	"regexp"
	"strings"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// StorageToMarkdown converts Confluence storage format (XHTML) to Markdown,
// with a real parser.
//
// The TypeScript broker once did this with hand-rolled regexes, deliberately,
// to avoid "taking a parser dependency into a security-sensitive service".
// That reasoning was wrong, and it is worth saying why rather than quietly
// reversing it.
//
// It weighed supply-chain risk and ignored parser-correctness risk, which is
// the one that actually applies to untrusted input from every client wiki we
// index. In a memory-safe runtime a parser bug is not a read of adjacent
// memory; it is WRONG OUTPUT — silently corrupt or missing content in a corpus
// an agent will answer from. The hand-rolled version had already produced that
// failure twice: it embedded `#E3FCEF`, a macro's background colour, as though
// a client had written it, and an early revision dropped `ac:layout-cell`,
// which contains the page body, and would have emptied every page using a
// layout. Stripping `<[^>]+>` also mishandles any attribute containing `>`,
// and the entity pass decoded four entities, so `&mdash;` and every numeric
// entity reached the index as literal text.
//
// golang.org/x/net/html is a WHATWG HTML5 parser (the TypeScript broker used
// parse5, another one, so the tree is the same): it decodes entities, recovers
// from unclosed tags and keeps `ac:`/`ri:` elements as ordinary named nodes.
// It cannot fail on malformed input, which is the point: storage format is
// XHTML by convention, not by guarantee, and an XML parser would throw.
func StorageToMarkdown(storage string) string {
	context := &html.Node{Type: html.ElementNode, Data: "body", DataAtom: atom.Body}
	nodes, err := html.ParseFragment(strings.NewReader(storage), context)
	if err != nil {
		// Only an I/O error from the reader, which a strings.Reader never
		// returns.
		return ""
	}
	var b strings.Builder
	for _, n := range nodes {
		renderNode(&b, n)
	}
	text := b.String()
	// Storage format is indented XML, so structural whitespace survives as
	// runs of spaces. Harmless to read, but it is embedded and counts against
	// the chunk budget.
	text = spacesTabs.ReplaceAllString(text, " ")
	text = spaceAroundLF.ReplaceAllString(text, "\n")
	text = blankLines.ReplaceAllString(text, "\n\n")
	return strings.TrimSpace(text)
}

var (
	spacesTabs = regexp.MustCompile(`[ \t]+`)
	headingTag = regexp.MustCompile(`^h([1-6])$`)
)

// dropSubtree holds elements whose CONTENT is machine configuration rather
// than writing.
//
// Dropped whole, content included: once the markup is gone there is no way to
// tell `#E3FCEF` from a legitimate mention of a colour. Every one of these is
// properly closed in storage format, so removing the subtree removes exactly
// itself.
var dropSubtree = map[string]bool{
	// Macro configuration: colours, ids, widths, sort orders.
	"ac:parameter": true,
	// Task bookkeeping. The task BODY is writing and survives; its id and
	// status would otherwise land as a stray "11" and "incomplete"
	// mid-sentence.
	"ac:task-id":     true,
	"ac:task-status": true,
	// Editor prompts from the template, never authored.
	"ac:placeholder": true,
	// ADF macro configuration.
	"ac:adf-attribute": true,
	"ac:adf-parameter": true,
	"style":            true,
	"script":           true,
}

// isUnwrapped reports elements that are removed but whose CHILDREN are kept.
//
// `ri:` elements — attachment filenames, space and user keys — are written
// self-closing (`<ri:attachment ri:filename="x.pdf"/>`), and HTML5 does not
// allow unknown elements to self-close. So the parser treats everything that
// FOLLOWS one as its content, and dropping the subtree would take the rest of
// the page with it. Unwrapping removes the reference and keeps the document.
//
// `ac:layout-section` and `ac:layout-cell` are deliberately absent from both
// lists: they look structural and contain the page body.
func isUnwrapped(tag string) bool { return strings.HasPrefix(tag, "ri:") }

func renderChildren(b *strings.Builder, n *html.Node) {
	for c := n.FirstChild; c != nil; c = c.NextSibling {
		renderNode(b, c)
	}
}

func renderNode(b *strings.Builder, n *html.Node) {
	switch n.Type {
	case html.TextNode:
		b.WriteString(n.Data)
		return
	case html.CommentNode:
		// Comments carry no prose, and their content is frequently old markup.
		return
	case html.ElementNode:
	default:
		renderChildren(b, n)
		return
	}

	tag := n.Data
	if dropSubtree[tag] {
		return
	}
	if isUnwrapped(tag) {
		renderChildren(b, n)
		return
	}
	if m := headingTag.FindStringSubmatch(tag); m != nil {
		b.WriteString("\n" + strings.Repeat("#", int(m[1][0]-'0')) + " " + inline(n) + "\n")
		return
	}
	switch tag {
	case "li":
		b.WriteString("- " + inline(n) + "\n")
	case "p":
		renderChildren(b, n)
		b.WriteString("\n\n")
	case "br":
		b.WriteString("\n")
	default:
		renderChildren(b, n)
	}
}

// inline renders a heading or list item on ONE line, however it was marked
// up inside.
func inline(n *html.Node) string {
	var b strings.Builder
	renderChildren(&b, n)
	return strings.Join(strings.Fields(b.String()), " ")
}
