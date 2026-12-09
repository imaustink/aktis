// Package extract turns the bytes a provider hands the broker into indexable
// text: PDF (poppler's pdftotext), Office Open XML (.docx / .xlsx / .xlsm,
// archive/zip + encoding/xml) and Confluence storage format (XHTML, via the
// WHATWG parser in golang.org/x/net/html).
//
// The rule every extractor here follows: on untrusted input from client
// systems, a battle-tested parser beats one we wrote. In a memory-safe
// runtime a parser bug is wrong output, not a read of adjacent memory — and
// wrong output in a corpus is content an agent will answer from. What is left
// is resource exhaustion, which each extractor bounds (input size, archive
// expansion, subprocess time and output).
//
// # Extraction versions
//
// Every extractor has a version constant below. A driver sets
// driver.Document.Extraction to the constant of the extractor that produced
// the document's Markdown (empty when the source's text was used verbatim),
// and the broker returns it on the fetch response as `extraction`.
//
// BUMP a constant whenever a change to that extractor (or to the poppler
// version the image ships, for PDFVersion) would turn the same source bytes
// into different text. A consumer that sees a resource's extraction change
// while its provider version did not knows the indexed text is stale and can
// re-index it; that is the hook automatic re-indexing is built on.
package extract

import (
	"bytes"
	"unicode/utf8"
)

const (
	// PDFVersion: text from poppler's pdftotext (-enc UTF-8), whitespace
	// normalized by NormalizeText. Replaced unpdf/pdf.js in the TypeScript
	// broker; the text differs, which is the one-time reindex this marks.
	PDFVersion = "pdftotext/1"
	// DOCXVersion: paragraph text of word/document.xml.
	DOCXVersion = "ooxml-docx/1"
	// XLSXVersion: tab-separated cell text of every worksheet (.xlsx and .xlsm).
	XLSXVersion = "ooxml-xlsx/1"
	// StorageVersion: Confluence storage format (XHTML) rendered to Markdown.
	StorageVersion = "confluence-storage/1"
	// HTMLVersion: an HTML document (an email with no text/plain part)
	// rendered to Markdown by the same parser as StorageVersion.
	HTMLVersion = "html/1"
)

// IsPDF sniffs the "%PDF" magic. Reported MIME types are frequently wrong
// (JazzHR's in particular), so a driver sniffs before trusting them.
func IsPDF(b []byte) bool { return bytes.HasPrefix(b, []byte("%PDF")) }

// IsZip sniffs the ZIP magic "PK" (a .docx/.xlsx is a ZIP archive).
func IsZip(b []byte) bool { return len(b) >= 2 && b[0] == 'P' && b[1] == 'K' }

// LooksLikeText reports whether b decodes as mostly-printable UTF-8 — a file
// saved as plain text under a wrong or empty MIME type. Binary (NUL bytes,
// many invalid sequences or control characters) fails, keeping it out of the
// index.
func LooksLikeText(b []byte) bool {
	if len(b) == 0 || bytes.IndexByte(b, 0) >= 0 {
		return false
	}
	total, suspicious := 0, 0
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		b = b[size:]
		total++
		if r == utf8.RuneError || r < 0x09 || (r > 0x0d && r < 0x20) {
			suspicious++
		}
	}
	return float64(suspicious)/float64(total) < 0.1
}
