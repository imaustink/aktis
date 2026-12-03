package extract

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// archive builds an in-memory OOXML archive from {path: xml}, the way a real
// .docx/.xlsx is.
func archive(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range files {
		w, err := zw.Create(name)
		require.NoError(t, err)
		_, err = w.Write([]byte(body))
		require.NoError(t, err)
	}
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func TestDOCXText(t *testing.T) {
	t.Run("pulls paragraph text, joining runs and breaking on w:p / w:tab / w:br", func(t *testing.T) {
		docx := archive(t, map[string]string{
			"word/document.xml": `<?xml version="1.0"?>
        <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
          <w:body>
            <w:p><w:r><w:t>Hello</w:t></w:r><w:r><w:t xml:space="preserve"> world</w:t></w:r></w:p>
            <w:p><w:r><w:t>Col A</w:t></w:r><w:r><w:tab/></w:r><w:r><w:t>Col B</w:t></w:r></w:p>
            <w:p><w:r><w:t>Line one</w:t><w:br/><w:t>line two</w:t></w:r></w:p>
          </w:body>
        </w:document>`,
		})
		text, err := DOCXText(docx)
		require.NoError(t, err)
		assert.Equal(t, "Hello world\nCol A\tCol B\nLine one\nline two", text)
	})

	t.Run("returns empty when there is no document part", func(t *testing.T) {
		text, err := DOCXText(archive(t, map[string]string{"word/styles.xml": "<x/>"}))
		require.NoError(t, err)
		assert.Equal(t, "", text)
	})

	t.Run("skips tab-stop definitions and deleted text", func(t *testing.T) {
		docx := archive(t, map[string]string{
			"word/document.xml": `<w:document xmlns:w="urn:w"><w:body>
				<w:p><w:pPr><w:tabs><w:tab w:val="left" w:pos="720"/></w:tabs></w:pPr><w:r><w:t>Kept</w:t></w:r><w:del><w:r><w:delText>gone</w:delText></w:r></w:del></w:p>
			</w:body></w:document>`,
		})
		text, err := DOCXText(docx)
		require.NoError(t, err)
		assert.Equal(t, "Kept", text)
	})

	t.Run("decodes entities and collapses runs of blank paragraphs", func(t *testing.T) {
		docx := archive(t, map[string]string{
			"word/document.xml": `<w:document xmlns:w="urn:w"><w:body><w:p><w:r><w:t>A &amp; B</w:t></w:r></w:p><w:p/><w:p/><w:p/><w:p><w:r><w:t>C</w:t></w:r></w:p></w:body></w:document>`,
		})
		text, err := DOCXText(docx)
		require.NoError(t, err)
		assert.Equal(t, "A & B\n\nC", text)
	})

	t.Run("refuses bytes that are not an archive", func(t *testing.T) {
		_, err := DOCXText([]byte("not a zip"))
		assert.ErrorIs(t, err, ErrNotOOXML)
	})
}

func TestXLSXText(t *testing.T) {
	t.Run("resolves shared strings, inline strings and numbers into tab-separated rows", func(t *testing.T) {
		xlsx := archive(t, map[string]string{
			"xl/sharedStrings.xml": `<sst xmlns="urn:x"><si><t>Alpha</t></si><si><t>Beta</t></si></sst>`,
			"xl/worksheets/sheet1.xml": `<worksheet xmlns="urn:x"><sheetData>
        <row><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c></row>
        <row><c r="A2"><v>42</v></c><c r="B2" t="inlineStr"><is><t>Inline</t></is></c></row>
      </sheetData></worksheet>`,
		})
		text, err := XLSXText(xlsx)
		require.NoError(t, err)
		assert.Equal(t, "Alpha\tBeta\n42\tInline", text)
	})

	t.Run("concatenates multiple sheets and skips empty rows", func(t *testing.T) {
		xlsx := archive(t, map[string]string{
			"xl/sharedStrings.xml":     `<sst xmlns="urn:x"><si><t>One</t></si></sst>`,
			"xl/worksheets/sheet1.xml": `<worksheet xmlns="urn:x"><sheetData><row><c r="A1" t="s"><v>0</v></c></row><row/></sheetData></worksheet>`,
			"xl/worksheets/sheet2.xml": `<worksheet xmlns="urn:x"><sheetData><row><c r="A1"><v>99</v></c></row></sheetData></worksheet>`,
		})
		text, err := XLSXText(xlsx)
		require.NoError(t, err)
		assert.Equal(t, "One\n\n99", text)
	})

	t.Run("orders sheets numerically", func(t *testing.T) {
		files := map[string]string{}
		for _, n := range []int{1, 2, 10} {
			files[fmt.Sprintf("xl/worksheets/sheet%d.xml", n)] = fmt.Sprintf(`<worksheet><sheetData><row><c><v>%d</v></c></row></sheetData></worksheet>`, n)
		}
		text, err := XLSXText(archive(t, files))
		require.NoError(t, err)
		assert.Equal(t, "1\n\n2\n\n10", text)
	})

	t.Run("keeps rich-text runs and drops phonetic hints", func(t *testing.T) {
		xlsx := archive(t, map[string]string{
			"xl/sharedStrings.xml":     `<sst><si><r><t>Rich</t></r><r><t xml:space="preserve"> text</t></r><rPh><t>ignored</t></rPh></si></sst>`,
			"xl/worksheets/sheet1.xml": `<worksheet><sheetData><row><c t="s"><v>0</v></c><c t="s"><v>7</v></c></row></sheetData></worksheet>`,
		})
		text, err := XLSXText(xlsx)
		require.NoError(t, err)
		assert.Equal(t, "Rich text", text)
	})

	t.Run("returns empty when there are no worksheets", func(t *testing.T) {
		text, err := XLSXText(archive(t, map[string]string{"xl/sharedStrings.xml": "<sst/>"}))
		require.NoError(t, err)
		assert.Equal(t, "", text)
	})
}

func TestStorageToMarkdown(t *testing.T) {
	t.Run("keeps enough structure for chunking to cut on", func(t *testing.T) {
		md := StorageToMarkdown("<h2>Auth</h2><p>We use OIDC.</p><ul><li>Pocket ID</li><li>Google</li></ul>")
		assert.Contains(t, md, "## Auth")
		assert.Contains(t, md, "We use OIDC.")
		assert.Contains(t, md, "- Pocket ID")
	})

	t.Run("decodes entities and drops residual markup", func(t *testing.T) {
		assert.Equal(t, "a & b <c>", StorageToMarkdown("<p>a &amp; b &lt;c&gt;</p>"))
	})

	t.Run("drops macro parameters, which are configuration rather than writing", func(t *testing.T) {
		// Found by running the converter against a real page: a panel macro put
		// its background colour at the top of the extracted text, where it was
		// embedded as though the client had written it.
		md := StorageToMarkdown(`<ac:structured-macro ac:name="panel">` +
			`<ac:parameter ac:name="bgColor">#E3FCEF</ac:parameter>` +
			"<ac:rich-text-body><h2>Welcome</h2><p>Real content.</p></ac:rich-text-body>" +
			"</ac:structured-macro>")
		assert.NotContains(t, md, "#E3FCEF")
		assert.Contains(t, md, "## Welcome")
		assert.Contains(t, md, "Real content.")
	})

	t.Run("KEEPS the content of layout cells, which hold the page body", func(t *testing.T) {
		md := StorageToMarkdown(`<ac:layout><ac:layout-section ac:type="two_equal"><ac:layout-cell>` +
			"<p>Left column text.</p></ac:layout-cell><ac:layout-cell>" +
			"<p>Right column text.</p></ac:layout-cell></ac:layout-section></ac:layout>")
		assert.Contains(t, md, "Left column text.")
		assert.Contains(t, md, "Right column text.")
	})

	t.Run("drops resource references, which are filenames and keys", func(t *testing.T) {
		md := StorageToMarkdown(`<p>See <ac:image><ri:attachment ri:filename="diagram-v3-FINAL.png" /></ac:image> here.</p>`)
		assert.NotContains(t, md, "diagram-v3-FINAL.png")
		assert.Contains(t, md, "See")
	})

	t.Run("collapses the indentation storage format carries", func(t *testing.T) {
		assert.Equal(t, "Indented sentence.", StorageToMarkdown("<p>\n        Indented sentence.\n      </p>"))
	})

	t.Run("leaves a genuine mention of a colour alone", func(t *testing.T) {
		assert.Equal(t, "Use #E3FCEF for the banner.", StorageToMarkdown("<p>Use #E3FCEF for the banner.</p>"))
	})

	t.Run("keeps the task text but not its id and status", func(t *testing.T) {
		md := StorageToMarkdown("<ac:task-list><ac:task><ac:task-id>11</ac:task-id>" +
			"<ac:task-status>incomplete</ac:task-status>" +
			"<ac:task-body>Click the edit icon</ac:task-body></ac:task></ac:task-list>")
		assert.Contains(t, md, "Click the edit icon")
		assert.NotContains(t, md, "incomplete")
		assert.NotContains(t, md, "11")
	})

	t.Run("drops editor placeholder prompts, which nobody authored", func(t *testing.T) {
		assert.Equal(t, "Actual note.", StorageToMarkdown("<p><ac:placeholder>Type your notes here</ac:placeholder>Actual note.</p>"))
	})

	// What the hand-rolled converter got wrong: every one of these is a case
	// regexes handled incorrectly on input we do not control.
	t.Run("keeps text after an attribute containing a > character", func(t *testing.T) {
		md := StorageToMarkdown(`<p title="a > b">Deploy the gateway</p>`)
		assert.Equal(t, "Deploy the gateway", md)
	})

	t.Run("decodes entities beyond the four the old pass knew", func(t *testing.T) {
		md := StorageToMarkdown("<p>Bitovi&mdash;GLOBEX&rsquo;s partner&#8212;since 2024</p>")
		assert.Equal(t, "Bitovi—GLOBEX’s partner—since 2024", md)
	})

	t.Run("does not let a comment's contents reach the corpus", func(t *testing.T) {
		assert.Equal(t, "Current", StorageToMarkdown("<!-- <p>superseded draft</p> --><p>Current</p>"))
	})

	t.Run("recovers from unclosed tags rather than swallowing the rest", func(t *testing.T) {
		assert.Equal(t, "First\n\nSecond", StorageToMarkdown("<p>First<p>Second"))
	})

	t.Run("keeps the page body that FOLLOWS a self-closing ri: reference", func(t *testing.T) {
		// HTML5 does not allow unknown elements to self-close, so a parser
		// treats everything after `<ri:attachment/>` as its CONTENT. Dropping
		// the subtree would take the rest of the page with it.
		md := StorageToMarkdown(`<ri:attachment ri:filename="plan.pdf"/><p>The plan is to ship on Friday</p>`)
		assert.Contains(t, md, "The plan is to ship on Friday")
		assert.NotContains(t, md, "plan.pdf")
	})

	t.Run("still drops macro configuration, which is a properly closed element", func(t *testing.T) {
		assert.Equal(t, "Body", StorageToMarkdown(`<ac:parameter ac:name="bg">#E3FCEF</ac:parameter><p>Body</p>`))
	})

	t.Run("keeps a heading on one line however it is marked up inside", func(t *testing.T) {
		assert.Contains(t, StorageToMarkdown("<h2>Deploy\n   <strong>runbook</strong></h2>"), "## Deploy runbook")
	})

	t.Run("survives markup that is not well-formed XML at all", func(t *testing.T) {
		assert.NotPanics(t, func() { StorageToMarkdown("<p>Unclosed <b>bold <i>both</p></div>") })
	})
}

func TestNormalizeText(t *testing.T) {
	in := "Title  line \r\n\tindented\fPage two\n\n\n\nafter\x00gap \xff"
	assert.Equal(t, "Title line\nindented\n\nPage two\n\naftergap", NormalizeText(in))
}

func TestSniffing(t *testing.T) {
	assert.True(t, IsPDF([]byte("%PDF-1.4")))
	assert.False(t, IsPDF([]byte("PK")))
	assert.True(t, IsZip([]byte("PK\x03\x04")))
	assert.True(t, LooksLikeText([]byte("Jane Doe\nSenior engineer\n")))
	assert.False(t, LooksLikeText([]byte{0x00, 0x01, 0x02}))
	assert.False(t, LooksLikeText([]byte("\x01\x02\x03\x04\x05ok")))
	assert.False(t, LooksLikeText(nil))
}

// fakePdftotext writes a shell script standing in for pdftotext, so the
// subprocess plumbing is tested without poppler installed.
func fakePdftotext(t *testing.T, script string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell script stand-in")
	}
	path := filepath.Join(t.TempDir(), "pdftotext")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"+script), 0o755))
	return path
}

func TestPdftotextPlumbing(t *testing.T) {
	ctx := context.Background()

	t.Run("runs the binary on a temp file, without a shell, and normalizes its output", func(t *testing.T) {
		dir := t.TempDir()
		// Echo the arguments back: -q -enc UTF-8 <file> -
		bin := fakePdftotext(t, `[ "$1 $2 $3 $5" = "-q -enc UTF-8 -" ] || { echo "bad args: $*" >&2; exit 9; }
head -c 4 "$4"; printf ' page  one\fpage two\n'`)
		text, err := (&Pdftotext{Path: bin, TempDir: dir}).ExtractPDF(ctx, []byte("%PDF-1.4 fake"))
		require.NoError(t, err)
		assert.Equal(t, "%PDF page one\n\npage two", text)
		left, _ := os.ReadDir(dir)
		assert.Empty(t, left, "the staged input is removed")
	})

	t.Run("surfaces a failure with poppler's own explanation", func(t *testing.T) {
		bin := fakePdftotext(t, `echo "Syntax Error: Couldn't find trailer dictionary" >&2; exit 1`)
		_, err := (&Pdftotext{Path: bin}).ExtractPDF(ctx, []byte("%PDF"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "trailer dictionary")
	})

	t.Run("refuses oversized input before running anything", func(t *testing.T) {
		_, err := (&Pdftotext{Path: "/nonexistent", MaxBytes: 4}).ExtractPDF(ctx, []byte("%PDF-1.4"))
		assert.ErrorIs(t, err, ErrPDFTooLarge)
	})

	t.Run("kills a run that overstays its timeout", func(t *testing.T) {
		bin := fakePdftotext(t, `exec sleep 10`)
		start := time.Now()
		_, err := (&Pdftotext{Path: bin, Timeout: 200 * time.Millisecond}).ExtractPDF(ctx, []byte("%PDF"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "timed out")
		assert.Less(t, time.Since(start), 8*time.Second)
	})

	t.Run("refuses output past its cap rather than truncating silently", func(t *testing.T) {
		bin := fakePdftotext(t, `printf '0123456789abcdef'`)
		_, err := (&Pdftotext{Path: bin, MaxOutputBytes: 8}).ExtractPDF(ctx, []byte("%PDF"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "output exceeds")
	})

	t.Run("says so when pdftotext is not installed", func(t *testing.T) {
		_, err := (&Pdftotext{Path: filepath.Join(t.TempDir(), "missing")}).ExtractPDF(ctx, []byte("%PDF"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not installed")
	})

	t.Run("returns the caller's cancellation as itself", func(t *testing.T) {
		bin := fakePdftotext(t, `exec sleep 10`)
		cctx, cancel := context.WithCancel(ctx)
		go func() { time.Sleep(100 * time.Millisecond); cancel() }()
		_, err := (&Pdftotext{Path: bin}).ExtractPDF(cctx, []byte("%PDF"))
		assert.True(t, errors.Is(err, context.Canceled))
	})
}

// minimalPDF builds a one-page PDF showing text in Helvetica, with a correct
// xref table, so the real-binary test needs no fixture file.
func minimalPDF(text string) []byte {
	stream := fmt.Sprintf("BT /F1 24 Tf 72 720 Td (%s) Tj ET", text)
	objects := []string{
		"<< /Type /Catalog /Pages 2 0 R >>",
		"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
		"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>",
		fmt.Sprintf("<< /Length %d >>\nstream\n%s\nendstream", len(stream), stream),
		"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
	}
	var buf bytes.Buffer
	buf.WriteString("%PDF-1.4\n")
	offsets := make([]int, len(objects))
	for i, obj := range objects {
		offsets[i] = buf.Len()
		fmt.Fprintf(&buf, "%d 0 obj\n%s\nendobj\n", i+1, obj)
	}
	xref := buf.Len()
	fmt.Fprintf(&buf, "xref\n0 %d\n0000000000 65535 f \n", len(objects)+1)
	for _, off := range offsets {
		fmt.Fprintf(&buf, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&buf, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(objects)+1, xref)
	return buf.Bytes()
}

func TestPdftotextRealBinary(t *testing.T) {
	if _, err := exec.LookPath("pdftotext"); err != nil {
		t.Skip("pdftotext (poppler-utils) is not on PATH")
	}
	ctx := context.Background()
	text, err := (&Pdftotext{}).ExtractPDF(ctx, minimalPDF("Quarterly runbook review"))
	require.NoError(t, err)
	assert.Equal(t, "Quarterly runbook review", text)

	_, err = (&Pdftotext{}).ExtractPDF(ctx, []byte("%PDF-1.4\nthis is not a pdf"))
	assert.Error(t, err, "an unparseable PDF is an error, which drivers classify as permanent")
}
