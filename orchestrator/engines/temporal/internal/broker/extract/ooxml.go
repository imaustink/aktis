package extract

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Text extraction for Office Open XML (.docx / .xlsx / .xlsm) — formats the
// gdrive driver could not index before, so a folder of them synced as empty.
//
// These are ZIP archives of XML: archive/zip opens them and encoding/xml reads
// the parts, both standard library, so no third-party parser sits on this
// path. Only the parts text lives in are read, and each is bounded, so a zip
// bomb costs at most MaxOOXMLPartBytes per part rather than its claimed size.
//
// We extract TEXT, which is all RAG needs — formatting, formulas and macros
// are deliberately dropped. .xlsm is structurally a .xlsx (the macros live in
// a separate vbaProject.bin we never open), so the spreadsheet path handles
// both.

const (
	// DefaultMaxOfficeBytes is the largest Office file worth downloading;
	// drivers check a provider's reported size against it before downloading.
	DefaultMaxOfficeBytes = 25 << 20
	// MaxOOXMLPartBytes caps one decompressed XML part.
	MaxOOXMLPartBytes = 64 << 20
	// maxSheets caps how many worksheets are read from one workbook.
	maxSheets = 512
)

// ErrNotOOXML is returned when the bytes are not a readable ZIP archive.
var ErrNotOOXML = errors.New("not a readable Office Open XML archive")

var sheetPart = regexp.MustCompile(`^xl/worksheets/sheet(\d+)\.xml$`)

// DOCXText extracts the paragraph text of a .docx.
func DOCXText(data []byte) (string, error) {
	zr, err := openZip(data)
	if err != nil {
		return "", err
	}
	body, err := readPart(zr, "word/document.xml")
	if err != nil || body == nil {
		return "", err
	}
	return docxText(body)
}

// XLSXText extracts every worksheet of a .xlsx/.xlsm as tab-separated rows,
// sheets separated by a blank line, in sheet-number order.
func XLSXText(data []byte) (string, error) {
	zr, err := openZip(data)
	if err != nil {
		return "", err
	}
	entries := map[string][]byte{}
	for _, f := range zr.File {
		if f.Name != "xl/sharedStrings.xml" && !sheetPart.MatchString(f.Name) {
			continue
		}
		if len(entries) > maxSheets {
			return "", fmt.Errorf("workbook has more than %d worksheets", maxSheets)
		}
		part, err := readFile(f)
		if err != nil {
			return "", err
		}
		entries[f.Name] = part
	}
	return xlsxText(entries)
}

func openZip(data []byte) (*zip.Reader, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNotOOXML, err)
	}
	return zr, nil
}

// readPart returns a part's bytes, or nil when the archive has no such part.
func readPart(zr *zip.Reader, name string) ([]byte, error) {
	for _, f := range zr.File {
		if f.Name == name {
			return readFile(f)
		}
	}
	return nil, nil
}

func readFile(f *zip.File) ([]byte, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, fmt.Errorf("%w: open %s: %v", ErrNotOOXML, f.Name, err)
	}
	defer rc.Close()
	part, err := io.ReadAll(io.LimitReader(rc, MaxOOXMLPartBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %v", ErrNotOOXML, f.Name, err)
	}
	if len(part) > MaxOOXMLPartBytes {
		return nil, fmt.Errorf("%s expands past %dMB", f.Name, MaxOOXMLPartBytes>>20)
	}
	return part, nil
}

func newDecoder(b []byte) *xml.Decoder {
	d := xml.NewDecoder(bytes.NewReader(b))
	// Lenient, the way the HTML parser the TypeScript broker used was: an odd
	// entity or an unclosed tag in a client's file should cost that bit of
	// text, not the whole document.
	d.Strict = false
	d.Entity = xml.HTMLEntity
	return d
}

// ---- .docx -------------------------------------------------------------------

var tripleNewline = regexp.MustCompile(`\n{3,}`)

// docxText walks word/document.xml: inside a w:p, w:t contributes its text,
// w:tab a tab and w:br/w:cr a newline; each paragraph ends with a newline.
// w:tab inside w:pPr is a tab-stop DEFINITION, not a tab, and is skipped.
func docxText(body []byte) (string, error) {
	d := newDecoder(body)
	var out strings.Builder
	paragraphs, texts, props := 0, 0, 0
	for {
		tok, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			if out.Len() > 0 {
				break // keep what was readable
			}
			return "", fmt.Errorf("parse word/document.xml: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "p":
				paragraphs++
			case "pPr":
				props++
			case "t":
				texts++
			case "tab":
				if paragraphs > 0 && props == 0 {
					out.WriteByte('\t')
				}
			case "br", "cr":
				if paragraphs > 0 {
					out.WriteByte('\n')
				}
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "p":
				if paragraphs > 0 {
					paragraphs--
					out.WriteByte('\n')
				}
			case "pPr":
				if props > 0 {
					props--
				}
			case "t":
				if texts > 0 {
					texts--
				}
			}
		case xml.CharData:
			if paragraphs > 0 && texts > 0 {
				out.Write(t)
			}
		}
	}
	return strings.TrimSpace(tripleNewline.ReplaceAllString(out.String(), "\n\n")), nil
}

// ---- .xlsx / .xlsm -----------------------------------------------------------

// sharedStrings is the workbook's shared-string table, in document order so
// cell t="s" indices line up. A string item's text is every w:t under its
// si, except phonetic runs (rPh), which are reading aids rather than content.
func sharedStrings(table []byte) ([]string, error) {
	if table == nil {
		return nil, nil
	}
	d := newDecoder(table)
	var strs []string
	var cur strings.Builder
	inSI, inT, phonetic := false, 0, 0
	for {
		tok, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return strs, fmt.Errorf("parse xl/sharedStrings.xml: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "si":
				inSI = true
				cur.Reset()
			case "t":
				inT++
			case "rPh":
				phonetic++
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "si":
				inSI = false
				strs = append(strs, cur.String())
			case "t":
				inT = max(inT-1, 0)
			case "rPh":
				phonetic = max(phonetic-1, 0)
			}
		case xml.CharData:
			if inSI && inT > 0 && phonetic == 0 {
				cur.Write(t)
			}
		}
	}
	return strs, nil
}

type cell struct {
	kind  string // the t attribute
	value strings.Builder
	is    strings.Builder
	inV   bool
	inIs  bool
}

func (c *cell) text(strs []string) string {
	switch c.kind {
	case "s":
		index, err := strconv.Atoi(strings.TrimSpace(c.value.String()))
		if err != nil || index < 0 || index >= len(strs) {
			return ""
		}
		return strs[index]
	case "inlineStr":
		return c.is.String()
	default:
		// number, boolean, date, or a formula's cached string value
		return c.value.String()
	}
}

func sheetText(sheet []byte, strs []string) (string, error) {
	d := newDecoder(sheet)
	var rows []string
	var cells []string
	var c *cell
	inRow, inT := false, 0
	for {
		tok, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return strings.Join(rows, "\n"), fmt.Errorf("parse worksheet: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "row":
				inRow, cells = true, nil
			case "c":
				if inRow {
					c = &cell{}
					for _, a := range t.Attr {
						if a.Name.Local == "t" {
							c.kind = a.Value
						}
					}
				}
			case "v":
				if c != nil {
					c.inV = true
				}
			case "is":
				if c != nil {
					c.inIs = true
				}
			case "t":
				inT++
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "row":
				if inRow {
					inRow = false
					for _, v := range cells {
						if v != "" {
							rows = append(rows, strings.Join(cells, "\t"))
							break
						}
					}
				}
			case "c":
				if c != nil {
					cells = append(cells, c.text(strs))
					c = nil
				}
			case "v":
				if c != nil {
					c.inV = false
				}
			case "is":
				if c != nil {
					c.inIs = false
				}
			case "t":
				inT = max(inT-1, 0)
			}
		case xml.CharData:
			if c == nil {
				continue
			}
			if c.inV {
				c.value.Write(t)
			} else if c.inIs && inT > 0 {
				c.is.Write(t)
			}
		}
	}
	return strings.Join(rows, "\n"), nil
}

// xlsxText is XLSXText over already-unzipped parts.
func xlsxText(entries map[string][]byte) (string, error) {
	strs, err := sharedStrings(entries["xl/sharedStrings.xml"])
	if err != nil {
		return "", err
	}
	type numbered struct {
		n    int
		name string
	}
	var sheets []numbered
	for name := range entries {
		if m := sheetPart.FindStringSubmatch(name); m != nil {
			n, _ := strconv.Atoi(m[1])
			sheets = append(sheets, numbered{n, name})
		}
	}
	// Numeric, so sheet10 follows sheet9 rather than sheet1.
	sort.Slice(sheets, func(i, j int) bool { return sheets[i].n < sheets[j].n })

	var parts []string
	for _, s := range sheets {
		text, err := sheetText(entries[s.name], strs)
		if err != nil {
			return "", fmt.Errorf("%s: %w", s.name, err)
		}
		if strings.TrimSpace(text) != "" {
			parts = append(parts, text)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n\n")), nil
}
