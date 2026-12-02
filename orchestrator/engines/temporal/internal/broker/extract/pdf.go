package extract

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

// PDFExtractor turns a PDF's bytes into text. An interface so drivers can be
// tested without poppler installed; production uses Pdftotext.
//
// A driver classifies a failure as driver.PermanentError: an encrypted,
// truncated, malformed or oversized PDF does not improve on a second pass,
// and an operator should see it rather than watch a sync retry forever. (A
// cancelled ctx is the caller giving up, not the file's fault.)
type PDFExtractor interface {
	ExtractPDF(ctx context.Context, pdf []byte) (string, error)
}

const (
	// DefaultMaxPDFBytes is the largest PDF worth pulling into the broker's
	// container. Drivers should also check a provider's reported size against
	// it BEFORE downloading, so an oversized file costs one metadata read
	// rather than a transfer and a parse.
	DefaultMaxPDFBytes = 25 << 20
	// DefaultPDFTimeout bounds one pdftotext run.
	DefaultPDFTimeout = 60 * time.Second
	// DefaultMaxPDFTextBytes bounds what pdftotext may write back; more is
	// refused rather than truncated silently.
	DefaultMaxPDFTextBytes = 32 << 20
)

// ErrPDFTooLarge is returned for input over Pdftotext.MaxBytes.
var ErrPDFTooLarge = errors.New("pdf exceeds the extraction size limit")

// Pdftotext extracts text by running poppler's pdftotext (poppler-utils) as a
// subprocess: `pdftotext -q -enc UTF-8 <input> -`.
//
// A subprocess rather than an in-process Go PDF library: poppler is the most
// widely deployed PDF text extractor there is, and running it as its own
// process, with no shell, a deadline and a bounded output, confines whatever a
// hostile PDF does to it to a process we kill.
//
// pdftotext needs a seekable input, so the bytes are staged first. On Linux
// they go into an anonymous in-memory file (memfd) handed to the child as
// /dev/fd/3, which needs no writable filesystem at all — the chart runs the
// broker with readOnlyRootFilesystem and no /tmp volume. Elsewhere (and if
// memfd is unavailable) they go into a private temp file under TempDir /
// os.TempDir(), removed before ExtractPDF returns.
//
// The zero value is usable: the binary is found on PATH and the Default*
// limits apply.
type Pdftotext struct {
	// Path is the pdftotext binary; "" finds "pdftotext" on PATH.
	Path string
	// Timeout per run; zero means DefaultPDFTimeout.
	Timeout time.Duration
	// MaxBytes is the largest input accepted; zero means DefaultMaxPDFBytes.
	MaxBytes int64
	// MaxOutputBytes caps the text read back; zero means DefaultMaxPDFTextBytes.
	MaxOutputBytes int64
	// TempDir overrides os.TempDir() for the input file.
	TempDir string
}

// ExtractPDF implements PDFExtractor.
func (p *Pdftotext) ExtractPDF(ctx context.Context, pdf []byte) (string, error) {
	maxBytes := orDefault(p.MaxBytes, DefaultMaxPDFBytes)
	if int64(len(pdf)) > maxBytes {
		return "", fmt.Errorf("%w: %dMB over %dMB", ErrPDFTooLarge, len(pdf)>>20, maxBytes>>20)
	}
	path := p.Path
	if path == "" {
		path = "pdftotext"
	}
	bin, err := exec.LookPath(path)
	if err != nil {
		return "", fmt.Errorf("pdftotext is not installed: %w", err)
	}

	in, err := stage(p.TempDir, pdf)
	if err != nil {
		return "", fmt.Errorf("stage pdf: %w", err)
	}
	defer in.cleanup()

	timeout := p.Timeout
	if timeout <= 0 {
		timeout = DefaultPDFTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// No shell: the arguments are exactly these, and the only variable one is
	// a path we created.
	cmd := exec.CommandContext(runCtx, bin, "-q", "-enc", "UTF-8", in.path, "-")
	cmd.Env = []string{} // nothing of ours leaks into the child
	cmd.Stdin = nil
	cmd.ExtraFiles = in.extra
	maxOut := orDefault(p.MaxOutputBytes, DefaultMaxPDFTextBytes)
	stdout := &limitedBuffer{max: maxOut}
	stderr := &limitedBuffer{max: 4 << 10}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.WaitDelay = 5 * time.Second

	runErr := cmd.Run()
	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case runCtx.Err() != nil:
		return "", fmt.Errorf("pdftotext timed out after %s", timeout)
	case stdout.overflow:
		return "", fmt.Errorf("pdftotext output exceeds %dMB", maxOut>>20)
	case runErr != nil:
		detail := strings.TrimSpace(stderr.buf.String())
		if detail != "" {
			return "", fmt.Errorf("pdftotext failed: %v: %s", runErr, detail)
		}
		return "", fmt.Errorf("pdftotext failed: %v", runErr)
	}
	return NormalizeText(stdout.buf.String()), nil
}

var (
	horizontalSpace = regexp.MustCompile(`[ \t\v\x{00a0}]+`)
	spaceAroundLF   = regexp.MustCompile(` *\n *`)
	blankLines      = regexp.MustCompile(`\n{3,}`)
)

// NormalizeText tidies extracted text for chunking: pages (pdftotext's form
// feeds) become paragraph breaks, CRLF becomes LF, runs of horizontal
// whitespace collapse to one space, lines are trimmed, more than one blank
// line collapses to one, invalid UTF-8 and control characters are dropped,
// and the result is trimmed. Line structure is otherwise kept: chunking cuts
// on it.
func NormalizeText(s string) string {
	s = strings.ToValidUTF8(s, "")
	s = strings.NewReplacer("\r\n", "\n", "\r", "\n", "\f", "\n\n").Replace(s)
	s = strings.Map(func(r rune) rune {
		if r < 0x20 && r != '\n' && r != '\t' && r != '\v' {
			return -1
		}
		return r
	}, s)
	s = horizontalSpace.ReplaceAllString(s, " ")
	s = spaceAroundLF.ReplaceAllString(s, "\n")
	s = blankLines.ReplaceAllString(s, "\n\n")
	return strings.TrimSpace(s)
}

func orDefault(v, fallback int64) int64 {
	if v <= 0 {
		return fallback
	}
	return v
}

// limitedBuffer keeps up to max bytes and records that more were offered,
// while still accepting writes so the child is never blocked on a full pipe.
type limitedBuffer struct {
	buf      bytes.Buffer
	max      int64
	overflow bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	room := l.max - int64(l.buf.Len())
	if int64(len(p)) > room {
		l.overflow = true
		if room > 0 {
			l.buf.Write(p[:room])
		}
		return len(p), nil
	}
	return l.buf.Write(p)
}

var _ io.Writer = (*limitedBuffer)(nil)
