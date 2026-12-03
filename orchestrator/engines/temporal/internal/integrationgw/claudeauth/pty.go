package claudeauth

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/creack/pty"
	"github.com/google/uuid"
)

// The PTY plumbing shared by SetupTokenFlows (`claude setup-token`) and
// LoginFlows (`claude auth login --claudeai`).
//
// The TS kept these as two parallel, near-duplicate files rather than a
// shared abstraction, because the two commands' terminal output and success
// signal differ. Here the mechanics (spawn, output fan-out, URL wait, paced
// code feed, reaping) are one engine and each command supplies only what
// differs: its argv and environment, its log/error wording, and how it
// recognises a finished submission.
//
// The exact TUI text (the authorize URL's surrounding wording, the prompt for
// the code, the final token line) is NOT a stable API across Claude Code CLI
// versions -- pin the version wherever this actually runs and re-verify these
// regexes whenever it's bumped.
//
// Confirmed empirically (CLI v2.1.218, by actually spawning it in a real PTY
// and inspecting the raw bytes): the CLI renders the authorize URL as a real
// terminal hyperlink -- `ESC ] 8 ; id=<id> ; <full url> BEL` (OSC 8) --
// immediately followed by a human-readable fallback rendering of the SAME
// url, wrapped across several cursor-positioned terminal cells for
// non-hyperlink-aware terminals. A naive "https://\S+" match runs straight
// through the OSC 8 escapes with no whitespace to stop at, concatenating the
// real url with fragments of the wrapped duplicate into one garbled string --
// exactly what made every real link unreliable. osc8URLRe extracts the one
// authoritative copy from inside the escape sequence itself; urlRe is only a
// fallback for a CLI build/terminal negotiation that doesn't emit OSC 8, and
// stops at the next escape/BEL/whitespace rather than consuming everything
// after "https://".
//
// The same wrapping behaviour is why VALID codes timed out (the reported
// "submit hangs then linking failed"): on success the CLI prints the
// ~110-char `sk-ant-oat01-…` token, and at the old 120-col PTY width that
// token wrapped and was redrawn with cursor-repositioning escapes spliced
// into it -- so unlike the URL it had no OSC-8 clean copy to fall back on,
// and tokenRe never saw a contiguous match. The fix is PTYCols: make the PTY
// wide enough that nothing the CLI prints ever wraps.
var (
	osc8URLRe = regexp.MustCompile(`\x1b\]8;[^;]*;(https://[^\x07\x1b]+)\x07`)
	urlRe     = regexp.MustCompile(`(https://[^\s\x07\x1b]+)`)

	oscRe    = regexp.MustCompile(`\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)
	csiRe    = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)
	c1Re     = regexp.MustCompile(`\x1b[@-Z\\-_]`)
	secretRe = regexp.MustCompile(`sk-ant-[A-Za-z0-9_-]{10,}`)
)

// PTYCols is the PTY width, deliberately far wider than any line the CLI
// prints (its longest is the ~346-char authorize URL; the token is ~110).
// This is THE fix for tokens timing out on success: the CLI's Ink TUI
// hard-wraps output to the terminal width and redraws wrapped lines with
// cursor-repositioning escapes SPLICED INTO the value, so at the old 120-col
// width a ~110-char token (plus any label/box padding) wrapped and
// `sk-ant-oat01-…` never appeared as one contiguous, matchable run -> the
// token regex never matched -> timeout. Confirmed empirically: at 120 cols
// the visible URL truncates to exactly 120 chars; at 400+ it stays whole on
// one line. The authorize URL survived narrow widths only because it ALSO
// ships as an OSC-8 hyperlink (a clean out-of-band copy); the token has no
// such channel, so not wrapping in the first place is the only robust option.
const PTYCols = 512

// PTYRows is the PTY height.
const PTYRows = 50

// PTYTerm is the terminal name (node-pty's `name`, exported as TERM).
const PTYTerm = "xterm-color"

// stripAnsi strips OSC (incl. OSC-8 hyperlink) and CSI (color/cursor) escape
// sequences, leaving only visible text -- defense-in-depth on top of PTYCols
// so a value still matches even if a color escape sits adjacent to it. Does
// NOT (and cannot) reassemble a value that was split across wrapped lines by
// cursor repositioning -- that's exactly what the wide PTY prevents upstream.
func stripAnsi(s string) string {
	s = oscRe.ReplaceAllString(s, "")   // OSC sequences (BEL- or ST-terminated)
	s = csiRe.ReplaceAllString(s, "")   // CSI sequences (SGR color, cursor movement, etc.)
	return c1Re.ReplaceAllString(s, "") // lone 2-byte C1 escapes
}

// extractAuthorizeURL prefers the OSC-8 hyperlink target (always the full,
// untruncated url) and falls back to a plain-text match over escape-stripped
// output.
func extractAuthorizeURL(output string) string {
	if m := osc8URLRe.FindStringSubmatch(output); m != nil {
		return m[1]
	}
	if m := urlRe.FindStringSubmatch(stripAnsi(output)); m != nil {
		return m[1]
	}
	return ""
}

func clip(text string) string {
	const max = 500
	trimmed := strings.TrimSpace(text)
	if utf8.RuneCountInString(trimmed) <= max {
		return trimmed
	}
	return string([]rune(trimmed)[:max]) + "…"
}

// redactSecrets masks anything Anthropic-secret-shaped before it's ever
// logged (diagnostic logging only) -- keeps enough of the prefix to identify
// the credential's format/shape without leaking the full value, in case the
// real success text turns out to use a different token prefix than the
// `sk-ant-oat01-` assumed here.
func redactSecrets(text string) string {
	return secretRe.ReplaceAllStringFunc(text, func(m string) string {
		return fmt.Sprintf("%s…[REDACTED len=%d]", m[:12], len(m))
	})
}

// Terminal is a spawned process behind a PTY. Read returns the process's
// output and an error (io.EOF or the PTY's EIO) once it has exited; Kill
// stops it and must be safe to call more than once and after exit.
type Terminal interface {
	io.Reader
	io.Writer
	Kill() error
}

// SpawnOptions are the PTY parameters a Spawner is given.
type SpawnOptions struct {
	Cols, Rows uint16
	// Term is exported to the child as TERM.
	Term string
	// Env is the child's whole environment (TERM is set from Term).
	Env []string
}

// Spawner starts name with args behind a PTY. Tests inject a fake terminal.
type Spawner func(name string, args []string, opts SpawnOptions) (Terminal, error)

// PTYSpawner is the real Spawner, on github.com/creack/pty.
func PTYSpawner(name string, args []string, opts SpawnOptions) (Terminal, error) {
	cmd := exec.Command(name, args...)
	cmd.Env = setEnv(opts.Env, "TERM", opts.Term)
	f, err := pty.StartWithSize(cmd, &pty.Winsize{Cols: opts.Cols, Rows: opts.Rows})
	if err != nil {
		return nil, err
	}
	t := &ptyTerminal{f: f, cmd: cmd}
	go func() {
		_ = cmd.Wait()
		// Normally the master reads EIO once the child is gone; a grandchild
		// still holding the slave open would keep it from ever doing so, so
		// close it after a grace period that lets the last output drain.
		time.Sleep(2 * time.Second)
		_ = t.Kill()
	}()
	return t, nil
}

type ptyTerminal struct {
	f    *os.File
	cmd  *exec.Cmd
	once sync.Once
}

func (t *ptyTerminal) Read(p []byte) (int, error)  { return t.f.Read(p) }
func (t *ptyTerminal) Write(p []byte) (int, error) { return t.f.Write(p) }
func (t *ptyTerminal) Kill() error {
	t.once.Do(func() {
		if t.cmd.Process != nil {
			_ = t.cmd.Process.Kill()
		}
		_ = t.f.Close()
	})
	return nil
}

func setEnv(env []string, key, val string) []string {
	out := make([]string, 0, len(env)+1)
	for _, kv := range env {
		if !strings.HasPrefix(kv, key+"=") {
			out = append(out, kv)
		}
	}
	return append(out, key+"="+val)
}

// FlowStart is what a started flow answers with.
type FlowStart struct {
	FlowID       string
	AuthorizeURL string
}

// SubmitResult is the outcome of SubmitCode: Status is "complete" (Token
// set) or "error" (Message set).
type SubmitResult struct {
	Status  string
	Token   string
	Message string
}

// Flows is the shape shared by SetupTokenFlows and LoginFlows, which API
// dispatches on by mode.
type Flows interface {
	// Start spawns the CLI -- or hands back the subject's still-live flow --
	// and returns once its authorize URL appears. ctx bounds only this
	// caller's wait; the flow itself is not cancelled with it.
	Start(ctx context.Context, subject string) (FlowStart, error)
	// GetSubject is the subject a still-live flow was started for -- lets the
	// API know whose store entry to write once SubmitCode succeeds, without
	// the browser's code-paste form needing to carry it.
	GetSubject(flowID string) (string, bool)
	// SubmitCode writes the pasted authorization code to the flow's stdin and
	// waits (bounded) for the result. It is deliberately not cancellable: as
	// in the TS, a browser that goes away mid-exchange does not abandon it.
	SubmitCode(flowID, code string) SubmitResult
}

// FlowOptions configures SetupTokenFlows and LoginFlows.
type FlowOptions struct {
	// Spawn defaults to PTYSpawner.
	Spawn Spawner
	// Env is the child's base environment; nil means os.Environ().
	Env []string
	// Logf defaults to log.Printf. Output it is given is redacted.
	Logf func(format string, args ...any)
}

type timings struct {
	// How long to wait for the authorize URL to appear after spawning.
	urlWait time.Duration
	// How long to wait for a result (or a clear error) after the code is
	// submitted. A malformed code is rejected locally/near-instantly
	// (confirmed empirically), but a well-formed, network-validated code
	// presumably takes an actual round-trip to Anthropic -- widened from 30s
	// while diagnosing a real report of this timing out even for a
	// correctly-copied code, in case that's genuinely just slower than
	// expected rather than actually stuck.
	submitWait time.Duration
	// Hard ceiling on how long a flow can sit unattended between Start and
	// SubmitCode before it's reaped.
	idle time.Duration
	// Delay between writing the pasted code and writing the Enter keypress
	// that submits it. They MUST be separate writes (see SubmitCode): the
	// CLI's Ink TUI folds a `\r` arriving in the same input burst as the code
	// into the field as literal pasted text instead of treating it as submit,
	// so a long pasted code never submits. 500ms was confirmed sufficient
	// against the live CLI; kept comfortably above any paste-detection window
	// without adding noticeable latency.
	pasteDelay time.Duration
	// The code is fed to the CLI in chunks of chunkSize chars, chunkGap
	// apart, rather than one write -- a single large write overwhelms the Ink
	// TUI's input handling and silently drops most of the code (a 229-char
	// code arrived as ~10 chars), so Anthropic received a truncated code and
	// returned 400. Confirmed against the live CLI that paced chunks deliver
	// the whole code intact. Small/slow enough to be reliable, fast enough
	// that even a long code finishes feeding in well under a second.
	chunkSize int
	chunkGap  time.Duration
}

var defaultTimings = timings{
	urlWait:    30 * time.Second,
	submitWait: 60 * time.Second,
	idle:       10 * time.Minute,
	pasteDelay: 500 * time.Millisecond,
	chunkSize:  16,
	chunkGap:   30 * time.Millisecond,
}

// command is what differs between the two CLIs.
type command struct {
	args []string // argv after "claude"
	// label names the command in errors ("claude setup-token").
	label string
	// logName prefixes the engine's log lines ("" or "login ").
	logName string
	// exitNoun and exitError word the "exited mid-submission" log line and
	// error ("a token" / "exited without producing a token").
	exitNoun, exitError string
	// prepare makes the flow's environment and an optional scratch dir the
	// reaper removes.
	prepare func(base []string) (env []string, scratch string, err error)
	// check recognises a finished submission in escape-stripped new output.
	check func(fl *flow, flowID, newOutput string) (SubmitResult, bool)
}

type flow struct {
	term    Terminal
	subject string
	scratch string

	// Guarded by engine.mu.
	output    string
	exited    bool
	killed    bool
	submitted bool // a code was pasted into this flow; Start must not hand it out again
	idleTimer *time.Timer
	// changed is closed and replaced whenever output grows or the process
	// exits: every waiter (Start's wait-for-URL, SubmitCode's wait-for-result)
	// watches it independently. The one reader goroutine feeding it lives for
	// the flow's whole life -- a TS version once tore its data subscription
	// down the moment Start found the URL, which stopped the output from ever
	// growing again and made every submission hang until its own timeout.
	// Nothing but reap may end it.
	changed chan struct{}
	// dead is closed when the flow is reaped.
	dead chan struct{}
}

type liveFlow struct {
	flowID string
	done   chan struct{}
	res    FlowStart
	err    error
}

// engine manages in-flight CLI sessions behind PTYs, keyed by a
// server-generated flowId -- deliberately in-memory only: the live
// subprocess and its open stdin are inherently local, in-process state that
// can't be serialized/resumed across a restart, so this never claims to
// survive one. A flow that's abandoned (URL never visited, code never pasted)
// is reaped after the idle timeout regardless.
type engine struct {
	cmd   command
	spawn Spawner
	env   []string
	logf  func(string, ...any)
	t     timings

	mu    sync.Mutex
	flows map[string]*flow
	// The live, not-yet-submitted flow per subject, with the result its
	// Start is producing. See Start for why one subject gets one flow.
	live map[string]*liveFlow
}

func newEngine(cmd command, o FlowOptions) *engine {
	if o.Spawn == nil {
		o.Spawn = PTYSpawner
	}
	if o.Env == nil {
		o.Env = os.Environ()
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
	return &engine{cmd: cmd, spawn: o.Spawn, env: o.Env, logf: o.Logf, t: defaultTimings, flows: map[string]*flow{}, live: map[string]*liveFlow{}}
}

func (e *engine) Start(ctx context.Context, subject string) (FlowStart, error) {
	// One live flow per subject. Every caller-facing link prompt calls this,
	// and the same prompt is re-issued often: the chat facade re-submits a
	// parked turn every few seconds, and a turn missing two Claude
	// credentials can anchor only one of them, so the other was started
	// afresh on every resume. Each start is a ~150 MiB `claude` process held
	// for the idle timeout, so re-prompting one waiting human OOM-killed the
	// gateway within a minute. Handing back the outstanding flow is also what
	// the human needs: the link they may already have open stays valid.
	e.mu.Lock()
	lf := e.live[subject]
	if lf != nil {
		if fl := e.flows[lf.flowID]; fl != nil && !fl.exited && !fl.killed && !fl.submitted {
			// Shown again just now, so it gets a full window from now.
			e.resetIdleLocked(lf.flowID, fl)
		} else {
			delete(e.live, subject)
			lf = nil
		}
	}
	if lf == nil {
		var err error
		lf, err = e.spawnFlowLocked(subject)
		if err != nil {
			e.mu.Unlock()
			return FlowStart{}, err
		}
		e.live[subject] = lf
	}
	e.mu.Unlock()

	select {
	case <-lf.done:
		return lf.res, lf.err
	case <-ctx.Done():
		return FlowStart{}, ctx.Err()
	}
}

func (e *engine) resetIdleLocked(flowID string, fl *flow) {
	if fl.idleTimer != nil {
		fl.idleTimer.Stop()
	}
	fl.idleTimer = time.AfterFunc(e.t.idle, func() { e.reap(flowID) })
}

func (e *engine) spawnFlowLocked(subject string) (*liveFlow, error) {
	env, scratch, err := e.cmd.prepare(e.env)
	if err != nil {
		return nil, err
	}
	term, err := e.spawn("claude", e.cmd.args, SpawnOptions{Cols: PTYCols, Rows: PTYRows, Term: PTYTerm, Env: env})
	if err != nil {
		if scratch != "" {
			_ = os.RemoveAll(scratch)
		}
		return nil, err
	}
	flowID := uuid.NewString()
	fl := &flow{term: term, subject: subject, scratch: scratch, changed: make(chan struct{}), dead: make(chan struct{})}
	e.flows[flowID] = fl
	e.resetIdleLocked(flowID, fl)

	go e.pump(fl)

	lf := &liveFlow{flowID: flowID, done: make(chan struct{})}
	go func() {
		lf.res, lf.err = e.waitForURL(flowID, fl)
		close(lf.done)
	}()
	return lf, nil
}

// pump is the flow's one, permanent output subscription.
func (e *engine) pump(fl *flow) {
	buf := make([]byte, 32*1024)
	for {
		n, err := fl.term.Read(buf)
		if n > 0 {
			e.mu.Lock()
			fl.output += string(buf[:n])
			e.notifyLocked(fl)
			e.mu.Unlock()
		}
		if err != nil {
			e.mu.Lock()
			fl.exited = true
			e.notifyLocked(fl)
			e.mu.Unlock()
			return
		}
	}
}

func (e *engine) notifyLocked(fl *flow) {
	close(fl.changed)
	fl.changed = make(chan struct{})
}

func (e *engine) waitForURL(flowID string, fl *flow) (FlowStart, error) {
	timer := time.NewTimer(e.t.urlWait)
	defer timer.Stop()
	for {
		e.mu.Lock()
		output, exited, changed := fl.output, fl.exited, fl.changed
		e.mu.Unlock()
		if u := extractAuthorizeURL(output); u != "" {
			return FlowStart{FlowID: flowID, AuthorizeURL: u}, nil
		}
		if exited {
			e.logf("[claude-auth] %sstart() process exited before printing a URL for flow %s -- redacted output:\n%s", e.cmd.logName, flowID, redactSecrets(output))
			e.reap(flowID)
			return FlowStart{}, fmt.Errorf("%s exited before printing an authorize URL: %s", e.cmd.label, clip(redactSecrets(output)))
		}
		select {
		case <-changed:
		case <-fl.dead:
			// Reaped while still starting (the idle timer cannot normally
			// fire first, but say something rather than hang).
			return FlowStart{}, fmt.Errorf("%s did not print an authorize URL in time", e.cmd.label)
		case <-timer.C:
			e.mu.Lock()
			output = fl.output
			e.mu.Unlock()
			e.logf("[claude-auth] %sstart() timed out waiting for the authorize URL for flow %s -- redacted output:\n%s", e.cmd.logName, flowID, redactSecrets(output))
			e.reap(flowID)
			return FlowStart{}, fmt.Errorf("%s did not print an authorize URL in time", e.cmd.label)
		}
	}
}

func (e *engine) GetSubject(flowID string) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	fl := e.flows[flowID]
	if fl == nil {
		return "", false
	}
	return fl.subject, true
}

// ExpiredLinkMessage is SubmitCode's answer for an unknown flow.
const ExpiredLinkMessage = "This authorization link has expired. Please try again."

func (e *engine) SubmitCode(flowID, code string) SubmitResult {
	e.mu.Lock()
	fl := e.flows[flowID]
	if fl == nil {
		e.mu.Unlock()
		return SubmitResult{Status: "error", Message: ExpiredLinkMessage}
	}
	if fl.idleTimer != nil {
		fl.idleTimer.Stop()
	}
	fl.submitted = true
	outputBefore := len(fl.output)
	e.mu.Unlock()

	// Feeding the code to the CLI, confirmed empirically against the live
	// binary, needs BOTH of these -- each fixed a distinct "submit hangs /
	// fails" report:
	//
	//  1. Write it in small PACED chunks, not one big write. A single large
	//     write overwhelms the Ink TUI's input handling and most of the code
	//     is silently dropped -- e.g. a 229-char code arrived as ~10 chars,
	//     so Anthropic got a truncated code and returned 400 ("Request failed
	//     with status code 400"). Real `code#state` values run well past the
	//     ~105 chars that happened to squeak through in one write, which is
	//     why short test codes masked this. Chunked, the full code arrives.
	//  2. Send Enter as a SEPARATE write after a settle delay. The TUI folds
	//     a `\r` arriving in the same burst as the code into the field as
	//     literal text instead of submitting, so a fused `code\r` never
	//     submits and the flow sits until timeout.
	//
	// The feeder stops as soon as the flow is reaped, so no write lands on a
	// finished flow.
	go e.feed(fl, code)

	timer := time.NewTimer(e.t.submitWait)
	defer timer.Stop()
	finish := func(r SubmitResult) SubmitResult {
		e.reap(flowID)
		return r
	}
	for {
		e.mu.Lock()
		raw, exited, changed := fl.output[outputBefore:], fl.exited, fl.changed
		e.mu.Unlock()
		// Match against escape-stripped output so a color/cursor escape
		// adjacent to the value can't hide it (the wide PTY already prevents
		// the worse case -- an escape spliced mid-value by line wrapping).
		newOutput := stripAnsi(raw)
		if r, done := e.cmd.check(fl, flowID, newOutput); done {
			return finish(r)
		}
		if exited {
			e.logf("[claude-auth] %ssubmitCode: process exited without %s for flow %s -- redacted output:\n%s", e.cmd.logName, e.cmd.exitNoun, flowID, redactSecrets(newOutput))
			return finish(SubmitResult{Status: "error", Message: fmt.Sprintf("%s %s: %s", e.cmd.label, e.cmd.exitError, clip(redactSecrets(newOutput)))})
		}
		select {
		case <-changed:
		case <-fl.dead:
			return SubmitResult{Status: "error", Message: ExpiredLinkMessage}
		case <-timer.C:
			// Diagnostic only (docs/adr/0027 follow-up): a real,
			// correctly-typed code was reported to still hit this exact
			// timeout in production, meaning the CLI's actual success (or its
			// own error) text doesn't match the regexes the way the
			// empirically-confirmed "wrong code" case did. Logging the
			// redacted raw output here is the fastest way to see the real
			// text and fix the regex.
			e.mu.Lock()
			raw = fl.output[outputBefore:]
			e.mu.Unlock()
			e.logf("[claude-auth] %ssubmitCode timed out for flow %s -- redacted output since last write:\n%s", e.cmd.logName, flowID, redactSecrets(raw))
			return finish(SubmitResult{Status: "error", Message: "Timed out waiting for a response after submitting the code."})
		}
	}
}

func (e *engine) feed(fl *flow, code string) {
	sleep := func(d time.Duration) bool {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
			return true
		case <-fl.dead:
			return false
		}
	}
	for i := 0; i < len(code); i += e.t.chunkSize {
		select {
		case <-fl.dead:
			return
		default:
		}
		end := i + e.t.chunkSize
		if end > len(code) {
			end = len(code)
		}
		_, _ = io.WriteString(fl.term, code[i:end])
		if !sleep(e.t.chunkGap) {
			return
		}
	}
	if !sleep(e.t.pasteDelay) {
		return
	}
	_, _ = io.WriteString(fl.term, "\r")
}

func (e *engine) reap(flowID string) {
	e.mu.Lock()
	fl := e.flows[flowID]
	if fl == nil || fl.killed {
		e.mu.Unlock()
		return
	}
	fl.killed = true
	if lf := e.live[fl.subject]; lf != nil && lf.flowID == flowID {
		delete(e.live, fl.subject)
	}
	if fl.idleTimer != nil {
		fl.idleTimer.Stop()
	}
	close(fl.dead)
	delete(e.flows, flowID)
	e.mu.Unlock()

	_ = fl.term.Kill() // already exited is fine
	if fl.scratch != "" {
		if err := os.RemoveAll(fl.scratch); err != nil {
			e.logf("[claude-auth] login: failed to remove scratch HOME for flow %s (ignored): %v", flowID, err)
		}
	}
}
