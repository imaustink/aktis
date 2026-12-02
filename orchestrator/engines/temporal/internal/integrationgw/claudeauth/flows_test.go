package claudeauth

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeTerm stands in for the real subprocess: the test emits output and exit;
// writes and kills are recorded. Like the TS fake, it is honest about the one
// thing a previous bug hid -- output only reaches the flow through its single
// permanent reader.
type fakeTerm struct {
	pr *io.PipeReader
	pw *io.PipeWriter

	mu      sync.Mutex
	written []string
	killed  bool
	opts    SpawnOptions
	args    []string
}

func newFakeTerm() *fakeTerm {
	pr, pw := io.Pipe()
	return &fakeTerm{pr: pr, pw: pw}
}

func (f *fakeTerm) Read(p []byte) (int, error) { return f.pr.Read(p) }
func (f *fakeTerm) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.written = append(f.written, string(p))
	return len(p), nil
}
func (f *fakeTerm) Kill() error {
	f.mu.Lock()
	f.killed = true
	f.mu.Unlock()
	_ = f.pr.Close()
	return nil
}
func (f *fakeTerm) emitData(s string) { _, _ = f.pw.Write([]byte(s)) }
func (f *fakeTerm) emitExit()         { _ = f.pw.Close() }
func (f *fakeTerm) writes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.written...)
}
func (f *fakeTerm) isKilled() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.killed
}

type spawnRecorder struct {
	mu      sync.Mutex
	spawned []*fakeTerm
	fail    error
}

func (s *spawnRecorder) spawn(_ string, args []string, opts SpawnOptions) (Terminal, error) {
	if s.fail != nil {
		return nil, s.fail
	}
	t := newFakeTerm()
	t.opts, t.args = opts, args
	s.mu.Lock()
	s.spawned = append(s.spawned, t)
	s.mu.Unlock()
	return t, nil
}

func (s *spawnRecorder) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.spawned)
}

func (s *spawnRecorder) last() *fakeTerm {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.spawned[len(s.spawned)-1]
}

var fastTimings = timings{
	urlWait:    2 * time.Second,
	submitWait: 2 * time.Second,
	idle:       time.Minute,
	pasteDelay: 5 * time.Millisecond,
	chunkSize:  16,
	chunkGap:   time.Millisecond,
}

func newSetup(t *testing.T) (*SetupTokenFlows, *spawnRecorder, *logSink) {
	t.Helper()
	rec, sink := &spawnRecorder{}, &logSink{}
	f := NewSetupTokenFlows(FlowOptions{Spawn: rec.spawn, Env: []string{"PATH=/bin", "TERM=dumb"}, Logf: sink.logf})
	f.t = fastTimings
	return f, rec, sink
}

// startAsync starts a flow in the background and waits for its spawn.
func startAsync(t *testing.T, f Flows, rec *spawnRecorder, subject string) (<-chan FlowStart, <-chan error, *fakeTerm) {
	t.Helper()
	before := rec.count()
	res, errc := make(chan FlowStart, 1), make(chan error, 1)
	go func() {
		r, err := f.Start(context.Background(), subject)
		res <- r
		errc <- err
	}()
	require.Eventually(t, func() bool { return rec.count() > before }, time.Second, time.Millisecond)
	return res, errc, rec.last()
}

func started(t *testing.T, f Flows, rec *spawnRecorder, subject, output string) (FlowStart, *fakeTerm) {
	t.Helper()
	res, errc, term := startAsync(t, f, rec, subject)
	term.emitData(output)
	r := <-res
	require.NoError(t, <-errc)
	return r, term
}

// submitAsync submits in the background and returns once the code is being
// fed -- SubmitCode is blocking here where the TS returned a promise
// synchronously, and output emitted before it has marked its starting offset
// would (correctly) not count as a response to the code.
func submitAsync(t *testing.T, f Flows, term *fakeTerm, flowID, code string) <-chan SubmitResult {
	t.Helper()
	before := len(term.writes())
	out := make(chan SubmitResult, 1)
	go func() { out <- f.SubmitCode(flowID, code) }()
	require.Eventually(t, func() bool { return len(term.writes()) > before }, time.Second, time.Millisecond)
	return out
}

func TestSetupTokenStartResolvesOnceTheAuthorizeURLAppears(t *testing.T) {
	f, rec, _ := newSetup(t)
	r, term := started(t, f, rec, "user-1", "Please visit: https://claude.ai/oauth/authorize?code_challenge=abc to continue\n")
	assert.Equal(t, "https://claude.ai/oauth/authorize?code_challenge=abc", r.AuthorizeURL)
	assert.Regexp(t, `^[0-9a-f-]{36}$`, r.FlowID)
	subject, ok := f.GetSubject(r.FlowID)
	assert.True(t, ok)
	assert.Equal(t, "user-1", subject)
	assert.Equal(t, []string{"setup-token"}, term.args)
	assert.Equal(t, "xterm-color", term.opts.Term)
	assert.Equal(t, uint16(50), term.opts.Rows)
}

func TestSetupTokenWritesTheCodeAndResolvesWithTheCapturedToken(t *testing.T) {
	f, rec, _ := newSetup(t)
	r, term := started(t, f, rec, "user-2", "Visit https://claude.ai/oauth/authorize?x=1 and paste the code below\n")
	out := submitAsync(t, f, term, r.FlowID, "abc-123-code")
	// The code is written on its own, WITHOUT a trailing \r -- the Enter is
	// a separate later write.
	require.Eventually(t, func() bool { return len(term.writes()) >= 2 }, time.Second, time.Millisecond)
	assert.Contains(t, term.writes(), "abc-123-code")
	assert.NotContains(t, term.writes(), "abc-123-code\r")
	term.emitData("Success! Your token: sk-ant-oat01-abcdefghijklmnop\n")
	assert.Equal(t, SubmitResult{Status: "complete", Token: "sk-ant-oat01-abcdefghijklmnop"}, <-out)
	assert.True(t, term.isKilled())
	_, ok := f.GetSubject(r.FlowID)
	assert.False(t, ok, "a finished flow is gone")
}

func TestSetupTokenErrorsWhenTheProcessExitsWithoutAToken(t *testing.T) {
	f, rec, sink := newSetup(t)
	r, term := started(t, f, rec, "user-3", "Visit https://claude.ai/oauth/authorize?x=1\n")
	out := submitAsync(t, f, term, r.FlowID, "wrong-code")
	term.emitData("Error: invalid code sk-ant-api03-leakyleakyleaky\n")
	term.emitExit()
	res := <-out
	assert.Equal(t, "error", res.Status)
	assert.True(t, strings.HasPrefix(res.Message, "claude setup-token exited without producing a token: "), res.Message)
	assert.NotContains(t, res.Message, "leakyleakyleaky", "redacted")
	assert.NotContains(t, sink.joined(), "leakyleakyleaky", "redacted in logs")
}

func TestSetupTokenUnknownFlowIsAnErrorWithoutSpawning(t *testing.T) {
	f, rec, _ := newSetup(t)
	rec.fail = errors.New("should not spawn for an unknown flow")
	assert.Equal(t, SubmitResult{Status: "error", Message: "This authorization link has expired. Please try again."}, f.SubmitCode("nonexistent-flow", "123456"))
}

func TestSetupTokenSpawnFailureIsAStartError(t *testing.T) {
	f, rec, _ := newSetup(t)
	rec.fail = errors.New("exec: claude: not found")
	_, err := f.Start(context.Background(), "u")
	assert.ErrorContains(t, err, "not found")
}

// Reproduces the real hang: output arrives between the URL and the eventual
// token, each its own read -- exercising exactly the "does output keep
// accumulating across the Start/SubmitCode boundary" question the bug was in.
func TestSetupTokenCapturesATokenArrivingInSeveralChunksLongAfterStart(t *testing.T) {
	f, rec, _ := newSetup(t)
	r, term := started(t, f, rec, "user-4", "Visit https://claude.ai/oauth/authorize?x=1\n")
	term.emitData("Waiting for you to authorize in the browser...\n")
	out := submitAsync(t, f, term, r.FlowID, "abc-123-code")
	term.emitData("Verifying code...\n")
	term.emitData("Success! Your token: sk-ant-oat01-abcdefghijklmnop\n")
	assert.Equal(t, SubmitResult{Status: "complete", Token: "sk-ant-oat01-abcdefghijklmnop"}, <-out)
}

// Byte-for-byte shape confirmed by actually running `claude setup-token`
// v2.1.218 in a real PTY: a genuine OSC 8 hyperlink, immediately followed by
// a fallback rendering of the SAME url wrapped across cursor-positioned
// cells.
func TestSetupTokenExtractsTheCleanURLFromAnOSC8Hyperlink(t *testing.T) {
	realURL := "https://claude.com/cai/oauth/authorize?code=true&client_id=9d1c250a-e61b-44d9-88ed-5944d1962f5e&response_type=code&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback&scope=user%3Ainference&code_challenge=ZKANrZFlr20DBvod-WsVO1-Gb5SZLcRNJOdo_h0ZWh0&code_challenge_method=S256&state=4Wxdim99pDUHYXgnPicljuRRCv0HiWqdEIsJvkiTREo"
	raw := "\x1b[37m *\x1b[36G░░░░\x1b[39m\r\r\n\x1b]8;id=7kcak1;" + realURL + "\x07\x1b[37m" + realURL[:90] + "\x1b[39m\x1b]8;;\x07\r\r\n" +
		"\x1b]8;id=7kcak1;" + realURL + "\x07\x1b[37m" + realURL[90:130] + "\x1b[39m\x1b]8;;\x07\r\r\n\r\r\n"
	f, rec, _ := newSetup(t)
	r, _ := started(t, f, rec, "user-5", raw)
	assert.Equal(t, realURL, r.AuthorizeURL)
}

// Two live-confirmed bugs locked in together: (1) a single large write drops
// most of a long code, so it must be fed in paced chunks that reassemble to
// the whole; (2) the Enter must be a SEPARATE later write.
func TestSetupTokenFeedsALongCodeInPacedChunksThenEnterAlone(t *testing.T) {
	f, rec, _ := newSetup(t)
	r, term := started(t, f, rec, "user-enter", "Visit https://claude.ai/oauth/authorize?x=1\n")
	code := "authcode0123456789abcdefghijklmnopqrstuvwxyz-_#state0123456789abcdefghijklmnopqrstuvwxyz-_ABCDEFGHIJKLMNOP"
	_ = submitAsync(t, f, term, r.FlowID, code)
	require.Eventually(t, func() bool {
		w := term.writes()
		return len(w) > 0 && w[len(w)-1] == "\r"
	}, 2*time.Second, time.Millisecond)
	w := term.writes()
	for _, piece := range w[:len(w)-1] {
		assert.NotContains(t, piece, "\r")
	}
	assert.Equal(t, code, strings.Join(w[:len(w)-1], ""))
	assert.Greater(t, len(w), 2, "really chunked")
}

func TestSetupTokenTheDefaultPacingMatchesTheLiveConfirmedValues(t *testing.T) {
	assert.Equal(t, 16, defaultTimings.chunkSize)
	assert.Equal(t, 30*time.Millisecond, defaultTimings.chunkGap)
	assert.Equal(t, 500*time.Millisecond, defaultTimings.pasteDelay)
	assert.Equal(t, 30*time.Second, defaultTimings.urlWait)
	assert.Equal(t, 60*time.Second, defaultTimings.submitWait)
	assert.Equal(t, 10*time.Minute, defaultTimings.idle)
}

// THE fix for valid codes timing out: at a narrow width the CLI hard-wraps
// its token and splices cursor escapes into it.
func TestSetupTokenSpawnsThePTYWideEnoughThatLongLinesNeverWrap(t *testing.T) {
	f, rec, _ := newSetup(t)
	_, _, term := startAsync(t, f, rec, "user-width")
	assert.GreaterOrEqual(t, int(term.opts.Cols), 400)
	assert.Equal(t, uint16(512), term.opts.Cols)
	assert.Contains(t, term.opts.Env, "PATH=/bin")
}

func TestSetupTokenCapturesATokenWrappedInColorEscapes(t *testing.T) {
	f, rec, _ := newSetup(t)
	r, term := started(t, f, rec, "user-color", "Visit https://claude.ai/oauth/authorize?x=1\n")
	out := submitAsync(t, f, term, r.FlowID, "good-code")
	term.emitData("\x1b[1m\x1b[32msk-ant-oat01-abcdefghijklmnop\x1b[39m\x1b[22m\r\n")
	assert.Equal(t, SubmitResult{Status: "complete", Token: "sk-ant-oat01-abcdefghijklmnop"}, <-out)
}

// Confirmed empirically: an invalid code makes the CLI print this and wait
// for "Enter" to retry -- without detecting it, SubmitCode would sit through
// the entire submit timeout for the most common failure.
func TestSetupTokenResolvesImmediatelyWhenThePastedCodeIsRejected(t *testing.T) {
	f, rec, _ := newSetup(t)
	f.t.submitWait = time.Minute // proves it is not the timeout
	r, term := started(t, f, rec, "user-6", "Visit https://claude.ai/oauth/authorize?x=1\n")
	out := submitAsync(t, f, term, r.FlowID, "wrong-code")
	term.emitData("\x1b[95mOAuth error: Invalid code. Please make sure the full code was copied\x1b[39m\r\r\n")
	select {
	case res := <-out:
		assert.Equal(t, SubmitResult{Status: "error", Message: "OAuth error: Invalid code. Please make sure the full code was copied"}, res)
	case <-time.After(5 * time.Second):
		t.Fatal("did not resolve promptly")
	}
}

func TestSetupTokenStartTimesOutAndReaps(t *testing.T) {
	f, rec, sink := newSetup(t)
	f.t.urlWait = 20 * time.Millisecond
	_, errc, term := startAsync(t, f, rec, "u")
	assert.EqualError(t, <-errc, "claude setup-token did not print an authorize URL in time")
	assert.True(t, term.isKilled())
	assert.Contains(t, sink.joined(), "start() timed out waiting for the authorize URL")
}

func TestSetupTokenSubmitTimesOut(t *testing.T) {
	f, rec, _ := newSetup(t)
	f.t.submitWait = 30 * time.Millisecond
	r, term := started(t, f, rec, "u", "Visit https://claude.ai/oauth/authorize?x=1\n")
	assert.Equal(t, SubmitResult{Status: "error", Message: "Timed out waiting for a response after submitting the code."}, f.SubmitCode(r.FlowID, "c"))
	assert.True(t, term.isKilled())
}

func TestFlowIsReapedWhenLeftIdle(t *testing.T) {
	f, rec, _ := newSetup(t)
	f.t.idle = 30 * time.Millisecond
	r, term := started(t, f, rec, "u", "Visit https://claude.ai/oauth/authorize?x=1\n")
	require.Eventually(t, term.isKilled, time.Second, time.Millisecond)
	_, ok := f.GetSubject(r.FlowID)
	assert.False(t, ok)
}

func TestStartCallerContextBoundsOnlyItsOwnWait(t *testing.T) {
	f, rec, _ := newSetup(t)
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := f.Start(ctx, "u")
		errc <- err
	}()
	require.Eventually(t, func() bool { return rec.count() == 1 }, time.Second, time.Millisecond)
	cancel()
	assert.ErrorIs(t, <-errc, context.Canceled)
	// The flow lives on for the next caller.
	r, _, _ := func() (FlowStart, error, int) {
		res := make(chan FlowStart, 1)
		go func() { x, _ := f.Start(context.Background(), "u"); res <- x }()
		time.Sleep(10 * time.Millisecond)
		rec.last().emitData("https://claude.ai/oauth/authorize?x=1\n")
		return <-res, nil, 0
	}()
	assert.Equal(t, "https://claude.ai/oauth/authorize?x=1", r.AuthorizeURL)
	assert.Equal(t, 1, rec.count())
}

func newLogin(t *testing.T) (*LoginFlows, *spawnRecorder, *logSink) {
	t.Helper()
	rec, sink := &spawnRecorder{}, &logSink{}
	f := NewLoginFlows(FlowOptions{Spawn: rec.spawn, Env: []string{"HOME=/real/home", "PATH=/bin"}, Logf: sink.logf})
	f.t = fastTimings
	return f, rec, sink
}

func homeOf(term *fakeTerm) string {
	for _, kv := range term.opts.Env {
		if v, ok := strings.CutPrefix(kv, "HOME="); ok {
			return v
		}
	}
	return ""
}

func TestLoginReadsTheCredentialsFileFromAScratchHomeAndRemovesIt(t *testing.T) {
	f, rec, _ := newLogin(t)
	r, term := started(t, f, rec, "github:alice", "Visit https://claude.ai/oauth/authorize?x=1\n")
	assert.Equal(t, []string{"auth", "login", "--claudeai"}, term.args)
	home := homeOf(term)
	assert.NotEqual(t, "/real/home", home, "never the gateway's own HOME")
	assert.True(t, strings.HasPrefix(filepath.Base(home), "claude-login-"))
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".claude"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".claude", ".credentials.json"), []byte(`{"claudeAiOauth":{}}`), 0o600))

	out := submitAsync(t, f, term, r.FlowID, "code#state")
	term.emitData("Login successful!\n")
	assert.Equal(t, SubmitResult{Status: "complete", Token: `{"claudeAiOauth":{}}`}, <-out)
	_, err := os.Stat(home)
	assert.True(t, os.IsNotExist(err), "scratch HOME removed")
}

func TestLoginSuccessWithoutACredentialsFileIsAnError(t *testing.T) {
	f, rec, _ := newLogin(t)
	r, term := started(t, f, rec, "u", "Visit https://claude.ai/oauth/authorize?x=1\n")
	out := submitAsync(t, f, term, r.FlowID, "c")
	term.emitData("You’re now logged in\n")
	assert.Equal(t, SubmitResult{Status: "error", Message: "claude auth login reported success but did not produce a credentials file."}, <-out)
}

func TestLoginErrorAndExit(t *testing.T) {
	f, rec, _ := newLogin(t)
	r, term := started(t, f, rec, "u", "Visit https://claude.ai/oauth/authorize?x=1\n")
	out := submitAsync(t, f, term, r.FlowID, "c")
	term.emitData("\x1b[31mError: bad thing happened\x1b[0m\r\n")
	assert.Equal(t, SubmitResult{Status: "error", Message: "Login error: Error: bad thing happened"}, <-out)

	r, term = started(t, f, rec, "u", "Visit https://claude.ai/oauth/authorize?x=1\n")
	home := homeOf(term)
	out = submitAsync(t, f, term, r.FlowID, "c")
	term.emitData("bye\n")
	term.emitExit()
	assert.Equal(t, SubmitResult{Status: "error", Message: "claude auth login exited without completing: bye"}, <-out)
	_, err := os.Stat(home)
	assert.True(t, os.IsNotExist(err))
}

func TestLoginStartExitBeforeURLRemovesScratch(t *testing.T) {
	f, rec, _ := newLogin(t)
	_, errc, term := startAsync(t, f, rec, "u")
	home := homeOf(term)
	term.emitData("nope\n")
	term.emitExit()
	assert.EqualError(t, <-errc, "claude auth login exited before printing an authorize URL: nope")
	_, err := os.Stat(home)
	assert.True(t, os.IsNotExist(err))
}

// One live flow per subject. Every link prompt calls Start, and the chat
// facade re-issues a parked turn's prompt every few seconds; a turn missing
// both Claude credentials can anchor only one, so the other used to spawn a
// new ~150 MiB `claude` process on every resume and OOM-kill the gateway.
func TestFlowReuse(t *testing.T) {
	const urlLine = "Visit https://claude.ai/oauth/authorize?code_challenge=abc to continue\n"
	for _, mk := range []struct {
		name string
		make func(t *testing.T) (Flows, *spawnRecorder)
	}{
		{"SetupTokenFlows", func(t *testing.T) (Flows, *spawnRecorder) { f, r, _ := newSetup(t); return f, r }},
		{"LoginFlows", func(t *testing.T) (Flows, *spawnRecorder) { f, r, _ := newLogin(t); return f, r }},
	} {
		// start starts a flow and, if it spawned a process, feeds it the URL.
		start := func(t *testing.T, f Flows, rec *spawnRecorder, subject string) (FlowStart, error) {
			before := rec.count()
			res, errc := make(chan FlowStart, 1), make(chan error, 1)
			go func() {
				r, err := f.Start(context.Background(), subject)
				res <- r
				errc <- err
			}()
			time.Sleep(5 * time.Millisecond)
			if rec.count() > before {
				rec.last().emitData(urlLine)
			}
			return <-res, <-errc
		}

		t.Run(mk.name+" hands a repeated start the SAME flow, spawning once", func(t *testing.T) {
			f, rec := mk.make(t)
			first, err := start(t, f, rec, "github:alice")
			require.NoError(t, err)
			again, _ := start(t, f, rec, "github:alice")
			third, _ := start(t, f, rec, "github:alice")
			assert.Equal(t, 1, rec.count())
			assert.Equal(t, first.FlowID, again.FlowID)
			assert.Equal(t, first, third)
		})

		t.Run(mk.name+" shares one process between overlapping starts", func(t *testing.T) {
			f, rec := mk.make(t)
			a, ae, _ := startAsync(t, f, rec, "github:alice")
			b, be := make(chan FlowStart, 1), make(chan error, 1)
			go func() { r, err := f.Start(context.Background(), "github:alice"); b <- r; be <- err }()
			time.Sleep(10 * time.Millisecond)
			assert.Equal(t, 1, rec.count())
			rec.spawned[0].emitData(urlLine)
			assert.Equal(t, (<-a).FlowID, (<-b).FlowID)
			assert.NoError(t, <-ae)
			assert.NoError(t, <-be)
		})

		t.Run(mk.name+" gives a different subject its own flow", func(t *testing.T) {
			f, rec := mk.make(t)
			alice, _ := start(t, f, rec, "github:alice")
			bob, _ := start(t, f, rec, "github:bob")
			assert.Equal(t, 2, rec.count())
			assert.NotEqual(t, alice.FlowID, bob.FlowID)
		})

		t.Run(mk.name+" starts fresh once the subject's flow has exited", func(t *testing.T) {
			f, rec := mk.make(t)
			first, _ := start(t, f, rec, "github:alice")
			rec.spawned[0].emitExit()
			time.Sleep(10 * time.Millisecond)
			next, _ := start(t, f, rec, "github:alice")
			assert.Equal(t, 2, rec.count())
			assert.NotEqual(t, first.FlowID, next.FlowID)
		})

		t.Run(mk.name+" starts fresh once a code was submitted", func(t *testing.T) {
			f, rec := mk.make(t)
			first, _ := start(t, f, rec, "github:alice")
			_ = submitAsync(t, f, rec.spawned[0], first.FlowID, "code#state")
			require.Eventually(t, func() bool { return len(rec.spawned[0].writes()) > 0 }, time.Second, time.Millisecond)
			next, _ := start(t, f, rec, "github:alice")
			assert.Equal(t, 2, rec.count())
			assert.NotEqual(t, first.FlowID, next.FlowID)
		})

		t.Run(mk.name+" starts fresh after a start that failed", func(t *testing.T) {
			f, rec := mk.make(t)
			_, errc, term := startAsync(t, f, rec, "github:alice")
			term.emitExit()
			assert.Error(t, <-errc)
			retry, err := start(t, f, rec, "github:alice")
			require.NoError(t, err)
			assert.Equal(t, 2, rec.count())
			assert.Contains(t, retry.AuthorizeURL, "claude.ai/oauth/authorize")
		})
	}
}

func TestStripAnsiAndRedact(t *testing.T) {
	assert.Equal(t, "hi there", stripAnsi("\x1b]8;id=1;https://x\x07hi\x1b]8;;\x1b\\ \x1b[1;32mthere\x1b[0m\x1bM"))
	r := redactSecrets("tok sk-ant-oat01-abcdefghijklmnop end")
	assert.Equal(t, "tok sk-ant-oat01…[REDACTED len=29] end", r)
	assert.Equal(t, "short sk-ant-abc", redactSecrets("short sk-ant-abc"))
	long := strings.Repeat("é", 600)
	assert.Equal(t, strings.Repeat("é", 500)+"…", clip("  "+long+"  "))
}
