package claudeauth

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Setup-token output (confirmed empirically -- see pty.go).
var (
	tokenRe = regexp.MustCompile(`(sk-ant-oat01-[A-Za-z0-9_-]+)`)
	// The CLI's own error text for a wrong/incomplete/expired pasted code.
	// Stops at CR/LF/ESC so the captured message is a clean single line, not
	// the rest of the redrawn prompt.
	oauthErrorRe = regexp.MustCompile(`OAuth error: ([^\r\n\x1b]+)`)
)

// Login output. IMPORTANT CAVEAT (unlike the setup-token regexes, which were
// confirmed empirically against a real PTY): the exact literal
// success/error text `claude auth login --claudeai` prints is NOT confirmed
// against a real run. These are best-effort guesses at plausible CLI wording.
// Re-verify both against the actual CLI output before relying on this in
// production, and expect to adjust them once the real text is known.
var (
	loginSuccessRe = regexp.MustCompile(`(?i)(login successful|logged in successfully|successfully logged in|you(?:'|’)re now logged in|authentication successful)`)
	loginErrorRe   = regexp.MustCompile(`(?i)(login failed|authentication failed|invalid code|error:\s*[^\r\n\x1b]+)`)
)

// SetupTokenFlows drives `claude setup-token` (docs/adr/0027) via a PTY --
// it's an interactive TUI (confirmed via `claude setup-token --help`, which
// offers no non-interactive flags at all), so a plain piped subprocess won't
// work: the CLI detects a non-TTY stdout and may behave differently, and even
// if it didn't, there'd be no way to interactively supply the pasted
// authorization code partway through.
//
// On success the CLI prints the OAuth token (and saves it nowhere), which is
// SubmitResult.Token.
type SetupTokenFlows struct{ *engine }

var _ Flows = (*SetupTokenFlows)(nil)

// NewSetupTokenFlows builds SetupTokenFlows.
func NewSetupTokenFlows(o FlowOptions) *SetupTokenFlows {
	var e *engine
	e = newEngine(command{
		args:      []string{"setup-token"},
		label:     "claude setup-token",
		exitNoun:  "a token",
		exitError: "exited without producing a token",
		prepare:   func(base []string) ([]string, string, error) { return base, "", nil },
		check: func(_ *flow, flowID, out string) (SubmitResult, bool) {
			if m := tokenRe.FindStringSubmatch(out); m != nil {
				return SubmitResult{Status: "complete", Token: m[1]}, true
			}
			// On a wrong/incomplete code the CLI prints this and waits for
			// "Enter" to retry -- it neither exits nor prints a token, so
			// without this check the caller would sit through the full submit
			// timeout for the single most common failure mode (a
			// mistyped/truncated paste), which reads exactly like a hang.
			// Confirmed empirically -- treated as terminal for this flow
			// (kill and require restarting the link) rather than trying to
			// support the CLI's own in-place retry.
			if m := oauthErrorRe.FindStringSubmatch(out); m != nil {
				msg := strings.TrimSpace(m[1])
				// Diagnostic (docs/adr/0027 follow-up): lets a token-exchange
				// rejection (e.g. "Request failed with status code 400") be
				// correlated with the submitted code's shape -- to tell a
				// genuinely bad/expired code apart from one this pipeline
				// corrupted or truncated.
				e.logf("[claude-auth] submitCode OAuth error for flow %s: %s", flowID, redactSecrets(msg))
				return SubmitResult{Status: "error", Message: "OAuth error: " + msg}, true
			}
			return SubmitResult{}, false
		},
	}, o)
	return &SetupTokenFlows{e}
}

// LoginFlows drives `claude auth login --claudeai` (Claude Code's full-login
// flow, needed for "Remote Control" -- docs/adr/0027's follow-up) via a PTY.
//
// The key mechanical difference from SetupTokenFlows: `claude setup-token`
// prints its result straight to stdout, but `claude auth login --claudeai`
// instead WRITES a full credential file to `~/.claude/.credentials.json` and
// prints only a human success message. To capture that file without ever
// touching the gateway container's own real `~/.claude/.credentials.json`
// (which would silently overwrite this process's own Claude Code auth, if
// any), each flow gets its own scratch HOME under os.TempDir(), the child is
// spawned with HOME pointed at it, and the file is read back from
// `<scratchHome>/.claude/.credentials.json` once the CLI reports success --
// then the scratch directory is deleted. It is removed whenever the flow is
// reaped, whether it succeeded, errored, or was abandoned.
//
// SubmitResult.Token is that file's contents (a JSON credentials blob).
type LoginFlows struct{ *engine }

var _ Flows = (*LoginFlows)(nil)

// NewLoginFlows builds LoginFlows.
func NewLoginFlows(o FlowOptions) *LoginFlows {
	var e *engine
	e = newEngine(command{
		args:      []string{"auth", "login", "--claudeai"},
		label:     "claude auth login",
		logName:   "login ",
		exitNoun:  "success",
		exitError: "exited without completing",
		prepare: func(base []string) ([]string, string, error) {
			scratch, err := os.MkdirTemp("", "claude-login-")
			if err != nil {
				return nil, "", err
			}
			return setEnv(base, "HOME", scratch), scratch, nil
		},
		check: func(fl *flow, flowID, out string) (SubmitResult, bool) {
			if loginSuccessRe.MatchString(out) {
				raw, err := os.ReadFile(filepath.Join(fl.scratch, ".claude", ".credentials.json"))
				if err != nil {
					e.logf("[claude-auth] login: CLI reported success but no credentials file was found for flow %s: %v", flowID, err)
					return SubmitResult{Status: "error", Message: "claude auth login reported success but did not produce a credentials file."}, true
				}
				return SubmitResult{Status: "complete", Token: string(raw)}, true
			}
			if m := loginErrorRe.FindStringSubmatch(out); m != nil {
				msg := strings.TrimSpace(m[1])
				e.logf("[claude-auth] login submitCode error for flow %s: %s", flowID, redactSecrets(msg))
				return SubmitResult{Status: "error", Message: "Login error: " + msg}, true
			}
			return SubmitResult{}, false
		},
	}, o)
	return &LoginFlows{e}
}
