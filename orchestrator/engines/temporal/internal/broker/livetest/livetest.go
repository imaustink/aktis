// Package livetest is the shared plumbing for the broker's LIVE tests: the
// TestLive... functions that drive the real drivers against real Slack,
// Confluence and Google Drive tenants, and the retrieval check against a real
// Qdrant collection.
//
// Every test suite here mocks its provider, and a mock answers whatever it was
// asked. These exist because every real bug the broker has hit came from a
// shape a mock agreed to. They are the Go port of the TypeScript broker's
// scripts/ harnesses (e2e-slack.mjs, e2e-gdrive.mjs, ...).
//
// They never run by accident. A live test skips unless BOTH:
//
//   - BROKER_LIVE=1 is set in the process environment (so a developer who has
//     a .env does not hit real APIs on a plain `go test ./...`), and
//   - the credentials it needs are present (in the process environment or in
//     the .env file this package finds; see Load).
//
// CI sets neither. Values are never printed by anything here: tests report
// SHAPES, not credentials.
//
// User tokens (Atlassian 3LO, Google) come from an OAuth authorization-code
// flow over a loopback redirect (http://localhost:9099/callback, see oauth.go)
// with the refresh token cached in .oauth-cache.json, in the same format the
// TypeScript harnesses wrote, so a run needs a browser approval only when the
// cached grant is gone.
package livetest

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// GateEnv is the opt-in switch: live tests skip unless it is "1".
const GateEnv = "BROKER_LIVE"

// ExplicitEnvFile names an env file to use instead of searching.
const ExplicitEnvFile = "BROKER_LIVE_ENV"

// envCandidates are where the credentials live, relative to a checkout root,
// in preference order.
//
// The first is the home now that the TypeScript broker is gone: beside this
// package, so whoever looks for it finds it. The other two are where the
// TypeScript harnesses looked; `.env` is gitignored and survives the app's
// deletion on disk, so an existing one keeps working without a move.
var envCandidates = []string{
	"orchestrator/engines/temporal/internal/broker/livetest/.env",
	"orchestrator/apps/connection-broker/.env",
	"catalog/tools/recipe-scraper/.env",
}

// legacyCacheCandidates are where the TypeScript harnesses' token cache may
// sit, relative to a checkout root. scripts/lib/token-cache.mjs resolved its
// path two levels above scripts/, which is orchestrator/apps/ — not beside
// .env as its comment said — so both are read.
var legacyCacheCandidates = []string{
	"orchestrator/apps/.oauth-cache.json",
	"orchestrator/apps/connection-broker/.oauth-cache.json",
}

// cacheFile is the token cache's file name.
const cacheFile = ".oauth-cache.json"

// Env is the live tests' configuration: the process environment first, then
// the .env file, if one was found.
type Env struct {
	path   string
	values map[string]string
	roots  []string
}

// Load skips the test unless BROKER_LIVE=1, then finds and reads the env file.
//
// The file is searched for in this checkout first and then in the main
// checkout (a fresh worktree has no .env, since it is gitignored), at each of
// envCandidates; BROKER_LIVE_ENV names one explicitly. No file is not a skip
// by itself: every key may come from the process environment instead, and
// Require reports what is missing.
func Load(t testing.TB) *Env {
	t.Helper()
	if os.Getenv(GateEnv) != "1" {
		t.Skipf("live test: set %s=1 (and provide credentials) to run against real providers", GateEnv)
	}
	e := &Env{values: map[string]string{}, roots: checkoutRoots()}

	if explicit := os.Getenv(ExplicitEnvFile); explicit != "" {
		if _, err := os.Stat(explicit); err != nil {
			t.Fatalf("%s=%s: %v", ExplicitEnvFile, explicit, err)
		}
		e.path = explicit
	} else {
		var looked []string
		for _, root := range e.roots {
			for _, rel := range envCandidates {
				candidate := filepath.Join(root, rel)
				looked = append(looked, candidate)
				if _, err := os.Stat(candidate); err == nil && e.path == "" {
					e.path = candidate
				}
			}
		}
		if e.path == "" {
			t.Logf("no env file found (values may still come from the process environment); looked in:\n  %s",
				strings.Join(looked, "\n  "))
		}
	}
	if e.path != "" {
		values, err := parseEnvFile(e.path)
		if err != nil {
			t.Fatalf("read %s: %v", e.path, err)
		}
		e.values = values
		t.Logf("reading credentials from %s (values are never printed)", e.path)
	}
	return e
}

// Path is the env file in use, or "" when none was found.
func (e *Env) Path() string { return e.path }

// Get is a key's value: the process environment wins over the file.
func (e *Env) Get(key string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return e.values[key]
}

// GetDefault is Get with a fallback for an absent or empty key.
func (e *Env) GetDefault(key, fallback string) string {
	if v := e.Get(key); v != "" {
		return v
	}
	return fallback
}

// Require skips the test, naming every missing key at once rather than one per
// run, unless all of keys are set.
func (e *Env) Require(t testing.TB, keys ...string) {
	t.Helper()
	var missing []string
	for _, key := range keys {
		if e.Get(key) == "" {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		where := "the process environment"
		if e.path != "" {
			where += " or " + e.path
		}
		t.Skipf("live test needs these keys, absent or empty in %s: %s (see internal/broker/livetest/env.example)",
			where, strings.Join(missing, ", "))
	}
}

// RepoPath is a path inside this checkout (the first root), for committed
// files such as the sample manifests.
func (e *Env) RepoPath(rel string) string {
	if len(e.roots) == 0 {
		return rel
	}
	return filepath.Join(e.roots[0], rel)
}

var envLine = regexp.MustCompile(`^\s*([A-Z0-9_]+)\s*=\s*(.*)$`)

// parseEnvFile reads KEY=value lines exactly as scripts/lib/env.mjs did: the
// value trimmed, and one leading and one trailing quote stripped.
func parseEnvFile(path string) (map[string]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for scanner.Scan() {
		m := envLine.FindStringSubmatch(scanner.Text())
		if m == nil {
			continue
		}
		v := strings.TrimSpace(m[2])
		if v != "" && (v[0] == '"' || v[0] == '\'') {
			v = v[1:]
		}
		if v != "" && (v[len(v)-1] == '"' || v[len(v)-1] == '\'') {
			v = v[:len(v)-1]
		}
		out[m[1]] = v
	}
	return out, scanner.Err()
}

// checkoutRoots is this checkout's root, then the main checkout's when this
// is a worktree. Found by walking up from the working directory (a test runs
// in its package directory) to the first `.git`, file or directory.
func checkoutRoots() []string {
	wd, err := os.Getwd()
	if err != nil {
		return nil
	}
	own := ""
	for dir := wd; ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
			own = dir
			break
		}
		if filepath.Dir(dir) == dir {
			break
		}
	}
	if own == "" {
		return nil
	}
	roots := []string{own}
	// The parent of the shared git dir is the main checkout.
	cmd := exec.Command("git", "rev-parse", "--path-format=absolute", "--git-common-dir")
	cmd.Dir = own
	if out, err := cmd.Output(); err == nil {
		main := filepath.Dir(strings.TrimSpace(string(out)))
		if main != own && main != "." {
			roots = append(roots, main)
		}
	}
	return roots
}
