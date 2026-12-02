package livetest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

// RedirectPort is the loopback port the OAuth redirect lands on. It must stay
// 9099: the Atlassian and Google apps register exactly
// http://localhost:9099/callback, as the TypeScript harnesses did.
const RedirectPort = 9099

// Redirect is the registered OAuth redirect URI.
var Redirect = fmt.Sprintf("http://localhost:%d/callback", RedirectPort)

// approvalTimeout bounds the wait on a human: an unbounded one is
// indistinguishable from a hang and leaves the port held. Run with a
// `go test -timeout` above it when a dance may be needed.
const approvalTimeout = 5 * time.Minute

// randomState is an OAuth state value.
func randomState() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// codeWaiter holds the loopback port, waits for the OAuth redirect and hands
// back the code. The listener is opened BEFORE the browser is, so a fast
// approval cannot arrive at a closed port.
//
// Bound to loopback only (127.0.0.1, and ::1 where available, since a browser
// may resolve localhost to either) rather than every interface.
type codeWaiter struct {
	state     string
	listeners []net.Listener
	server    *http.Server
	result    chan codeResult
	once      sync.Once
}

type codeResult struct {
	code string
	err  error
}

func listenForCode(state string) (*codeWaiter, error) {
	w := &codeWaiter{state: state, result: make(chan codeResult, 1)}
	for _, addr := range []string{fmt.Sprintf("127.0.0.1:%d", RedirectPort), fmt.Sprintf("[::1]:%d", RedirectPort)} {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			continue
		}
		w.listeners = append(w.listeners, l)
	}
	if len(w.listeners) == 0 {
		return nil, fmt.Errorf("could not listen on port %d for the OAuth redirect (is another harness holding it?)", RedirectPort)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/callback", func(rw http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		rw.Header().Set("Content-Type", "text/html")
		_, _ = rw.Write([]byte("<p>Linked. You can close this tab.</p>"))
		var res codeResult
		switch {
		case q.Get("state") != w.state:
			res.err = errors.New("state mismatch")
		case q.Get("code") == "":
			reason := q.Get("error")
			if reason == "" {
				reason = "unknown"
			}
			res.err = fmt.Errorf("no code: %s", reason)
		default:
			res.code = q.Get("code")
		}
		w.once.Do(func() { w.result <- res })
	})
	w.server = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	for _, l := range w.listeners {
		go func(l net.Listener) { _ = w.server.Serve(l) }(l)
	}
	return w, nil
}

func (w *codeWaiter) wait(ctx context.Context) (string, error) {
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = w.server.Shutdown(shutdown)
	}()
	ctx, cancel := context.WithTimeout(ctx, approvalTimeout)
	defer cancel()
	select {
	case res := <-w.result:
		return res.code, res.err
	case <-ctx.Done():
		return "", errors.New("timed out waiting for the browser redirect")
	}
}

// openForApproval opens the browser rather than printing a URL to be copied:
// this blocks on a human, and a URL buried in captured test output makes the
// run look hung. The URL also goes to a temp file (not the repo — it carries
// the OAuth client_id, which is not secret but has no business being
// committed).
func openForApproval(t testing.TB, authorizeURL, label string) {
	urlFile := filepath.Join(os.TempDir(), label+"-authorize-url.txt")
	_ = os.WriteFile(urlFile, []byte(authorizeURL+"\n"), 0o600)
	// Straight to stderr as well as the test log: without -v the log would
	// only appear after the wait.
	msg := fmt.Sprintf("\nOpening your browser to approve %s access... (if nothing opens, the URL is in %s)\n", label, urlFile)
	fmt.Fprint(os.Stderr, msg)
	t.Log(msg)

	var opener string
	switch runtime.GOOS {
	case "darwin":
		opener = "open"
	case "windows":
		opener = "explorer"
	default:
		opener = "xdg-open"
	}
	if err := exec.Command(opener, authorizeURL).Run(); err != nil {
		fmt.Fprintf(os.Stderr, "Could not open a browser automatically — open the URL in %s\n", urlFile)
	}
}

// --- the refresh-token cache ---

// cacheEntry is one provider's cached grant, in the TypeScript harnesses'
// format: {"<provider>": {"refreshToken": "...", "savedAt": "<ISO time>"}}.
// It holds a REFRESH token only; access tokens expire in an hour.
type cacheEntry struct {
	RefreshToken string `json:"refreshToken"`
	SavedAt      string `json:"savedAt"`
}

// cachePath is where this run writes the cache: beside the env file in use
// (gitignored alongside it), or beside this package's .env home when none
// was found.
func (e *Env) cachePath() string {
	if e.path != "" {
		return filepath.Join(filepath.Dir(e.path), cacheFile)
	}
	return e.RepoPath(filepath.Join(filepath.Dir(envCandidates[0]), cacheFile))
}

// readCache reads one cache file; a missing or corrupt one is empty (it
// should cost one browser approval, not a failed run).
func readCache(path string) map[string]json.RawMessage {
	raw, err := os.ReadFile(path)
	if err != nil {
		return map[string]json.RawMessage{}
	}
	out := map[string]json.RawMessage{}
	if json.Unmarshal(raw, &out) != nil {
		return map[string]json.RawMessage{}
	}
	return out
}

// cachedRefreshToken is a provider's cached refresh token: this run's cache
// first, then the TypeScript harnesses' locations, so a grant cached before
// the port keeps working.
func (e *Env) cachedRefreshToken(provider string) string {
	paths := []string{e.cachePath()}
	for _, root := range e.roots {
		for _, rel := range legacyCacheCandidates {
			paths = append(paths, filepath.Join(root, rel))
		}
	}
	for _, path := range paths {
		var entry cacheEntry
		if raw, ok := readCache(path)[provider]; ok && json.Unmarshal(raw, &entry) == nil && entry.RefreshToken != "" {
			return entry.RefreshToken
		}
	}
	return ""
}

// cacheRefreshToken writes a provider's refresh token, keeping the other
// providers' entries. Atlassian ROTATES refresh tokens, so this runs on every
// refresh too: miss it and the next run silently falls back to a dance.
func (e *Env) cacheRefreshToken(t testing.TB, provider, refreshToken string) {
	if refreshToken == "" {
		return
	}
	path := e.cachePath()
	all := readCache(path)
	entry, _ := json.Marshal(cacheEntry{RefreshToken: refreshToken, SavedAt: time.Now().UTC().Format("2006-01-02T15:04:05.000Z")})
	all[provider] = entry
	body, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		t.Logf("could not encode the token cache: %v", err)
		return
	}
	// Owner-only: it is a credential sitting in a working directory.
	if err := os.WriteFile(path, append(body, '\n'), 0o600); err != nil {
		t.Logf("could not write the token cache %s: %v", path, err)
		return
	}
	_ = os.Chmod(path, 0o600)
}
