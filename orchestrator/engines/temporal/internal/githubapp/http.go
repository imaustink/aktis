// Package githubapp is the Go port of @aktis/github-app-auth: GitHub App
// authentication (App JWT, installation tokens), the dual-token delegated
// write check, the user-to-server OAuth flows (device flow, authorization
// code, refresh), the signed OAuth `state` parameter and the run identity
// mode (docs/adr/0049).
//
// Every network call takes a context and an *http.Client (nil means
// http.DefaultClient) plus the base URL to call, so tests can point it at an
// httptest.Server. Every time-dependent function takes an explicit now.
package githubapp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	// DefaultAPIURL is GitHub.com's REST API base URL.
	DefaultAPIURL = "https://api.github.com"
	// DefaultBaseURL is GitHub.com's web base URL, used by the OAuth flows.
	DefaultBaseURL = "https://github.com"

	acceptGitHubJSON = "application/vnd.github+json"
	apiVersion       = "2022-11-28"
)

// isoTime formats t the way JavaScript's Date.prototype.toISOString does
// (UTC, millisecond precision, trailing Z), so token expiry strings stay
// byte-compatible with what the TypeScript implementation stored.
func isoTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

// secondsAfter returns now plus a (possibly fractional) number of seconds,
// truncated to the millisecond as JavaScript's Date arithmetic is.
func secondsAfter(now time.Time, seconds float64) time.Time {
	ms := now.UnixMilli() + int64(seconds*1000)
	return time.UnixMilli(ms)
}

type response struct {
	status int
	body   []byte
}

func (r response) ok() bool { return r.status >= 200 && r.status < 300 }

// do sends one request and reads the whole response body. A transport error
// is returned as-is; any HTTP status is the caller's to classify.
func do(ctx context.Context, hc *http.Client, method, url string, headers map[string]string, body []byte) (response, error) {
	if hc == nil {
		hc = http.DefaultClient
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return response{}, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := hc.Do(req)
	if err != nil {
		return response{}, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return response{}, fmt.Errorf("read %s %s response: %w", method, url, err)
	}
	return response{status: res.StatusCode, body: data}, nil
}
