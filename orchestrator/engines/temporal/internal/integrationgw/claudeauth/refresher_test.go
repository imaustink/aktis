package claudeauth

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const margin = 30 * time.Minute

func msNow() int64 { return time.Now().UnixMilli() }

func blobWith(overrides map[string]any) string {
	inner := map[string]any{
		"accessToken":      "at-old",
		"refreshToken":     "rt-old",
		"expiresAt":        msNow() + 8*time.Hour.Milliseconds(),
		"scopes":           []string{"user:inference"},
		"subscriptionType": "max",
	}
	for k, v := range overrides {
		inner[k] = v
	}
	b, _ := json.Marshal(map[string]any{"claudeAiOauth": inner})
	return string(b)
}

func expiringIn(d time.Duration) string {
	return blobWith(map[string]any{"expiresAt": msNow() + d.Milliseconds()})
}

// rtFunc is a fake transport.
type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func resp(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}
}

type fetcher struct {
	calls atomic.Int32
	fn    func(*http.Request) (*http.Response, error)
}

func (f *fetcher) client() *http.Client {
	return &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		f.calls.Add(1)
		return f.fn(r)
	})}
}

func respond(status int, body string) *fetcher {
	return &fetcher{fn: func(*http.Request) (*http.Response, error) { return resp(status, body), nil }}
}

func innerOf(t *testing.T, blob string) map[string]any {
	t.Helper()
	var outer map[string]map[string]any
	require.NoError(t, json.Unmarshal([]byte(blob), &outer))
	return outer["claudeAiOauth"]
}

// fakeStore is an in-memory `login`-only Store with the read-back behaviour
// the real one has.
type fakeStore struct {
	mu      sync.Mutex
	records map[string]Record
	sets    int
	setFn   func(subject string, r Record) error // overrides the write
	list    func() ([]string, error)             // nil means not an Enumerator (see enumStore)
}

func newFakeStore(initial string) *fakeStore {
	s := &fakeStore{records: map[string]Record{}}
	if initial != "" {
		s.records["github:alice"] = Record{Kind: KindLogin, CredentialsJSON: initial, CreatedAt: "t0"}
	}
	return s
}

func (s *fakeStore) put(subject, blob string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[subject] = Record{Kind: KindLogin, CredentialsJSON: blob, CreatedAt: "t1"}
}

func (s *fakeStore) Get(_ context.Context, subject string, _ Kind) (*Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[subject]
	if !ok {
		return nil, nil
	}
	return &r, nil
}

func (s *fakeStore) Set(_ context.Context, subject string, r Record) error {
	s.mu.Lock()
	s.sets++
	fn := s.setFn
	s.mu.Unlock()
	if fn != nil {
		return fn(subject, r)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records[subject] = r
	return nil
}

func (s *fakeStore) setCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sets
}

func (s *fakeStore) WaitForCompletion(ctx context.Context, subject string, _ time.Duration, kind Kind) (*Record, error) {
	return s.Get(ctx, subject, kind)
}
func (s *fakeStore) Delete(context.Context, string, Kind) error { return nil }
func (s *fakeStore) Rekey(context.Context, string, string, Kind) (RekeyResult, error) {
	return RekeyNotFound, nil
}
func (s *fakeStore) CreateWritebackToken(context.Context, string, time.Duration) (string, string, error) {
	return "", "", errors.New("unsupported")
}
func (s *fakeStore) ResolveWritebackToken(context.Context, string) (string, error) { return "", nil }

// enumStore adds Enumerator.
type enumStore struct{ *fakeStore }

func (s enumStore) ListSubjects(context.Context, Kind) ([]string, error) {
	if s.list != nil {
		return s.list()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []string{}
	for k := range s.records {
		out = append(out, k)
	}
	return out, nil
}
func (s enumStore) SweepExpiredWritebackTokens(context.Context, time.Time, time.Duration) (int, error) {
	return 0, nil
}

func newTokens() *fetcher {
	return respond(200, `{"access_token":"at-new","refresh_token":"rt-new","expires_in":28800}`)
}

func TestNeedsRefreshAndCredentialExpiresAt(t *testing.T) {
	now := time.Now()
	assert.False(t, NeedsRefresh(expiringIn(8*time.Hour), margin, now), "leaves a comfortably valid credential alone")
	assert.True(t, NeedsRefresh(expiringIn(time.Minute), margin, now), "inside the margin")
	assert.True(t, NeedsRefresh(expiringIn(-time.Hour), margin, now), "already expired")
	// An unknown expiry is far more likely to be an expired credential than a
	// healthy one, and a needless refresh costs a round trip while a skipped
	// one costs the user a re-link.
	assert.True(t, NeedsRefresh(`{"claudeAiOauth":{"refreshToken":"rt"}}`, margin, now))

	at := time.Date(2026, 7, 28, 12, 0, 0, 0, time.UTC).UnixMilli()
	expiry := CredentialExpiresAt(blobWith(map[string]any{"expiresAt": at}))
	assert.Equal(t, "2026-07-28T12:00:00.000Z", expiry)
	assert.NotContains(t, expiry, "rt-old")
}

func TestRefreshBlobPostsTheGrantAndMergesPreservingUnrelatedFields(t *testing.T) {
	var gotURL, gotBody, gotCT string
	f := &fetcher{fn: func(r *http.Request) (*http.Response, error) {
		gotURL = r.URL.String()
		gotCT = r.Header.Get("Content-Type")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		return resp(200, `{"access_token":"at-new","refresh_token":"rt-new","expires_in":28800,"scope":"user:inference user:profile"}`), nil
	}}
	out := RefreshBlob(context.Background(), blobWith(nil), RefreshDeps{HTTPClient: f.client(), Now: func() time.Time { return time.UnixMilli(1000) }})
	require.Equal(t, StatusRefreshed, out.Status)
	assert.Equal(t, ClaudeTokenURL, gotURL)
	assert.Equal(t, "application/x-www-form-urlencoded", gotCT)
	form, err := url.ParseQuery(gotBody)
	require.NoError(t, err)
	assert.Equal(t, "refresh_token", form.Get("grant_type"))
	assert.Equal(t, "rt-old", form.Get("refresh_token"))
	assert.Equal(t, ClaudeOAuthClientID, form.Get("client_id"))

	merged := innerOf(t, out.CredentialsJSON)
	assert.Equal(t, "at-new", merged["accessToken"])
	assert.Equal(t, "rt-new", merged["refreshToken"])
	assert.Equal(t, float64(1000+28800*1000), merged["expiresAt"])
	assert.Equal(t, []any{"user:inference", "user:profile"}, merged["scopes"])
	// Fields this code has no business understanding must survive, or runs
	// get a blob subtly unlike the one `claude auth login` produces.
	assert.Equal(t, "max", merged["subscriptionType"])
	assert.Equal(t, "1970-01-01T08:00:01.000Z", out.ExpiresAt)
}

func TestRefreshBlobPreservesKeyOrderAndAFlatShape(t *testing.T) {
	flat := `{"refreshToken":"rt-old","zeta":1,"accessToken":"at-old","expiresAt":5}`
	out := RefreshBlob(context.Background(), flat, RefreshDeps{HTTPClient: newTokens().client(), Now: func() time.Time { return time.UnixMilli(0) }})
	require.Equal(t, StatusRefreshed, out.Status)
	assert.True(t, strings.HasPrefix(out.CredentialsJSON, `{"refreshToken":"rt-new","zeta":1,"accessToken":"at-new","expiresAt":28800000`), out.CredentialsJSON)
}

func TestRefreshBlobCarriesTheOldRefreshTokenForward(t *testing.T) {
	out := RefreshBlob(context.Background(), blobWith(nil), RefreshDeps{HTTPClient: respond(200, `{"access_token":"at-new","expires_in":3600}`).client()})
	assert.Equal(t, "rt-old", innerOf(t, out.CredentialsJSON)["refreshToken"])
}

func TestRefreshBlobCallsASpentRefreshTokenARejection(t *testing.T) {
	out := RefreshBlob(context.Background(), blobWith(nil), RefreshDeps{HTTPClient: respond(400, `{"error":"invalid_grant"}`).client()})
	assert.Equal(t, StatusRejected, out.Status)
	out = RefreshBlob(context.Background(), blobWith(nil), RefreshDeps{HTTPClient: respond(400, `{"error":"REFRESH_TOKEN_EXPIRED"}`).client()})
	assert.Equal(t, StatusRejected, out.Status)
}

func TestRefreshBlobCallsAnythingElseTransient(t *testing.T) {
	for _, f := range []*fetcher{respond(503, ""), respond(500, ""), respond(400, `{"error":"server_error"}`)} {
		assert.Equal(t, StatusTransient, RefreshBlob(context.Background(), blobWith(nil), RefreshDeps{HTTPClient: f.client()}).Status)
	}
	throwing := &fetcher{fn: func(*http.Request) (*http.Response, error) { return nil, errors.New("ECONNREFUSED") }}
	assert.Equal(t, StatusTransient, RefreshBlob(context.Background(), blobWith(nil), RefreshDeps{HTTPClient: throwing.client()}).Status)
}

// A 200 we cannot use must NOT be treated as a refresh: claiming success here
// would overwrite a working credential with a broken one.
func TestRefreshBlobTreatsA200WithNoUsableTokensAsTransient(t *testing.T) {
	for _, body := range []string{`{"hello":"world"}`, `{"access_token":"a"}`, `{"access_token":"a","expires_in":"soon"}`, `not json`, `[1]`} {
		assert.Equal(t, StatusTransient, RefreshBlob(context.Background(), blobWith(nil), RefreshDeps{HTTPClient: respond(200, body).client()}).Status, body)
	}
}

func TestRefreshBlobDoesNotAttemptABlobWithNoRefreshToken(t *testing.T) {
	f := newTokens()
	out := RefreshBlob(context.Background(), `{"claudeAiOauth":{"accessToken":"a"}}`, RefreshDeps{HTTPClient: f.client()})
	assert.Equal(t, StatusUnrefreshable, out.Status)
	assert.Zero(t, f.calls.Load())
}

func TestIsRefreshable(t *testing.T) {
	assert.True(t, IsRefreshable(blobWith(nil)))
	assert.False(t, IsRefreshable(`{"claudeAiOauth":{"accessToken":"a"}}`))
	assert.False(t, IsRefreshable(`{"e2e":true}`))
	assert.False(t, IsRefreshable("not json"))
}

// The activity body: the one place a stored refresh token is ever spent.

func quiet(string, ...any) {}

func TestRenewRefreshesAndPersistsBeforeReturning(t *testing.T) {
	store := newFakeStore(expiringIn(time.Minute))
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: newTokens().client(), Logf: quiet})
	res, err := r.Renew(context.Background(), "github:alice", margin, "")
	require.NoError(t, err)
	assert.Equal(t, StatusRefreshed, res.Status)
	require.NotNil(t, res.Persisted)
	assert.True(t, *res.Persisted)
	assert.Equal(t, "at-new", innerOf(t, res.CredentialsJSON)["accessToken"])
	// Persisted, because the old refresh token is dead the instant the
	// service answered -- this blob is now the only living copy.
	assert.Equal(t, 1, store.setCount())
	rec, _ := store.Get(context.Background(), "github:alice", KindLogin)
	assert.Equal(t, "rt-new", innerOf(t, rec.CredentialsJSON)["refreshToken"])
}

// The workflow may start after another refresh already rotated the token:
// refreshing from the caller's stale copy would spend a dead token.
func TestRenewReReadsTheStoreAndLeavesARefreshedCredentialAlone(t *testing.T) {
	store := newFakeStore(expiringIn(8 * time.Hour))
	f := newTokens()
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: f.client(), Logf: quiet})
	res, err := r.Renew(context.Background(), "github:alice", margin, "")
	require.NoError(t, err)
	assert.Equal(t, RenewResult{Status: StatusNotNeeded}, res)
	assert.Zero(t, f.calls.Load())
	assert.Zero(t, store.setCount())
}

func TestRenewNeverOverlapsTwoRefreshesOfOneSubject(t *testing.T) {
	store := newFakeStore(expiringIn(time.Minute))
	release := make(chan struct{})
	f := &fetcher{fn: func(*http.Request) (*http.Response, error) {
		<-release
		return resp(200, `{"access_token":"at-new","refresh_token":"rt-new","expires_in":28800}`), nil
	}}
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: f.client(), Logf: quiet})
	results := make(chan RenewResult, 2)
	for i := 0; i < 2; i++ {
		go func() {
			res, _ := r.Renew(context.Background(), "github:alice", margin, "")
			results <- res
		}()
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	a, b := <-results, <-results
	// The second waited for the first, re-read the store, and found it fresh.
	assert.Equal(t, int32(1), f.calls.Load())
	assert.ElementsMatch(t, []RefreshStatus{StatusRefreshed, StatusNotNeeded}, []RefreshStatus{a.Status, b.Status})
}

// Callers refused with one access token (several runs of one subject, or
// several proxy replicas) each queue a forced refresh. The check that the
// stored token is still the refused one happens inside the serialization, so
// the queued ones find it replaced and the login rotates once.
func TestRenewForcedByOneRefusedTokenRotatesOnce(t *testing.T) {
	store := newFakeStore(expiringIn(8 * time.Hour))
	release := make(chan struct{})
	f := &fetcher{fn: func(*http.Request) (*http.Response, error) {
		<-release
		return resp(200, `{"access_token":"at-new","refresh_token":"rt-new","expires_in":28800}`), nil
	}}
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: f.client(), Logf: quiet})
	rejected := AccessTokenFingerprint("at-old")
	results := make(chan RenewResult, 3)
	for i := 0; i < 3; i++ {
		go func() {
			res, _ := r.Renew(context.Background(), "github:alice", margin, rejected)
			results <- res
		}()
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	got := []RefreshStatus{(<-results).Status, (<-results).Status, (<-results).Status}
	assert.Equal(t, int32(1), f.calls.Load())
	assert.ElementsMatch(t, []RefreshStatus{StatusRefreshed, StatusNotNeeded, StatusNotNeeded}, got)

	// A fingerprint of any other token forces nothing.
	res, _ := r.Renew(context.Background(), "github:alice", margin, AccessTokenFingerprint("at-guess"))
	assert.Equal(t, StatusNotNeeded, res.Status)
	assert.Equal(t, int32(1), f.calls.Load())
}

func TestHoldsAccessTokenFingerprint(t *testing.T) {
	blob := blobWith(nil)
	assert.True(t, HoldsAccessTokenFingerprint(blob, AccessTokenFingerprint("at-old")))
	assert.False(t, HoldsAccessTokenFingerprint(blob, AccessTokenFingerprint("at-new")))
	assert.False(t, HoldsAccessTokenFingerprint(blob, ""))
	assert.False(t, HoldsAccessTokenFingerprint(blob, "at-old"))
	assert.Empty(t, AccessTokenFingerprint(""))
}

func TestRenewLeavesTheStoredCredentialUnchangedWhenARefreshFails(t *testing.T) {
	store := newFakeStore(expiringIn(time.Minute))
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: respond(503, "").client(), Logf: quiet})
	res, _ := r.Renew(context.Background(), "github:alice", margin, "")
	assert.Equal(t, StatusTransient, res.Status)
	assert.Zero(t, store.setCount())
}

// Deleting here would let a refresh-endpoint hiccup that merely looked like a
// rejection cost a working link; the orchestrator's re-auth path owns
// invalidation.
func TestRenewDoesNotDeleteARejectedCredential(t *testing.T) {
	store := newFakeStore(expiringIn(-time.Hour))
	sink := &logSink{}
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: respond(400, `{"error":"invalid_grant"}`).client(), Logf: sink.logf})
	res, _ := r.Renew(context.Background(), "github:alice", margin, "")
	assert.Equal(t, StatusRejected, res.Status)
	rec, _ := store.Get(context.Background(), "github:alice", KindLogin)
	assert.NotNil(t, rec)
	assert.Contains(t, sink.joined(), "rejected")
}

// Set swallows its own storage errors by design, so a silent drop would be
// indistinguishable from success -- and it is the one outcome that destroys
// the link, because the old refresh token is already spent.
func TestRenewShoutsAndStillReturnsTheLiveBlobWhenItWillNotPersist(t *testing.T) {
	store := newFakeStore(expiringIn(time.Minute))
	store.setFn = func(string, Record) error { return nil } // silently drops it
	sink := &logSink{}
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: newTokens().client(), Logf: sink.logf})
	res, _ := r.Renew(context.Background(), "github:alice", margin, "")
	assert.Equal(t, StatusRefreshed, res.Status)
	require.NotNil(t, res.Persisted)
	assert.False(t, *res.Persisted)
	assert.Equal(t, "at-new", innerOf(t, res.CredentialsJSON)["accessToken"])
	assert.Contains(t, sink.joined(), "STORED-BUT-UNVERIFIED")
	assert.Contains(t, sink.joined(), "need re-linking")
	assert.NotContains(t, sink.joined(), "rt-new", "never logs token material")
	assert.NotContains(t, sink.joined(), "at-new")
}

func TestRenewStillReturnsTheLiveBlobWhenPersistingFails(t *testing.T) {
	store := newFakeStore(expiringIn(time.Minute))
	store.setFn = func(string, Record) error { return errors.New("API server unreachable") }
	sink := &logSink{}
	r := NewRenewer(RenewerOptions{Store: store, HTTPClient: newTokens().client(), Logf: sink.logf})
	res, _ := r.Renew(context.Background(), "github:alice", margin, "")
	assert.Equal(t, StatusRefreshed, res.Status)
	require.NotNil(t, res.Persisted)
	assert.False(t, *res.Persisted)
	assert.Equal(t, "rt-new", innerOf(t, res.CredentialsJSON)["refreshToken"])
	assert.Contains(t, sink.joined(), "FAILED TO PERSIST")
}

func TestRenewIsInertWhenDisabledAndForAMissingSubject(t *testing.T) {
	f := newTokens()
	off := NewRenewer(RenewerOptions{Store: newFakeStore(expiringIn(-time.Hour)), Disabled: true, HTTPClient: f.client(), Logf: quiet})
	res, _ := off.Renew(context.Background(), "github:alice", margin, "")
	assert.Equal(t, RenewResult{Status: StatusDisabled}, res)

	empty := NewRenewer(RenewerOptions{Store: newFakeStore(""), HTTPClient: f.client(), Logf: quiet})
	res, _ = empty.Renew(context.Background(), "github:nobody", margin, "")
	assert.Equal(t, RenewResult{Status: StatusMissing}, res)
	assert.Zero(t, f.calls.Load())
}

// The sweep is what keeps an UNUSED link alive. Refresh-on-read cannot: it
// only fires when something reads, and a refresh token is not valid forever.

func TestDueListsCredentialsInsideTheSweepMargin(t *testing.T) {
	store := enumStore{newFakeStore("")}
	store.put("github:stale", expiringIn(time.Hour))
	store.put("github:healthy", expiringIn(40*time.Hour))
	store.put("github:seeded", `{"e2e":true}`)
	r := NewRenewer(RenewerOptions{Store: store, Logf: quiet})
	got, err := r.Due(context.Background(), 4*time.Hour)
	require.NoError(t, err)
	assert.Equal(t, SweepListing{Kind: SweepListed, Examined: 3, Due: []string{"github:stale"}, Unrefreshable: 1}, got)
}

// A list that failed is not an empty store. Reading it as one is how a sweep
// does nothing forever while looking perfectly healthy.
func TestDueReportsAFailedListing(t *testing.T) {
	store := enumStore{newFakeStore("")}
	store.list = func() ([]string, error) { return nil, errors.New("API server unreachable") }
	r := NewRenewer(RenewerOptions{Store: store, Logf: quiet})
	got, _ := r.Due(context.Background(), 4*time.Hour)
	assert.Equal(t, SweepListing{Kind: SweepFailed, Detail: "API server unreachable"}, got)
}

func TestDueStandsDownWhenTheStoreCannotEnumerateOrRefreshIsOff(t *testing.T) {
	got, _ := NewRenewer(RenewerOptions{Store: newFakeStore(""), Logf: quiet}).Due(context.Background(), 4*time.Hour)
	assert.Equal(t, SweepStop, got.Kind)
	assert.Contains(t, got.Reason, "cannot enumerate")

	got, _ = NewRenewer(RenewerOptions{Store: enumStore{newFakeStore("")}, Disabled: true, Logf: quiet}).Due(context.Background(), 4*time.Hour)
	assert.Equal(t, SweepStop, got.Kind)
	assert.Contains(t, got.Reason, "disabled")
}

// The read path: never refreshes itself, only through the serializer (the
// subject's Temporal workflow).

type fakeSerializer struct {
	calls    atomic.Int32
	margins  []time.Duration
	rejected []string
	mu       sync.Mutex
	fn       func() (string, error)
}

func (s *fakeSerializer) Refresh(_ context.Context, _ string, m time.Duration, rejected string) (string, error) {
	s.calls.Add(1)
	s.mu.Lock()
	s.margins = append(s.margins, m)
	s.rejected = append(s.rejected, rejected)
	s.mu.Unlock()
	if s.fn == nil {
		return "", nil
	}
	return s.fn()
}

func TestEnsureFreshServesAHealthyCredentialWithoutLeavingTheProcess(t *testing.T) {
	original := expiringIn(8 * time.Hour)
	s := &fakeSerializer{}
	f := NewRefresher(RefresherOptions{Store: newFakeStore(original), Serializer: s, Logf: quiet})
	got, err := f.EnsureFresh(context.Background(), "github:alice")
	require.NoError(t, err)
	assert.Equal(t, original, got)
	assert.Zero(t, s.calls.Load())
}

func TestEnsureFreshHandsADueCredentialToTheSerializerThenServesTheStore(t *testing.T) {
	store := newFakeStore(expiringIn(time.Minute))
	fresh := blobWith(map[string]any{"accessToken": "at-new"})
	s := &fakeSerializer{fn: func() (string, error) {
		store.put("github:alice", fresh)
		return "", nil
	}}
	f := NewRefresher(RefresherOptions{Store: store, Serializer: s, Margin: margin, Logf: quiet})
	got, _ := f.EnsureFresh(context.Background(), "github:alice")
	assert.Equal(t, fresh, got)
	assert.Equal(t, []time.Duration{margin}, s.margins)
}

// The refresh rotated the token but the store would not take the result: the
// blob the serializer hands back is the only live copy.
func TestEnsureFreshServesTheBlobTheSerializerHandsBack(t *testing.T) {
	live := blobWith(map[string]any{"accessToken": "at-live"})
	f := NewRefresher(RefresherOptions{Store: newFakeStore(expiringIn(time.Minute)), Serializer: &fakeSerializer{fn: func() (string, error) { return live, nil }}, Logf: quiet})
	got, _ := f.EnsureFresh(context.Background(), "github:alice")
	assert.Equal(t, live, got)
}

func TestEnsureFreshCollapsesConcurrentCallersOntoOneRefresh(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	s := &fakeSerializer{fn: func() (string, error) {
		started <- struct{}{}
		<-release
		return "", nil
	}}
	f := NewRefresher(RefresherOptions{Store: newFakeStore(expiringIn(time.Minute)), Serializer: s, Logf: quiet})
	out := make(chan string, 2)
	for i := 0; i < 2; i++ {
		go func() {
			b, _ := f.EnsureFresh(context.Background(), "github:alice")
			out <- b
		}()
	}
	<-started
	time.Sleep(20 * time.Millisecond) // let the second caller join
	close(release)
	a, b := <-out, <-out
	assert.Equal(t, int32(1), s.calls.Load())
	assert.Equal(t, a, b)
}

// An unserialized local refresh is the rotation race itself, so a refresh
// that cannot be reached costs a renewal, never the link.
func TestEnsureFreshServesTheStoredCredentialLoudlyWhenTheRefreshIsUnreachable(t *testing.T) {
	original := expiringIn(time.Minute)
	store := newFakeStore(original)
	sink := &logSink{}
	f := NewRefresher(RefresherOptions{Store: store, Serializer: &fakeSerializer{fn: func() (string, error) {
		return "", errors.New("14 UNAVAILABLE: connection refused")
	}}, Logf: sink.logf})
	got, _ := f.EnsureFresh(context.Background(), "github:alice")
	assert.Equal(t, original, got)
	assert.Zero(t, store.setCount())
	assert.Contains(t, sink.joined(), "REFRESH UNAVAILABLE for github:alice")
	assert.Contains(t, sink.joined(), "connection refused")
}

func TestEnsureFreshDoesNotAskToRefreshABlobWithNoRefreshToken(t *testing.T) {
	seeded := `{"e2e":true}`
	s := &fakeSerializer{}
	f := NewRefresher(RefresherOptions{Store: newFakeStore(seeded), Serializer: s, Logf: quiet})
	got, _ := f.EnsureFresh(context.Background(), "github:alice")
	assert.Equal(t, seeded, got)
	assert.Zero(t, s.calls.Load())
}

func TestEnsureFreshIsInertWhenDisabledAndForAMissingSubject(t *testing.T) {
	original := expiringIn(-time.Hour)
	s := &fakeSerializer{}
	off := NewRefresher(RefresherOptions{Store: newFakeStore(original), Serializer: s, Disabled: true, Logf: quiet})
	got, _ := off.EnsureFresh(context.Background(), "github:alice")
	assert.Equal(t, original, got)

	empty := NewRefresher(RefresherOptions{Store: newFakeStore(""), Serializer: s, Logf: quiet})
	got, _ = empty.EnsureFresh(context.Background(), "github:nobody")
	assert.Empty(t, got)
	assert.Zero(t, s.calls.Load())
}

// A refused access token forces a refresh only while it is the stored one;
// a caller that doesn't know it (or knows an older one) forces nothing.
func TestForceFreshRefreshesOnlyTheStoredRefusedToken(t *testing.T) {
	store := newFakeStore(expiringIn(8 * time.Hour))
	fresh := blobWith(map[string]any{"accessToken": "at-new"})
	s := &fakeSerializer{fn: func() (string, error) {
		store.put("github:alice", fresh)
		return "", nil
	}}
	f := NewRefresher(RefresherOptions{Store: store, Serializer: s, Margin: margin, Logf: quiet})

	for _, rejected := range []string{"", "at-guess", "at-ol"} {
		got, err := f.ForceFresh(context.Background(), "github:alice", rejected)
		require.NoError(t, err)
		assert.Contains(t, got, `"at-old"`, rejected)
	}
	assert.Zero(t, s.calls.Load())

	got, err := f.ForceFresh(context.Background(), "github:alice", "at-old")
	require.NoError(t, err)
	assert.Equal(t, fresh, got)
	require.Equal(t, []time.Duration{margin}, s.margins)
	require.Equal(t, []string{AccessTokenFingerprint("at-old")}, s.rejected)

	// Another caller refused with the same, now replaced, token gets the new
	// one without a second refresh.
	got, _ = f.ForceFresh(context.Background(), "github:alice", "at-old")
	assert.Equal(t, fresh, got)
	assert.EqualValues(t, 1, s.calls.Load())

	// Refresh off: nothing is forced.
	off := NewRefresher(RefresherOptions{Store: store, Serializer: s, Disabled: true, Logf: quiet})
	_, _ = off.ForceFresh(context.Background(), "github:alice", "at-new")
	assert.EqualValues(t, 1, s.calls.Load())
}
