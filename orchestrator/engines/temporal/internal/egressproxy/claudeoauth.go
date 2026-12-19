package egressproxy

// claudeOAuth: a claude.ai login (Claude Code's `~/.claude/.credentials.json`)
// that the proxy holds and renews, so the agent pod only ever holds a
// placeholder copy (docs/adr/0065 §5, core-controller's
// api/v1alpha2/egress_claudeoauth.go).
//
// What the pod has: the same file with placeholder access and refresh tokens
// and an expiresAt in 2100, so the CLI never refreshes. What the proxy does:
//
//   - sets the real access token on requests that present the placeholder,
//     and only those: Remote Control also authenticates some requests with
//     session tokens of its own, which pass untouched;
//   - answers a refresh the CLI sends anyway (POST /v1/oauth/token with the
//     refresh placeholder) itself, with placeholders: the placeholder is
//     never forwarded, and the real refresh token is never spent by the pod;
//   - refreshes the real login when it nears expiry. Anthropic rotates the
//     refresh token on every refresh, so exactly one party may spend it:
//       - secretKeyRef: the proxy, under a lease annotation per Secret key
//         taken with a resourceVersion-conditional update (so concurrent
//         runs and proxy replicas refresh once), then writes the rotated
//         login back before releasing it;
//       - identityProvider: the integration gateway, which already
//         serializes refreshes per subject (its claudeCredentialRefresh
//         workflow) and sweeps idle links. The proxy asks it for a fresh copy
//         with the run's credential grant, and never refreshes that login
//         itself;
//   - strips the real token from response headers and non-streaming bodies.
//
// Tokens are never set in a URL or a request body: a request whose query
// carries a placeholder is refused, and a body is forwarded as sent (a
// placeholder echoed into a prompt must not come back as the real token).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

type egressClaudeOAuth struct {
	SecretKeyRef     *secretKeySelector `json:"secretKeyRef"`
	IdentityProvider string             `json:"identityProvider"`
}

// Claude Code's OAuth client, as its CLI ships it (TOKEN_URL and CLIENT_ID of
// @anthropic-ai/claude-code 2.1.322, the runtime image's pinned version).
const (
	ClaudeTokenURL = "https://platform.claude.com/v1/oauth/token"
	ClaudeClientID = "9d1c250a-e61b-44d9-88ed-5944d1962f5e"
)

// claudeTokenPath is the token endpoint's path on every origin Claude Code
// has used for it (platform.claude.com now, console.anthropic.com before).
const claudeTokenPath = "/v1/oauth/token"

// The run's credential grant (core-controller ClaudeCredentialGrantEnvs):
// where and with what the proxy asks the gateway for a linked login.
const (
	claudeGrantURLEnv   = "CLAUDE_CREDENTIALS_WRITEBACK_URL"
	claudeGrantTokenEnv = "CLAUDE_CREDENTIALS_WRITEBACK_TOKEN"
)

const (
	// claudeRefreshMargin: a login expiring sooner is renewed before use. Below
	// the gateway's own read-path margin (30m), so asking it always refreshes.
	claudeRefreshMargin = 10 * time.Minute
	// claudeRecheck: a cached login is re-read at least this often, so a
	// Secret rotated by hand (or by another replica) is picked up.
	claudeRecheck = 5 * time.Minute
	// claudeAskEvery throttles asking the gateway again for a login it could
	// not renew, and retrying a Secret login whose refresh failed.
	claudeAskEvery = 30 * time.Second
	// claudeLeaseDuration bounds how long a refresh may hold a Secret's lease.
	// It covers the whole exchange and write-back that follow the lease
	// (each on its own budget) plus claudeLeaseSkew, so the lease cannot
	// lapse, by another replica's clock, while the Secret still holds the
	// refresh token this replica is spending.
	claudeLeaseDuration = claudeExchangeBudget + claudeWriteBackBudget + claudeLeaseSkew
	// claudeLeaseSkew is the margin a lease keeps for clock skew between
	// replicas and for the API server's latency on the lease write itself.
	claudeLeaseSkew = time.Minute
	// claudeLeaseWait is how long a load waits for another replica's refresh
	// before serving what the Secret holds: that refresh's exchange and
	// write-back, and a little more. Shorter than claudeLeaseDuration, so a
	// request is not held for the lease's skew margin.
	claudeLeaseWait = claudeExchangeBudget + claudeWriteBackBudget + 10*time.Second
	// claudeRepairLease is how long a replica holds a login's lease after it
	// refreshed the login but could not write it back. The Secret's refresh
	// token is spent, so no other replica may refresh it. A background retry
	// of the write (every claudeAskEvery) extends it until the write lands.
	claudeRepairLease = claudeRecheck
	// claudeExchangeBudget is how long the refresh-token exchange may take
	// once the lease is held, on its own clock: whatever the wait for the
	// lease left of the load's budget, a token Anthropic rotates is read.
	claudeExchangeBudget = 30 * time.Second
	// claudeWriteBackBudget is how long writing a rotated login back may take,
	// on its own clock: by then the old refresh token is spent.
	claudeWriteBackBudget = 30 * time.Second
	// claudeGatewayBudget is how long asking the integration gateway for a
	// linked login may take. Well above the gateway's own wait for the
	// refresh it runs (runs.DefaultRefreshWait, 30s), so a refresh that
	// lands late in that wait is still read, rather than dropped by the
	// proxy's shared client (30s) and then throttled for claudeAskEvery.
	claudeGatewayBudget = 60 * time.Second
	// claudeRepairStuckAfter: a background write-back that has failed this
	// many times in a row is logged at Error and counted
	// (aktis_egress_claude_repairs_stuck_total), once, so a Secret that
	// needs fixing by hand gets noticed. The retry goes on.
	claudeRepairStuckAfter = 10
	// claudeLinkedIdle: a run's linked login not used for this long is
	// dropped from memory (its run is over, or it re-reads it from its
	// credential Secret). Longer than claudeRecheck, so a live run that
	// keeps working keeps its entry.
	claudeLinkedIdle = 30 * time.Minute
	// ClaudeLeaseAnnotationPrefix, followed by a digest of the Secret key,
	// marks the login under that key that a proxy is refreshing: "<holder>
	// <unix ms until>", with " repair" appended while the holder retries
	// writing back a login it refreshed (claudeRepairLease). One lease per
	// key: a Secret may hold several logins, each refreshed on its own.
	ClaudeLeaseAnnotationPrefix = "egress.aktis.ai/claude-refresh-lease-"
	// claudePlaceholderTTL is the expires_in of a placeholder refresh answer.
	claudePlaceholderTTL = 365 * 24 * time.Hour
	// maxClaudeTokenBody bounds a token request body the proxy reads.
	maxClaudeTokenBody = 64 << 10
)

func claudeOAuthID(namespace string, c egressClaudeOAuth) string {
	if c.IdentityProvider != "" {
		return "idp-" + c.IdentityProvider
	}
	if c.SecretKeyRef != nil {
		return "secret-" + placeholderDigest(namespace+"/"+c.SecretKeyRef.Name+"/"+c.SecretKeyRef.Key)
	}
	return ""
}

func claudeOAuthPlaceholder(namespace string, c egressClaudeOAuth) string {
	return PlaceholderPrefix + "claudeoauth-" + claudeOAuthID(namespace, c)
}

func claudeOAuthRefreshPlaceholder(namespace string, c egressClaudeOAuth) string {
	return PlaceholderPrefix + "claudeoauth-refresh-" + claudeOAuthID(namespace, c)
}

// SecretWriter is the Store capability a secretKeyRef login's refresh needs:
// uncached reads with a resourceVersion and conditional updates. A Store
// without it (tests only: K8sStore has it) serves such a login as stored and
// never refreshes it. Whether the proxy may actually write a given Secret is
// RBAC's (egress.writableSecrets): a lease refused as Forbidden is reported
// as that configuration error.
type SecretWriter interface {
	SecretObject(ctx context.Context, namespace, name string) (*corev1.Secret, error)
	// UpdateSecret fails with a Conflict when the resourceVersion is stale.
	UpdateSecret(ctx context.Context, s *corev1.Secret) (*corev1.Secret, error)
}

// claudeLogin is one parsed credentials file. raw never leaves the proxy.
type claudeLogin struct {
	raw          string
	accessToken  string
	refreshToken string
	expiresAt    time.Time // zero: unknown
	scopes       []string
	fetched      time.Time
	// from is the refresh token this proxy rotated away to get this login
	// (empty for a login it only read). A Secret that still holds it never
	// got this login written back.
	from string
}

// parseClaudeLogin reads a credentials file: nested under claudeAiOauth, or
// flat.
func parseClaudeLogin(raw string) (*claudeLogin, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &root); err != nil || root == nil {
		return nil, errors.New("not a credentials file")
	}
	inner := root
	if v, ok := root["claudeAiOauth"]; ok {
		inner = nil
		if err := json.Unmarshal(v, &inner); err != nil || inner == nil {
			return nil, errors.New("claudeAiOauth is not an object")
		}
	}
	l := &claudeLogin{raw: raw}
	_ = json.Unmarshal(inner["accessToken"], &l.accessToken)
	_ = json.Unmarshal(inner["refreshToken"], &l.refreshToken)
	_ = json.Unmarshal(inner["scopes"], &l.scopes)
	var exp any
	if json.Unmarshal(inner["expiresAt"], &exp) == nil {
		var ms float64
		switch v := exp.(type) {
		case float64:
			ms = v
		case string:
			ms, _ = strconv.ParseFloat(strings.TrimSpace(v), 64)
		}
		if ms > 0 && !math.IsInf(ms, 0) {
			l.expiresAt = time.UnixMilli(int64(ms))
		}
	}
	if l.accessToken == "" {
		return nil, errors.New("credentials file has no accessToken")
	}
	return l, nil
}

// usable: a login that still authenticates (unknown expiry counts as
// usable; Anthropic's 401 then says otherwise).
func (l *claudeLogin) usable(now time.Time) bool {
	return l != nil && (l.expiresAt.IsZero() || now.Before(l.expiresAt))
}

// due: inside the margin of expiry, or of unknown expiry.
func (l *claudeLogin) due(now time.Time) bool {
	return l.expiresAt.IsZero() || !now.Before(l.expiresAt.Add(-claudeRefreshMargin))
}

// mergeClaudeRefresh is raw with new tokens and expiry, every other field
// kept (subscription type, rate-limit tier, MCP entries...).
func mergeClaudeRefresh(raw, access, refresh string, expiresAt time.Time, scopes []string) (string, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return "", err
	}
	nested := false
	inner := root
	if v, ok := root["claudeAiOauth"]; ok {
		nested = true
		if err := json.Unmarshal(v, &inner); err != nil {
			return "", err
		}
	}
	set := func(k string, v any) {
		b, _ := json.Marshal(v)
		inner[k] = b
	}
	set("accessToken", access)
	set("refreshToken", refresh)
	set("expiresAt", expiresAt.UnixMilli())
	if len(scopes) > 0 {
		set("scopes", scopes)
	}
	if nested {
		b, _ := json.Marshal(inner)
		root["claudeAiOauth"] = b
	}
	b, err := json.Marshal(root)
	return string(b), err
}

type claudeFlight struct {
	done  chan struct{}
	login *claudeLogin
	err   error
}

// claudeLogins resolves and renews claudeOAuth logins for runs.
type claudeLogins struct {
	store    Store
	writer   SecretWriter
	http     *http.Client
	now      func() time.Time
	tokenURL string
	clientID string
	// gatewayURL, when set, replaces the URL of a run's credential grant (an
	// in-cluster address for the integration gateway).
	gatewayURL string
	holder     string
	metrics    *Metrics
	log        *slog.Logger

	mu      sync.Mutex
	cache   map[string]*claudeLogin
	flights map[string]*claudeFlight
	force   map[string]bool
	asked   map[string]time.Time
	// rejected is the access token a 401 came back for, per login; forcedAt
	// when a 401 last made a Secret login refresh. Together they keep a
	// route that answers 401 to a fresh token from rotating the login on
	// every request.
	rejected map[string]string
	forcedAt map[string]time.Time
	// forcedFresh is the access token a 401-forced refresh of a Secret login
	// produced. A 401 on that token too says the route wants something else,
	// so it forces nothing more; the login is refreshed again only when due.
	forcedFresh map[string]string
	// failedAt is when a Secret login's refresh last failed: until
	// claudeAskEvery has passed, the cached login is served as it is rather
	// than re-read, re-leased and refreshed again on every request.
	failedAt map[string]time.Time
	// used is when each login was last asked for; swept is the last sweep of
	// idle linked logins.
	used  map[string]time.Time
	swept time.Time
	// repairing marks Secret logins with a background write-back retry
	// running; repairEvery is its interval.
	repairing   map[string]bool
	repairEvery time.Duration
}

func newClaudeLogins(cfg Config, st Store, hc *http.Client, metrics *Metrics, log *slog.Logger) *claudeLogins {
	c := &claudeLogins{
		store: st, http: hc, now: time.Now, tokenURL: cfg.ClaudeTokenURL, clientID: cfg.ClaudeClientID,
		gatewayURL: cfg.ClaudeCredentialURL, holder: cfg.Holder, metrics: metrics, log: log,
		cache: map[string]*claudeLogin{}, flights: map[string]*claudeFlight{}, force: map[string]bool{}, asked: map[string]time.Time{},
		rejected: map[string]string{}, forcedAt: map[string]time.Time{}, forcedFresh: map[string]string{}, failedAt: map[string]time.Time{}, used: map[string]time.Time{},
		repairing: map[string]bool{}, repairEvery: claudeAskEvery,
	}
	if w, ok := st.(SecretWriter); ok {
		c.writer = w
	}
	if c.tokenURL == "" {
		c.tokenURL = ClaudeTokenURL
	}
	if c.clientID == "" {
		c.clientID = ClaudeClientID
	}
	if c.holder == "" {
		c.holder = "egress-proxy"
	}
	// One holder per process, not per pod: a container restart keeps the
	// pod name, and a restarted proxy must not take a lease its previous
	// process left mid-exchange for its own and spend the same refresh
	// token again. Lease values split on spaces, so none in the holder.
	c.holder = strings.Join(strings.Fields(c.holder), "_") + "/" + processNonce()
	return c
}

// processNonce tells this process's leases from a restarted container's.
func processNonce() string {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(b)
}

// key names a login: a Secret key is one login for every run; a linked login
// is the run's own (its grant names the subject).
func claudeKey(run *agentRun, cand *authCandidate) string {
	c := cand.auth.ClaudeOAuth
	if c.SecretKeyRef != nil {
		return "secret|" + cand.namespace + "/" + c.SecretKeyRef.Name + "/" + c.SecretKeyRef.Key
	}
	return "idp|" + run.Metadata.Namespace + "/" + run.Metadata.Name + "|" + c.IdentityProvider
}

func (c *claudeLogins) accessToken(ctx context.Context, creds *credentials, run *agentRun, rev *agentRevision, cand *authCandidate) (string, error) {
	l, err := c.get(ctx, creds, run, rev, cand)
	if err != nil {
		return "", err
	}
	return l.accessToken, nil
}

// invalidate makes the next use re-read the login and renew it, after token
// got a 401. The cached login stays, to be served while a failed refresh
// backs off.
func (c *claudeLogins) invalidate(key, token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.force[key] = true
	c.rejected[key] = token
}

// forceRefresh decides whether a 401 should make a Secret login refresh even
// though it isn't due: only if the stored access token is the one the 401
// was for (another replica, or a hand rotation, may already have replaced
// it) and no 401 forced a refresh of this login in the last claudeAskEvery.
func (c *claudeLogins) forceRefresh(key, stored string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rejected, ok := c.rejected[key]; ok && rejected != stored {
		return false
	}
	if c.forcedFresh[key] == stored {
		return false
	}
	now := c.now()
	if now.Sub(c.forcedAt[key]) < claudeAskEvery {
		return false
	}
	c.forcedAt[key] = now
	return true
}

// sweepLocked drops linked logins (one per run) not asked for in
// claudeLinkedIdle, with everything kept about them, so a replica holds
// neither finished runs' logins nor a map that grows by one per run. Secret
// logins are a handful, shared by every run, and stay. Callers hold c.mu.
func (c *claudeLogins) sweepLocked(now time.Time) {
	if now.Sub(c.swept) < claudeLinkedIdle/2 {
		return
	}
	c.swept = now
	for key, last := range c.used {
		if !strings.HasPrefix(key, "idp|") || now.Sub(last) < claudeLinkedIdle {
			continue
		}
		if _, flying := c.flights[key]; flying {
			continue
		}
		delete(c.used, key)
		delete(c.cache, key)
		delete(c.force, key)
		delete(c.asked, key)
		delete(c.rejected, key)
		delete(c.forcedAt, key)
		delete(c.forcedFresh, key)
		delete(c.failedAt, key)
	}
}

// get is the login for cand, renewed when due; concurrent callers for one
// login share one load.
func (c *claudeLogins) get(ctx context.Context, creds *credentials, run *agentRun, rev *agentRevision, cand *authCandidate) (*claudeLogin, error) {
	key := claudeKey(run, cand)
	now := c.now()
	c.mu.Lock()
	c.sweepLocked(now)
	c.used[key] = now
	prev := c.cache[key]
	fresh := prev != nil && !c.force[key] && !prev.due(now) && now.Sub(prev.fetched) < claudeRecheck
	// After a failed refresh, even a due or 401-forced login waits
	// claudeAskEvery before the next attempt.
	backingOff := now.Sub(c.failedAt[key]) < claudeAskEvery
	if prev != nil && (fresh || backingOff) {
		c.mu.Unlock()
		return prev, nil
	}
	if f, ok := c.flights[key]; ok {
		c.mu.Unlock()
		select {
		case <-f.done:
			return f.login, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	force := c.force[key]
	f := &claudeFlight{done: make(chan struct{})}
	c.flights[key] = f
	c.mu.Unlock()

	// Detached from the request: a client that goes away must not abandon a
	// refresh halfway (the rotated token would be lost).
	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claudeLeaseDuration)
	if cand.auth.ClaudeOAuth.SecretKeyRef != nil {
		f.login, f.err = c.loadSecret(lctx, key, cand.namespace, *cand.auth.ClaudeOAuth.SecretKeyRef, prev, force)
	} else {
		f.login, f.err = c.loadLinked(lctx, creds, key, run, rev, cand.auth.ClaudeOAuth.IdentityProvider, prev, force)
	}
	cancel()

	c.mu.Lock()
	delete(c.flights, key)
	if f.err != nil && readFailure(f.err) && prev.usable(c.now()) {
		// An API server that cannot be read does not take away a login that
		// still works: serve it to this caller and every waiter, and wait
		// claudeAskEvery before reading again. A login that is gone (its
		// Secret, key or the run's link removed) is not served on.
		c.log.Warn("claudeOAuth: could not reload a login; serving the cached one", "login", key, "retryAfter", claudeAskEvery.String(), "error", f.err.Error())
		c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "reload", "outcome", "failed")
		f.login, f.err = prev, nil
		c.failedAt[key] = c.now()
	} else if f.err == nil {
		c.cache[key] = f.login
		delete(c.force, key)
		delete(c.rejected, key)
	}
	c.mu.Unlock()
	close(f.done)
	return f.login, f.err
}

func (c *claudeLogins) parse(raw, source string) (*claudeLogin, error) {
	l, err := parseClaudeLogin(strings.TrimSpace(raw))
	if err != nil {
		return nil, &credentialError{msg: fmt.Sprintf("claudeOAuth %s: %v", source, err), cause: err}
	}
	l.fetched = c.now()
	return l, nil
}

// loadLinked: the run's linked login, from its credential Secret, renewed by
// the gateway when due.
func (c *claudeLogins) loadLinked(ctx context.Context, creds *credentials, key string, run *agentRun, rev *agentRevision, provider string, prev *claudeLogin, force bool) (*claudeLogin, error) {
	raw, err := creds.identityProviderValue(ctx, run, rev, provider)
	if err != nil {
		return nil, err
	}
	l, err := c.parse(raw, "identityProvider "+provider)
	if err != nil {
		return nil, err
	}
	// The gateway may have handed out a newer copy than the run started with.
	if prev != nil && prev.expiresAt.After(l.expiresAt) {
		cp := *prev
		cp.fetched = c.now()
		l = &cp
	}
	// A 401 asks the gateway to refresh the login before it is due, naming
	// the refused token: only when that is the token served now (a newer
	// copy may already have replaced it), and not when a forced ask is what
	// produced it (that route wants something other than a fresh token).
	rejected := ""
	if force {
		c.mu.Lock()
		if r := c.rejected[key]; r == l.accessToken && c.forcedFresh[key] != r {
			rejected = r
		}
		c.mu.Unlock()
	}
	if rejected == "" && !l.due(c.now()) {
		return l, nil
	}
	c.mu.Lock()
	last := c.asked[key]
	throttled := c.now().Sub(last) < claudeAskEvery
	if !throttled {
		c.asked[key] = c.now()
	}
	c.mu.Unlock()
	// Without a renewal the run keeps the login it has, unless that has
	// expired: an expired login the gateway can't renew is an error, not a
	// stale copy (ADR 0065). It is the human's login, so the request gets a
	// 401 telling the CLI it is logged out (the run then fails as an auth
	// error and the human is asked to link again), not a 502 it would retry.
	keep := func(why string) (*claudeLogin, error) {
		if l.usable(c.now()) {
			return l, nil
		}
		return nil, &credentialError{msg: fmt.Sprintf("claudeOAuth identityProvider %s: the linked login has expired and %s", provider, why), relink: true}
	}
	if throttled {
		return keep("the gateway was asked to renew it less than " + claudeAskEvery.String() + " ago")
	}
	fresh, err := c.askGateway(ctx, run, rejected)
	if err != nil {
		c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "gateway", "outcome", "failed")
		c.log.Warn("claudeOAuth: could not renew a linked login; serving the one the run has if it has not expired", "run", run.Metadata.Name, "provider", provider, "error", err.Error())
		return keep("the gateway could not renew it: " + err.Error())
	}
	f, err := c.parse(fresh, "gateway")
	if err != nil || f.expiresAt.Before(l.expiresAt) {
		return keep("the gateway answered with no newer login")
	}
	if rejected != "" && f.accessToken == rejected {
		// The gateway could not replace the refused token (refresh off, or
		// it failed): not a renewal. claudeAskEvery spaces the next ask.
		c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "gateway", "outcome", "unchanged")
		c.log.Warn("claudeOAuth: the gateway answered a refused linked login with the same token", "run", run.Metadata.Name, "provider", provider)
		return keep("the gateway answered with the same token")
	}
	if rejected != "" {
		c.mu.Lock()
		c.forcedFresh[key] = f.accessToken
		c.mu.Unlock()
	}
	c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "gateway", "outcome", "renewed")
	return f, nil
}

// askGateway fetches the run's linked login from the integration gateway
// with the run's grant (POST, `Authorization: Bearer <grant>`), which answers
// `{"credentialsJson": ...}`, refreshed first when due, or, when rejected
// (an access token Anthropic refused) is still the stored one, refreshed
// anyway.
func (c *claudeLogins) askGateway(ctx context.Context, run *agentRun, rejected string) (string, error) {
	var grantURL, grant string
	for _, e := range run.Spec.SecretEnv {
		if e.Name != claudeGrantURLEnv && e.Name != claudeGrantTokenEnv {
			continue
		}
		v, err := c.store.SecretValue(ctx, run.Metadata.Namespace, e.SecretRef.Name, e.SecretRef.Key)
		if err != nil {
			return "", err
		}
		if e.Name == claudeGrantURLEnv {
			grantURL = strings.TrimSpace(string(v))
		} else {
			grant = strings.TrimSpace(string(v))
		}
	}
	if c.gatewayURL != "" {
		grantURL = c.gatewayURL
	}
	if grantURL == "" || grant == "" {
		return "", errors.New("the run has no credential grant")
	}
	ask := []byte("{}")
	if rejected != "" {
		ask, _ = json.Marshal(map[string]string{"rejectedAccessToken": rejected})
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, grantURL, bytes.NewReader(ask))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+grant)
	req.Header.Set("Content-Type", "application/json")
	// Not the shared client's timeout, which the gateway's own refresh wait
	// can use up: claudeGatewayBudget (ctx, the load's, allows more).
	hc := *c.http
	hc.Timeout = claudeGatewayBudget
	res, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return "", fmt.Errorf("gateway answered %d", res.StatusCode)
	}
	var body struct {
		CredentialsJSON string `json:"credentialsJson"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&body); err != nil || body.CredentialsJSON == "" {
		return "", errors.New("gateway answered no credentialsJson")
	}
	return body.CredentialsJSON, nil
}

// loadSecret: a login in a Secret key, refreshed in place when due. prev is
// the login this replica serves now, if any: when the Secret still holds the
// refresh token prev was rotated from (its write-back failed), prev is written
// back rather than the spent token refreshed.
func (c *claudeLogins) loadSecret(ctx context.Context, key, ns string, ref secretKeySelector, prev *claudeLogin, force bool) (*claudeLogin, error) {
	source := fmt.Sprintf("secretKeyRef %s/%s", ns, ref.Name)
	if c.writer == nil {
		raw, err := c.store.SecretValue(ctx, ns, ref.Name, ref.Key)
		if err != nil {
			return nil, &credentialError{msg: fmt.Sprintf("claudeOAuth %s: %v", source, err), cause: err}
		}
		return c.parse(string(raw), source)
	}
	// Wait for another replica's refresh until deadline.
	deadline := c.now().Add(claudeLeaseWait)
	for {
		sec, err := c.writer.SecretObject(ctx, ns, ref.Name)
		if err != nil {
			return nil, &credentialError{msg: fmt.Sprintf("claudeOAuth %s: %v", source, err), cause: err}
		}
		l, err := c.parse(string(sec.Data[ref.Key]), source)
		if err != nil {
			return nil, err
		}
		now := c.now()
		if prev != nil && prev.from != "" && l.refreshToken == prev.from {
			// The Secret still holds the token prev spent: put prev back
			// there, then look again. Never refresh the spent token.
			repaired, err := c.repairSecret(ctx, sec, ref, prev)
			if err == nil || apierrors.IsConflict(err) {
				prev = nil // written, or someone wrote first: judge it afresh
				continue
			}
			c.log.Error("claudeOAuth: the Secret still holds a spent refresh token and the newer login could not be written back; serving it from memory, retrying in the background", "secret", ns+"/"+ref.Name, "retryEvery", c.repairEvery.String(), "error", err.Error())
			return c.unpersisted(key, sec, ref, repaired), nil
		}
		if l.refreshToken == "" {
			return l, nil
		}
		forced := false
		if !l.due(now) {
			if !force || !c.forceRefresh(key, l.accessToken) {
				return l, nil
			}
			forced = true
		}
		// Decided once: a later pass (after waiting on another replica's
		// lease) refreshes only if the login is due.
		force = false
		if lease := leaseOf(sec, ref.Key); lease.holder != "" && now.Before(lease.until) && (lease.holder != c.holder || lease.repair) {
			// Someone else is refreshing it: wait for their result. A repair
			// lease (claudeRepairLease, this replica's own included) is held
			// over a login its holder could not write back, or whose refresh
			// may have spent the token with no answer: there is no refresh
			// to wait for, and none to start. Serve what the Secret holds.
			if lease.repair || now.After(deadline) {
				c.backOff(key)
				return l, nil
			}
			select {
			case <-ctx.Done():
				c.backOff(key)
				return l, nil
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		leased := sec.DeepCopy()
		if leased.Annotations == nil {
			leased.Annotations = map[string]string{}
		}
		leased.Annotations[claudeLeaseAnnotation(ref.Key)] = c.leaseValue(now.Add(claudeLeaseDuration), false)
		if leased, err = c.writer.UpdateSecret(ctx, leased); err != nil {
			if apierrors.IsConflict(err) {
				continue // someone wrote first: look again
			}
			if apierrors.IsForbidden(err) {
				// RBAC, not a blip: the proxy may not write this Secret, so
				// it can never renew the login. Serve it while it works and
				// say why; once expired, fail the request naming the fix.
				c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "secret", "outcome", "forbidden")
				msg := fmt.Sprintf("claudeOAuth %s: the proxy may not update this Secret, so it cannot renew the login; list %q in the aktis chart's egress.writableSecrets", source, ref.Name)
				if l.usable(now) {
					c.log.Error(msg+"; serving the stored login until it expires", "expires", l.expiresAt.UTC().Format(time.RFC3339))
					c.backOff(key)
					return l, nil
				}
				return nil, &credentialError{msg: msg}
			}
			c.log.Warn("claudeOAuth: cannot lease the login's Secret; serving it unrefreshed, retrying after a pause", "secret", ns+"/"+ref.Name, "retryAfter", claudeAskEvery.String(), "error", err.Error())
			c.backOff(key)
			return l, nil
		}
		// Leased: the exchange and the lease's release get their own budget,
		// so a long wait for the lease can't cut the exchange off after
		// Anthropic has rotated the token but before its answer is read.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claudeExchangeBudget)
		defer cancel()
		got, err := c.refreshLeased(rctx, key, leased, ref, l, source)
		if forced && err == nil && got.accessToken != l.accessToken {
			c.mu.Lock()
			c.forcedFresh[key] = got.accessToken
			c.mu.Unlock()
		}
		return got, err
	}
}

// repairSecret writes prev, a login this replica refreshed but could not
// write back, over the Secret's copy, whose refresh token is already spent.
// It answers prev (re-stamped) either way; a Conflict means someone else
// wrote the Secret first.
func (c *claudeLogins) repairSecret(ctx context.Context, sec *corev1.Secret, ref secretKeySelector, prev *claudeLogin) (*claudeLogin, error) {
	upd := sec.DeepCopy()
	if upd.Data == nil {
		upd.Data = map[string][]byte{}
	}
	upd.Data[ref.Key] = []byte(prev.raw)
	if leaseOf(upd, ref.Key).holder == c.holder {
		delete(upd.Annotations, claudeLeaseAnnotation(ref.Key))
	}
	cp := *prev
	cp.fetched = c.now()
	if _, err := c.writer.UpdateSecret(ctx, upd); err != nil {
		return &cp, err
	}
	c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "secret", "outcome", "repaired")
	c.log.Info("claudeOAuth: wrote back a refreshed login the Secret had missed", "secret", sec.Namespace+"/"+sec.Name)
	return &cp, nil
}

// backOff: a login that could not be refreshed (a failed exchange, a lease
// it cannot take or never got) or reloaded is served as it is, with no further
// attempt, for claudeAskEvery.
func (c *claudeLogins) backOff(key string) {
	c.mu.Lock()
	c.failedAt[key] = c.now()
	c.mu.Unlock()
}

// claudeLease is a login's lease annotation, read.
type claudeLease struct {
	holder string
	until  time.Time
	// repair: held over a login its holder refreshed but has not written
	// back yet, not over a refresh in flight.
	repair bool
}

// claudeLeaseAnnotation names the lease of the login under a Secret key. A
// digest, since a Secret key (".credentials.json") is not always a valid
// annotation name.
func claudeLeaseAnnotation(dataKey string) string {
	return ClaudeLeaseAnnotationPrefix + placeholderDigest(dataKey)
}

func (c *claudeLogins) leaseValue(until time.Time, repair bool) string {
	v := c.holder + " " + strconv.FormatInt(until.UnixMilli(), 10)
	if repair {
		v += " repair"
	}
	return v
}

func leaseOf(s *corev1.Secret, dataKey string) claudeLease {
	f := strings.Fields(s.Annotations[claudeLeaseAnnotation(dataKey)])
	if len(f) < 2 {
		return claudeLease{}
	}
	ms, err := strconv.ParseInt(f[1], 10, 64)
	if err != nil {
		return claudeLease{}
	}
	return claudeLease{holder: f[0], until: time.UnixMilli(ms), repair: len(f) > 2 && f[2] == "repair"}
}

// refreshLeased refreshes l under the Secret's lease and writes the rotated
// login back. From the moment Anthropic answers, the old refresh token is
// dead and the new login is its only copy: it is written back before
// anything else, retried across conflicts, and served even if it can't be.
func (c *claudeLogins) refreshLeased(ctx context.Context, key string, sec *corev1.Secret, ref secretKeySelector, l *claudeLogin, source string) (*claudeLogin, error) {
	newRaw, err := c.refresh(ctx, l)
	if err == nil {
		var fresh *claudeLogin
		if fresh, err = c.parse(newRaw, source); err == nil {
			if fresh.refreshToken != l.refreshToken {
				fresh.from = l.refreshToken
			}
			return c.writeBack(ctx, key, sec, ref, l.refreshToken, newRaw, fresh, source)
		}
	}
	var settled *refreshRefused
	if !errors.As(err, &settled) {
		// The request may have reached the token endpoint and rotated the
		// refresh token, its answer lost (cut off, reset, or not parseable).
		// Then the Secret holds a spent token, and spending it again gets
		// invalid_grant or, as a reuse, revokes the whole token family. Hold
		// the lease as a repair lease for claudeRepairLease, unextended: no
		// replica, this one included, spends the token before it lapses.
		c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "secret", "outcome", "unknown")
		c.log.Error("claudeOAuth: REFRESH OUTCOME UNKNOWN: the token endpoint may have rotated the refresh token without the answer arriving; serving the stored login and holding its lease, so no replica spends the token again before then (if the next refresh answers invalid_grant, the login has to be linked again)", "secret", sec.Namespace+"/"+sec.Name, "retryAfter", claudeRepairLease.String(), "error", err.Error())
		c.backOff(key)
		hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claudeWriteBackBudget)
		defer cancel()
		if herr := c.holdRepairLease(hctx, sec.Namespace, ref); herr != nil {
			c.log.Warn("claudeOAuth: could not hold the lease on a Secret whose refresh token may be spent", "secret", sec.Namespace+"/"+sec.Name, "error", herr.Error())
		}
		return l, nil
	}
	c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "secret", "outcome", "failed")
	c.backOff(key)
	c.releaseLease(ctx, sec, ref.Key)
	if !l.usable(c.now()) {
		// An expired login is an error, not a stale copy: the request gets
		// a 502 saying the Secret's login needs replacing, rather than an
		// Anthropic 401 with no hint why.
		c.log.Error("claudeOAuth: refresh refused and the stored login has expired; the Secret needs a new login", "secret", sec.Namespace+"/"+sec.Name, "retryAfter", claudeAskEvery.String(), "error", err.Error())
		return nil, &credentialError{msg: fmt.Sprintf("claudeOAuth %s: the login has expired and its refresh was refused (%v); replace the login in the Secret", source, err), cause: err}
	}
	c.log.Warn("claudeOAuth: refresh failed; serving the stored login, retrying after a pause", "secret", sec.Namespace+"/"+sec.Name, "retryAfter", claudeAskEvery.String(), "error", err.Error())
	return l, nil
}

// refreshRefused is a refresh that certainly left the refresh token as it
// was: the request never reached the token endpoint, or the endpoint refused
// it with a 4xx. Retrying it later is safe. Any other refresh failure may
// have rotated the token.
type refreshRefused struct{ err error }

func (e *refreshRefused) Error() string { return e.err.Error() }
func (e *refreshRefused) Unwrap() error { return e.err }

// unsent reports whether a transport error happened before the request could
// reach the server: a name that did not resolve or a connection never made.
func unsent(err error) bool {
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return true
	}
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

// writeBack stores a rotated login in its Secret, releasing the lease. spent
// is the refresh token the exchange used: after a Conflict the login is
// written only over a Secret that still holds it. A Secret that holds
// anything else was written by someone else meanwhile (a re-link, a hand
// rotation, or another replica after this lease lapsed); its login is newer
// than the token this exchange started from, so it is kept and served.
func (c *claudeLogins) writeBack(ctx context.Context, key string, sec *corev1.Secret, ref secretKeySelector, spent, newRaw string, fresh *claudeLogin, source string) (*claudeLogin, error) {
	c.mu.Lock()
	delete(c.failedAt, key)
	c.mu.Unlock()
	var err error
	// The old refresh token is spent: write back on a fresh budget, whatever
	// the lease wait left of ctx.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claudeWriteBackBudget)
	defer cancel()
	cur := sec
	for attempt := 0; attempt < 10; attempt++ {
		upd := cur.DeepCopy()
		if upd.Data == nil {
			upd.Data = map[string][]byte{}
		}
		upd.Data[ref.Key] = []byte(newRaw)
		delete(upd.Annotations, claudeLeaseAnnotation(ref.Key))
		if _, err = c.writer.UpdateSecret(ctx, upd); err == nil {
			c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "secret", "outcome", "renewed")
			c.log.Info("claudeOAuth: refreshed a login", "secret", sec.Namespace+"/"+sec.Name, "expires", fresh.expiresAt.UTC().Format(time.RFC3339))
			return fresh, nil
		}
		if !apierrors.IsConflict(err) {
			break
		}
		if cur, err = c.writer.SecretObject(ctx, sec.Namespace, sec.Name); err != nil {
			break
		}
		if held, perr := c.parse(string(cur.Data[ref.Key]), source); perr != nil || held.refreshToken != spent {
			c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "secret", "outcome", "superseded")
			c.log.Warn("claudeOAuth: the Secret was written during a refresh; keeping its login and dropping the refreshed one", "secret", sec.Namespace+"/"+sec.Name)
			c.releaseLease(ctx, cur, ref.Key)
			if perr != nil {
				return nil, perr
			}
			return held, nil
		}
	}
	c.metrics.inc("aktis_egress_claude_refreshes_total", "source", "secret", "outcome", "unpersisted")
	c.log.Error("claudeOAuth: REFRESHED BUT NOT WRITTEN BACK: the Secret's refresh token is now spent; serving the new login from memory, holding its lease and retrying the write in the background (if this replica restarts first, the Secret needs a new login)", "secret", sec.Namespace+"/"+sec.Name, "retryEvery", c.repairEvery.String(), "error", fmt.Sprint(err))
	return c.unpersisted(key, sec, ref, fresh), nil
}

// unpersisted handles a login this replica refreshed but could not write
// back, so the Secret still holds the spent refresh token. It holds the
// login's repair lease, so no other replica refreshes that token (Anthropic
// answers invalid_grant, or revokes the whole token family as a reuse), and
// starts a background retry of the write that keeps extending the lease
// until the write lands, whether or not requests keep coming. It also makes
// the next load after claudeAskEvery read the Secret again, instead of
// waiting claudeRecheck. It returns l.
func (c *claudeLogins) unpersisted(key string, sec *corev1.Secret, ref secretKeySelector, l *claudeLogin) *claudeLogin {
	ctx, cancel := context.WithTimeout(context.Background(), claudeWriteBackBudget)
	defer cancel()
	if err := c.holdRepairLease(ctx, sec.Namespace, ref); err != nil {
		c.log.Warn("claudeOAuth: could not hold the lease on a Secret whose refresh token is spent", "secret", sec.Namespace+"/"+sec.Name, "error", err.Error())
	}
	l.fetched = c.now().Add(-claudeRecheck)
	c.backOff(key)
	c.startRepair(key, sec.Namespace, ref, l)
	return l
}

// startRepair retries writing l back every repairEvery, in the background,
// until it lands or the Secret no longer holds the refresh token l was
// rotated from (someone else wrote it, or a request's load repaired it). One
// retry per login.
func (c *claudeLogins) startRepair(key, ns string, ref secretKeySelector, l *claudeLogin) {
	if l.from == "" {
		return
	}
	c.mu.Lock()
	if c.repairing[key] {
		c.mu.Unlock()
		return
	}
	c.repairing[key] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.repairing, key)
			c.mu.Unlock()
		}()
		for failed := 1; ; failed++ {
			time.Sleep(c.repairEvery)
			if c.repairOnce(ns, ref, l) {
				return
			}
			if failed == claudeRepairStuckAfter {
				// Retrying for good is right (this replica holds the only
				// copy of the rotated token), but someone has to look.
				c.metrics.inc("aktis_egress_claude_repairs_stuck_total")
				c.log.Error("claudeOAuth: REFRESHED LOGIN STILL NOT WRITTEN BACK: the write keeps failing; fix the Secret's access (egress.writableSecrets) or replace its login by hand. Still retrying; if this replica restarts first, the login is lost", "secret", ns+"/"+ref.Name, "attempts", failed, "retryEvery", c.repairEvery.String())
			}
		}
	}()
}

// repairOnce is one background attempt to write l back. It reports whether
// the repair is over (written, or no longer needed).
func (c *claudeLogins) repairOnce(ns string, ref secretKeySelector, l *claudeLogin) bool {
	ctx, cancel := context.WithTimeout(context.Background(), claudeWriteBackBudget)
	defer cancel()
	for attempt := 0; attempt < 3; attempt++ {
		sec, err := c.writer.SecretObject(ctx, ns, ref.Name)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return true
			}
			break
		}
		held, perr := parseClaudeLogin(strings.TrimSpace(string(sec.Data[ref.Key])))
		if perr != nil || held.refreshToken != l.from {
			// Repaired already, or replaced: drop our repair lease, if it
			// is still there, and nothing else.
			if lease := leaseOf(sec, ref.Key); lease.holder == c.holder && lease.repair {
				c.releaseLease(ctx, sec, ref.Key)
			}
			return true
		}
		if _, err = c.repairSecret(ctx, sec, ref, l); err == nil {
			return true
		}
		if !apierrors.IsConflict(err) {
			c.log.Warn("claudeOAuth: still cannot write back a refreshed login; holding its lease and retrying", "secret", ns+"/"+ref.Name, "retryEvery", c.repairEvery.String(), "error", err.Error())
			break
		}
	}
	if err := c.holdRepairLease(ctx, ns, ref); err != nil {
		c.log.Warn("claudeOAuth: could not extend the lease on a Secret whose refresh token is spent", "secret", ns+"/"+ref.Name, "error", err.Error())
	}
	return false
}

// holdRepairLease sets the login's lease to this replica, as a repair lease,
// for claudeRepairLease from now. It does not take a lease that another
// replica holds and has not let lapse.
func (c *claudeLogins) holdRepairLease(ctx context.Context, ns string, ref secretKeySelector) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		var cur *corev1.Secret
		if cur, err = c.writer.SecretObject(ctx, ns, ref.Name); err != nil {
			return err
		}
		if lease := leaseOf(cur, ref.Key); lease.holder != "" && lease.holder != c.holder && c.now().Before(lease.until) {
			return fmt.Errorf("leased by %s", lease.holder)
		}
		upd := cur.DeepCopy()
		if upd.Annotations == nil {
			upd.Annotations = map[string]string{}
		}
		upd.Annotations[claudeLeaseAnnotation(ref.Key)] = c.leaseValue(c.now().Add(claudeRepairLease), true)
		if _, err = c.writer.UpdateSecret(ctx, upd); err == nil || !apierrors.IsConflict(err) {
			return err
		}
	}
	return err
}

// releaseLease drops this replica's lease on the login under dataKey, and
// no other lease on the Secret.
func (c *claudeLogins) releaseLease(ctx context.Context, sec *corev1.Secret, dataKey string) {
	cur := sec
	for attempt := 0; attempt < 3; attempt++ {
		if leaseOf(cur, dataKey).holder != c.holder {
			return
		}
		upd := cur.DeepCopy()
		delete(upd.Annotations, claudeLeaseAnnotation(dataKey))
		_, err := c.writer.UpdateSecret(ctx, upd)
		if err == nil || !apierrors.IsConflict(err) {
			return
		}
		if cur, err = c.writer.SecretObject(ctx, sec.Namespace, sec.Name); err != nil {
			return
		}
	}
}

// refresh exchanges l's refresh token exactly as Claude Code does: a JSON
// POST of grant_type, refresh_token and client_id to its token endpoint,
// whose answer carries access_token, refresh_token (absent: unchanged),
// expires_in and scope. It returns the rotated credentials file.
func (c *claudeLogins) refresh(ctx context.Context, l *claudeLogin) (string, error) {
	body, _ := json.Marshal(map[string]string{"grant_type": "refresh_token", "refresh_token": l.refreshToken, "client_id": c.clientID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.tokenURL, bytes.NewReader(body))
	if err != nil {
		return "", &refreshRefused{err}
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		if unsent(err) {
			return "", &refreshRefused{err}
		}
		return "", err
	}
	defer res.Body.Close()
	raw, rerr := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != http.StatusOK {
		// The body names the OAuth error (invalid_grant: a new login is
		// needed); it carries no token. A 4xx refused the request; a 5xx
		// (or a proxy's 502/504 in front of the endpoint) may have come
		// after the endpoint rotated the token.
		err := fmt.Errorf("token endpoint answered %d: %s", res.StatusCode, truncate(string(raw), 200))
		if res.StatusCode >= 400 && res.StatusCode < 500 {
			return "", &refreshRefused{err}
		}
		return "", err
	}
	var tok struct {
		AccessToken  string   `json:"access_token"`
		RefreshToken string   `json:"refresh_token"`
		ExpiresIn    *float64 `json:"expires_in"`
		Scope        string   `json:"scope"`
	}
	perr := json.Unmarshal(raw, &tok)
	if rerr != nil || perr != nil || tok.AccessToken == "" || tok.ExpiresIn == nil {
		if perr == nil && tok.RefreshToken != "" && tok.RefreshToken != l.refreshToken {
			// A rotated refresh token in an otherwise unusable answer: the
			// old one is spent, so keep the new one. Due at once (an access
			// token without a known lifetime is trusted for the refresh
			// margin only), so the next load refreshes with it.
			access, expires := tok.AccessToken, c.now().Add(claudeRefreshMargin)
			if access == "" && !l.expiresAt.IsZero() {
				access, expires = l.accessToken, l.expiresAt
			} else if access == "" {
				access = l.accessToken
			}
			return mergeClaudeRefresh(l.raw, access, tok.RefreshToken, expires, strings.Fields(tok.Scope))
		}
		return "", errors.New("token endpoint answered no access_token/expires_in")
	}
	refresh := tok.RefreshToken
	if refresh == "" {
		refresh = l.refreshToken
	}
	return mergeClaudeRefresh(l.raw, tok.AccessToken, refresh, c.now().Add(time.Duration(*tok.ExpiresIn*float64(time.Second))), strings.Fields(tok.Scope))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// claudeCandidates are the rule's claudeOAuth credentials.
func (r *rule) claudeCandidates() []*authCandidate {
	var out []*authCandidate
	for i := range r.auth {
		if r.auth[i].auth.ClaudeOAuth != nil {
			out = append(out, &r.auth[i])
		}
	}
	return out
}

// claudeIntercept handles what a claudeOAuth rule answers itself, before
// forwarding: a URL carrying a placeholder is refused, and a refresh the CLI
// sends with the refresh placeholder is answered with placeholders. It
// reports whether it answered.
func (s *Server) claudeIntercept(w http.ResponseWriter, r *http.Request, id *runIdentity, rl *rule) bool {
	cands := rl.claudeCandidates()
	if len(cands) == 0 {
		return false
	}
	if containsPlaceholder(r.URL.RawQuery) {
		s.metrics.inc("aktis_egress_claude_refused_total", "reason", "placeholder-in-url")
		claudeError(w, http.StatusBadRequest, "invalid_request", "aktis egress proxy: credentials are injected into the Authorization header only, never into a URL")
		return true
	}
	// Matched the way the upstream will route it, as claudeMintsCredential
	// does: a refresh sent to /v1/oauth/token/ or //V1/oauth/token is still
	// the CLI's, and must not go upstream with the placeholder.
	if r.Method != http.MethodPost || strings.ToLower(path.Clean("/"+r.URL.Path)) != claudeTokenPath {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxClaudeTokenBody+1))
	_ = r.Body.Close()
	if err != nil || len(body) > maxClaudeTokenBody {
		claudeError(w, http.StatusBadRequest, "invalid_request", "aktis egress proxy: unreadable token request")
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	if !containsPlaceholder(string(body)) {
		return false // not the pod's login: forward as sent
	}
	grant, refresh := tokenRequestFields(r.Header.Get("Content-Type"), body)
	for _, cand := range cands {
		if grant != "refresh_token" || refresh != claudeOAuthRefreshPlaceholder(cand.namespace, *cand.auth.ClaudeOAuth) {
			continue
		}
		l, err := s.creds.claude.get(r.Context(), s.creds, id.run, id.rev, cand)
		if err != nil {
			msg := "credential unavailable"
			var ce *credentialError
			if errors.As(err, &ce) {
				msg = ce.msg
			}
			if ce != nil && ce.relink {
				// The refresh token is as dead as the access token: what a
				// real token endpoint says, so the CLI stops and asks for a
				// login instead of retrying.
				claudeError(w, http.StatusBadRequest, "invalid_grant", "aktis egress proxy: "+msg)
				return true
			}
			claudeError(w, http.StatusBadGateway, "temporarily_unavailable", "aktis egress proxy: "+msg)
			return true
		}
		s.metrics.inc("aktis_egress_claude_refreshes_answered_total")
		s.log.Info("claudeOAuth: answered the CLI's refresh with placeholders", "run", id.name())
		out := map[string]any{
			"access_token":  cand.placeholder,
			"refresh_token": refresh,
			"expires_in":    int64(claudePlaceholderTTL.Seconds()),
			"token_type":    "Bearer",
		}
		if len(l.scopes) > 0 {
			out["scope"] = strings.Join(l.scopes, " ")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(out)
		return true
	}
	s.metrics.inc("aktis_egress_claude_refused_total", "reason", "unknown-placeholder")
	claudeError(w, http.StatusBadRequest, "invalid_grant", "aktis egress proxy: this token request carries a placeholder the proxy does not hold a login for")
	return true
}

// claudeLoggedOut answers an API request whose linked login has expired and
// could not be renewed the way Anthropic answers an expired token: a 401
// authentication_error. The Claude CLI then reports "OAuth token has expired"
// and ends the turn rather than retrying a 5xx for minutes and handing the
// error text back as its output. The message is kept short and starts with
// the CLI's own wording so the runtime recognizes it as a credential failure.
func claudeLoggedOut(w http.ResponseWriter, detail string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type": "error",
		"error": map[string]string{
			"type":    "authentication_error",
			"message": "OAuth token has expired. Link your Claude account again (aktis egress proxy: " + detail + ")",
		},
	})
}

func claudeError(w http.ResponseWriter, status int, code, desc string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "error_description": desc})
}

// tokenRequestFields reads grant_type and refresh_token from a JSON or form
// token request.
func tokenRequestFields(contentType string, body []byte) (string, string) {
	mt, _, _ := mime.ParseMediaType(contentType)
	if mt == "application/x-www-form-urlencoded" {
		v, err := url.ParseQuery(string(body))
		if err != nil {
			return "", ""
		}
		return v.Get("grant_type"), v.Get("refresh_token")
	}
	var v struct {
		GrantType    string `json:"grant_type"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(body, &v)
	return v.GrantType, v.RefreshToken
}

// claudeInjects reports whether a claudeOAuth candidate applies to r: only
// when r presents its placeholder.
func claudeInjects(cand *authCandidate, r *http.Request) bool {
	return presented(r.Header.Values(cand.auth.Header), cand.auth.Scheme) == cand.placeholder
}

// claudeMintsCredential reports whether r is a request the login is never
// injected into, whatever origin it goes to: one that turns the OAuth access
// token into a credential that outlives the run and comes back in a body the
// proxy can't recognise (an API key, say, from
// /api/oauth/claude_cli/create_api_key), or an OAuth grant other than the
// refresh the proxy answers itself (claudeIntercept). The path is matched
// decoded and cleaned, the way the upstream will route it. Everything else
// Remote Control and inference call passes: a full allowlist waits on a
// live run's route list (docs/security.md).
func claudeMintsCredential(r *http.Request) bool {
	p := strings.ToLower(path.Clean("/" + r.URL.Path))
	if strings.HasPrefix(p, "/v1/oauth/") || strings.HasPrefix(p, "/oauth/") ||
		strings.HasPrefix(p, "/api/oauth/token") || strings.HasPrefix(p, "/api/oauth/authorize") {
		return true
	}
	flat := strings.NewReplacer("_", "", "-", "").Replace(p)
	return strings.Contains(flat, "apikey")
}

// claudeResponse redacts the injected token from what goes back to the pod
// (headers, plain and streamed bodies), and forgets the login after a 401 so the next request renews it.
func (s *Server) claudeResponse(key, token, placeholder string) func(*http.Response) error {
	return func(res *http.Response) error {
		if res.StatusCode == http.StatusUnauthorized {
			s.creds.claude.invalidate(key, token)
		}
		for k, vs := range res.Header {
			for i, v := range vs {
				if strings.Contains(v, token) {
					res.Header[k][i] = strings.ReplaceAll(v, token, placeholder)
				}
			}
		}
		// A streamed (text/event-stream) body is redacted too: redactReader
		// holds back only a tail that could start the token, so events keep
		// flowing. A WebSocket's frames are not (the upgraded body must stay
		// the raw connection); docs/security.md records that gap.
		if res.StatusCode == http.StatusSwitchingProtocols || res.Body == nil || res.Body == http.NoBody {
			return nil
		}
		res.Body = &redactReader{src: res.Body, secret: []byte(token), repl: []byte(placeholder)}
		res.ContentLength = -1
		res.Header.Del("Content-Length")
		return nil
	}
}

// redactReader replaces secret in a stream, holding back only a tail that
// could be the start of one split across reads.
type redactReader struct {
	src          io.ReadCloser
	secret, repl []byte
	out, carry   []byte
	err          error
}

func (r *redactReader) Read(p []byte) (int, error) {
	for len(r.out) == 0 && r.err == nil {
		chunk := make([]byte, 32<<10)
		n, err := r.src.Read(chunk)
		data := bytes.ReplaceAll(append(r.carry, chunk[:n]...), r.secret, r.repl)
		r.carry = nil
		if err != nil {
			r.err = err
			r.out = data
			break
		}
		// Hold back only a tail that could be the start of the secret, so a
		// streamed message whose end is not one goes out now, not with the
		// next chunk.
		keep := partialSuffix(data, r.secret)
		r.out = data[:len(data)-keep]
		if keep > 0 {
			r.carry = append([]byte(nil), data[len(data)-keep:]...)
		}
	}
	if len(r.out) == 0 {
		return 0, r.err
	}
	n := copy(p, r.out)
	r.out = r.out[n:]
	return n, nil
}

func (r *redactReader) Close() error { return r.src.Close() }

// partialSuffix is the length of the longest proper prefix of secret that
// data ends with.
func partialSuffix(data, secret []byte) int {
	n := len(secret) - 1
	if n > len(data) {
		n = len(data)
	}
	for ; n > 0; n-- {
		if bytes.Equal(data[len(data)-n:], secret[:n]) {
			return n
		}
	}
	return 0
}
