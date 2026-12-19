package egressproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aktisai/orchestrator/engines/temporal/internal/githubapp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// credentials resolves an auth candidate to the credential for one run.
type credentials struct {
	store           Store
	github          *gitHubApps
	claude          *claudeLogins
	serviceAccounts *serviceAccountTokens
	pocketID        *pocketIDLogins
}

// credentialError is a credential the proxy could not produce for a run. Its
// message is safe to return to the pod and to log: it names sources, never
// values. cause, when set, is the read that failed (never sent to the pod).
// relink marks a human's linked login that has expired and could not be
// renewed: only the human linking again fixes it, so a client is told its
// login is gone (a 401) rather than that an upstream is down (a 502), which
// the Claude CLI would retry and then hand back as its turn's output.
type credentialError struct {
	msg    string
	cause  error
	relink bool
}

func (e *credentialError) Error() string { return e.msg }
func (e *credentialError) Unwrap() error { return e.cause }

// readFailure: err is the API server failing to answer (down, slow,
// throttling), not a credential that is missing or malformed. A cached
// credential outlives the first and not the second.
func readFailure(err error) bool {
	var st apierrors.APIStatus
	if errors.As(err, &st) {
		return !apierrors.IsNotFound(err)
	}
	var ne net.Error
	return errors.As(err, &ne) || errors.Is(err, context.DeadlineExceeded)
}

func (c *credentials) value(ctx context.Context, run *agentRun, rev *agentRevision, cand *authCandidate) (string, error) {
	a := cand.auth
	switch {
	case a.SecretKeyRef != nil:
		v, err := c.store.SecretValue(ctx, cand.namespace, a.SecretKeyRef.Name, a.SecretKeyRef.Key)
		if err != nil {
			return "", &credentialError{msg: fmt.Sprintf("secretKeyRef %s/%s: %v", cand.namespace, a.SecretKeyRef.Name, err)}
		}
		return strings.TrimSpace(string(v)), nil
	case a.IdentityProvider != "":
		return c.identityProviderValue(ctx, run, rev, a.IdentityProvider)
	case a.GitHubApp != nil:
		return c.github.token(ctx, cand.namespace, a.GitHubApp, run)
	case a.ClaudeOAuth != nil:
		return c.claude.accessToken(ctx, c, run, rev, cand)
	case a.ServiceAccountToken != nil:
		return c.serviceAccounts.token(ctx, run)
	case a.PocketIDPasskey != nil:
		// A session cookie, set by forward on its own paths; never a header.
		return "", &credentialError{msg: "pocketIDPasskey sets no header"}
	}
	return "", &credentialError{msg: "auth has no source"}
}

// Lifetime of a minted ServiceAccount token, and how long before expiry a
// cached one is replaced. The API server's minimum is 10 minutes.
const (
	serviceAccountTokenTTL     = 30 * time.Minute
	serviceAccountTokenRefresh = 10 * time.Minute
)

// serviceAccountTokens mints and caches tokens for run pods' ServiceAccounts
// (EgressPolicy auth.serviceAccountToken). Each is bound to the run's pod, so
// the API server rejects it once the pod is gone, and it is only ever minted
// for the ServiceAccount that pod runs as.
type serviceAccountTokens struct {
	store  Store
	now    func() time.Time
	minted func()

	mu     sync.Mutex
	tokens map[string]cachedToken
	// inflight: one lock per pod being minted for, removed by the last
	// goroutine to hold or wait on it (never by a sweep, which could drop a
	// lock in use and let a second mint start alongside the first).
	inflight map[string]*podMintLock
}

type podMintLock struct {
	sync.Mutex
	refs int // goroutines holding or waiting on it; guarded by serviceAccountTokens.mu
}

func newServiceAccountTokens(st Store) *serviceAccountTokens {
	return &serviceAccountTokens{store: st, now: time.Now, tokens: map[string]cachedToken{}, inflight: map[string]*podMintLock{}}
}

func (s *serviceAccountTokens) fresh(key string) (string, bool) {
	t, ok := s.tokens[key]
	if ok && s.now().Before(t.expires.Add(-serviceAccountTokenRefresh)) {
		return t.token, true
	}
	return "", false
}

// token is a token for the ServiceAccount of run's pod.
func (s *serviceAccountTokens) token(ctx context.Context, run *agentRun) (string, error) {
	ns := run.Metadata.Namespace
	pod := s.store.RunPod(ns, run.Metadata.Name)
	if pod == nil {
		return "", &credentialError{msg: "serviceAccountToken: the run has no running pod"}
	}
	key := ns + "/" + pod.ServiceAccount + "/" + pod.UID

	s.mu.Lock()
	if t, ok := s.fresh(key); ok {
		s.mu.Unlock()
		return t, nil
	}
	lock, ok := s.inflight[key]
	if !ok {
		lock = &podMintLock{}
		s.inflight[key] = lock
	}
	lock.refs++
	s.mu.Unlock()

	// One mint per pod at a time; whoever waited reuses the result.
	lock.Lock()
	defer func() {
		lock.Unlock()
		s.mu.Lock()
		if lock.refs--; lock.refs == 0 {
			delete(s.inflight, key)
		}
		s.mu.Unlock()
	}()
	s.mu.Lock()
	if t, ok := s.fresh(key); ok {
		s.mu.Unlock()
		return t, nil
	}
	s.mu.Unlock()

	tok, expires, err := s.store.ServiceAccountToken(ctx, ns, pod, serviceAccountTokenTTL)
	if err != nil {
		return "", &credentialError{msg: fmt.Sprintf("serviceAccountToken: %v", err)}
	}
	if expires.IsZero() {
		expires = s.now().Add(serviceAccountTokenTTL)
	}
	s.mu.Lock()
	// Drop tokens that have expired (pods long gone) while here.
	for k, t := range s.tokens {
		if !s.now().Before(t.expires) {
			delete(s.tokens, k)
		}
	}
	s.tokens[key] = cachedToken{token: tok, expires: expires}
	s.mu.Unlock()
	if s.minted != nil {
		s.minted()
	}
	return tok, nil
}

// identityProviderValue is the run's credential from an IdentityProvider:
// the AgentRun's secretEnv entry named after the provider's envVar (the
// engine's per-run credential Secret), else the runtime workload's secretEnv
// of that name -- the same value the pod would have held without egress.
func (c *credentials) identityProviderValue(ctx context.Context, run *agentRun, rev *agentRevision, provider string) (string, error) {
	ns := run.Metadata.Namespace
	idp, err := c.store.IdentityProvider(ns, provider)
	if err != nil {
		return "", err
	}
	if idp == nil || idp.Spec.EnvVar == "" {
		return "", &credentialError{msg: fmt.Sprintf("IdentityProvider %s/%s not found", ns, provider)}
	}
	env := idp.Spec.EnvVar
	refs := run.Spec.SecretEnv
	if w := rev.Spec.Runtime.Workload; w != nil {
		refs = append(append([]secretEnvVar{}, refs...), w.SecretEnv...)
	}
	for _, e := range refs {
		if e.Name != env {
			continue
		}
		v, err := c.store.SecretValue(ctx, ns, e.SecretRef.Name, e.SecretRef.Key)
		if err != nil {
			return "", &credentialError{msg: fmt.Sprintf("identityProvider %s: %v", provider, err), cause: err}
		}
		return strings.TrimSpace(string(v)), nil
	}
	return "", &credentialError{msg: fmt.Sprintf("this run has no %s credential (identityProvider %s): the caller has not linked it, or the run acts as the agent", env, provider)}
}

// defaultReadOnlyPermissions is a read-only run's GitHub token ceiling:
// contents read makes `git push` fail at the credential layer; pull_requests
// and issues write let a review post its findings (as framework/swe's
// READ_ONLY_TOKEN_PERMISSIONS did when the pod minted tokens itself).
var defaultReadOnlyPermissions = map[string]string{
	"contents":      "read",
	"metadata":      "read",
	"pull_requests": "write",
	"issues":        "write",
}

// gitHubApps mints and caches GitHub App installation tokens.
type gitHubApps struct {
	store Store
	http  *http.Client
	now   func() time.Time

	mu            sync.Mutex
	tokens        map[string]cachedToken
	installations map[string]cachedInstallation
	inflight      map[string]*sync.Mutex
	minted        func()
}

type cachedToken struct {
	token   string
	expires time.Time
}

type cachedInstallation struct {
	id      string
	fetched time.Time
}

func newGitHubApps(st Store, hc *http.Client) *gitHubApps {
	return &gitHubApps{store: st, http: hc, now: time.Now, tokens: map[string]cachedToken{}, installations: map[string]cachedInstallation{}, inflight: map[string]*sync.Mutex{}}
}

// token is an installation token for run: read-only permissions on a
// read-only run, scoped to the run's target repository when it has one.
// Cached until five minutes before it expires.
func (g *gitHubApps) token(ctx context.Context, namespace string, app *egressGitHubApp, run *agentRun) (string, error) {
	appID, err := g.secret(ctx, namespace, app.AppIDSecretKeyRef, "appIdSecretKeyRef")
	if err != nil {
		return "", err
	}
	key, err := g.secret(ctx, namespace, app.PrivateKeySecretKeyRef, "privateKeySecretKeyRef")
	if err != nil {
		return "", err
	}
	key = githubapp.NormalizePem(key)
	apiURL := strings.TrimRight(app.APIURL, "/")
	if apiURL == "" {
		apiURL = "https://api.github.com"
	}
	var owner, repo string
	if l := run.Spec.Launch; l != nil && l.TargetRepository != "" {
		o, r, ok := strings.Cut(l.TargetRepository, "/")
		if ok && o != "" && r != "" && !strings.Contains(r, "/") {
			owner, repo = o, r
		}
	}
	installation := app.InstallationID
	if installation == "" && app.InstallationIDSecretKeyRef != nil {
		if installation, err = g.secret(ctx, namespace, *app.InstallationIDSecretKeyRef, "installationIdSecretKeyRef"); err != nil {
			return "", err
		}
	}
	if installation == "" {
		if repo == "" {
			return "", &credentialError{msg: "githubApp: no installationId and the run has no target repository to look the installation up from"}
		}
		if installation, err = g.installationFor(ctx, apiURL, appID, key, owner, repo); err != nil {
			return "", err
		}
	}
	if _, err := strconv.ParseUint(installation, 10, 64); err != nil {
		return "", &credentialError{msg: "githubApp: installation id is not a number"}
	}

	readOnly := run.Spec.ReadOnly
	cacheKey := strings.Join([]string{apiURL, appID, installation, strconv.FormatBool(readOnly), repo}, "|")
	if readOnly {
		cacheKey += "|" + permissionsKey(app.ReadOnlyPermissions)
	}

	g.mu.Lock()
	if t, ok := g.tokens[cacheKey]; ok && g.now().Before(t.expires.Add(-5*time.Minute)) {
		g.mu.Unlock()
		return t.token, nil
	}
	lock, ok := g.inflight[cacheKey]
	if !ok {
		lock = &sync.Mutex{}
		g.inflight[cacheKey] = lock
	}
	g.mu.Unlock()

	// One mint per key at a time; whoever waited reuses the result.
	lock.Lock()
	defer lock.Unlock()
	g.mu.Lock()
	if t, ok := g.tokens[cacheKey]; ok && g.now().Before(t.expires.Add(-5*time.Minute)) {
		g.mu.Unlock()
		return t.token, nil
	}
	g.mu.Unlock()

	opts := githubapp.MintOptions{}
	if repo != "" {
		opts.Repositories = []string{repo}
	}
	if readOnly {
		opts.Permissions = app.ReadOnlyPermissions
		if len(opts.Permissions) == 0 {
			opts.Permissions = defaultReadOnlyPermissions
		}
	}
	tok, err := githubapp.MintInstallationToken(ctx, g.http, githubapp.Credentials{AppID: appID, PrivateKey: key, InstallationID: installation}, apiURL, g.now(), opts)
	if err != nil {
		// The error carries GitHub's response body, not the key or a token.
		return "", &credentialError{msg: fmt.Sprintf("githubApp: %v", err)}
	}
	expires, err := time.Parse(time.RFC3339, tok.ExpiresAt)
	if err != nil {
		expires = g.now().Add(55 * time.Minute)
	}
	g.mu.Lock()
	g.tokens[cacheKey] = cachedToken{token: tok.Token, expires: expires}
	g.mu.Unlock()
	if g.minted != nil {
		g.minted()
	}
	return tok.Token, nil
}

func permissionsKey(p map[string]string) string {
	if len(p) == 0 {
		return ""
	}
	raw, _ := json.Marshal(p) // map keys marshal sorted
	return string(raw)
}

func (g *gitHubApps) secret(ctx context.Context, namespace string, ref secretKeySelector, field string) (string, error) {
	v, err := g.store.SecretValue(ctx, namespace, ref.Name, ref.Key)
	if err != nil {
		return "", &credentialError{msg: fmt.Sprintf("githubApp %s: %v", field, err)}
	}
	return strings.TrimSpace(string(v)), nil
}

// installationFor looks up the App's installation on owner/repo, cached for
// an hour.
func (g *gitHubApps) installationFor(ctx context.Context, apiURL, appID, key, owner, repo string) (string, error) {
	ck := apiURL + "|" + appID + "|" + owner + "/" + repo
	g.mu.Lock()
	if c, ok := g.installations[ck]; ok && g.now().Sub(c.fetched) < time.Hour {
		g.mu.Unlock()
		return c.id, nil
	}
	g.mu.Unlock()
	jwt, err := githubapp.SignAppJWT(appID, key, g.now())
	if err != nil {
		return "", &credentialError{msg: "githubApp: " + err.Error()}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL+"/repos/"+owner+"/"+repo+"/installation", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+jwt)
	req.Header.Set("Accept", "application/vnd.github+json")
	res, err := g.http.Do(req)
	if err != nil {
		return "", &credentialError{msg: "githubApp: installation lookup: " + err.Error()}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return "", &credentialError{msg: fmt.Sprintf("githubApp: the App is not installed on %s/%s (%d)", owner, repo, res.StatusCode)}
	}
	var body struct {
		ID int64 `json:"id"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil || body.ID == 0 {
		return "", &credentialError{msg: "githubApp: installation lookup returned no id"}
	}
	id := strconv.FormatInt(body.ID, 10)
	g.mu.Lock()
	g.installations[ck] = cachedInstallation{id: id, fetched: g.now()}
	g.mu.Unlock()
	return id, nil
}
