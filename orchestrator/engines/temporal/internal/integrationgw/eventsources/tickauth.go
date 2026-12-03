package eventsources

// Who may tick a cron EventSource (docs/event-triggers.md §8).
//
// core-controller gives each cron source its own ServiceAccount
// (`eventsource-<name>`, the CronJob's name) and the tick pod presents a
// projected token for it, audience TickTokenAudience. The gateway verifies
// that token itself, against the cluster's ServiceAccount issuer keys: no
// shared secret to generate, store or rotate, and a source's identity can only
// tick that one source.
//
// Verified locally rather than by TokenReview, because TokenReview needs a
// ClusterRole, and a chart that ships a ClusterRole can only be deployed by
// something allowed to write ClusterRoles. The issuer keys are readable by
// every ServiceAccount by default (the `system:service-account-issuer-discovery`
// binding), so this needs no RBAC at all. What it gives up: TokenReview also
// refuses a token whose ServiceAccount or pod has since been deleted. A tick
// token lives TickTokenMaxLifetime at most, which bounds that window.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"k8s.io/client-go/rest"
)

// TickTokenAudience is the audience the tick's projected token is minted
// for; anything else is refused.
const TickTokenAudience = "integration-gateway.events"

// TickTokenMaxLifetime is the longest life a tick token may claim
// (core-controller projects 600s). A token claiming more was not minted for a
// tick, and without TokenReview a long-lived token would outlive the
// ServiceAccount it names.
const TickTokenMaxLifetime = 3600 * time.Second

// keyRefreshMinInterval is the least time between key refetches. Keys are
// refetched when a token names a key we do not hold (the API server rotated
// its signing key), and a stream of junk tokens must not become a stream of
// API calls.
const keyRefreshMinInterval = 30 * time.Second

// signingAlgorithms are the algorithms the API server signs ServiceAccount
// tokens with.
var signingAlgorithms = []string{"RS256", "ES256"}

// TickServiceAccountName is the ServiceAccount (and CronJob) core-controller
// creates for a cron source.
func TickServiceAccountName(source string) string { return "eventsource-" + source }

// TickUsername is the username a source's tick token must authenticate as.
func TickUsername(namespace, source string) string {
	return "system:serviceaccount:" + namespace + ":" + TickServiceAccountName(source)
}

// TokenAuthenticator answers "whose token is this?".
type TokenAuthenticator interface {
	// Authenticate returns the token's authenticated username, or ok=false.
	Authenticate(ctx context.Context, token string) (username string, ok bool)
}

// IssuerKeys is the cluster's ServiceAccount token issuer and its current
// signing keys (a JWK Set document).
type IssuerKeys struct {
	Issuer string
	JWKS   json.RawMessage
}

// IssuerKeySource fetches the current [IssuerKeys].
type IssuerKeySource func(ctx context.Context) (IssuerKeys, error)

// KubeIssuerKeySource reads the issuer (`/.well-known/openid-configuration`)
// and its keys (`/openid/v1/jwks`) from the API server, as the gateway's own
// ServiceAccount. The keys come from the API server even when the discovery
// document points `jwks_uri` elsewhere (EKS publishes a public URL), so the
// gateway needs no egress beyond the API server it already talks to.
func KubeIssuerKeySource(cfg *rest.Config) (IssuerKeySource, error) {
	client, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("api server http client: %w", err)
	}
	base, err := url.Parse(cfg.Host)
	if err != nil || cfg.Host == "" {
		return nil, fmt.Errorf("api server host %q is not a URL", cfg.Host)
	}
	if base.Scheme == "" {
		// rest.Config allows a bare host:port.
		base, _ = url.Parse("https://" + cfg.Host)
	}
	get := func(ctx context.Context, path string, into any) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		u := *base
		u.Path = strings.TrimSuffix(u.Path, "/") + path
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return err
		}
		res, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("GET %s: %w", path, err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("GET %s: HTTP %d", path, res.StatusCode)
		}
		body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil {
			return fmt.Errorf("GET %s: %w", path, err)
		}
		return json.Unmarshal(body, into)
	}
	return func(ctx context.Context) (IssuerKeys, error) {
		var discovery struct {
			Issuer any `json:"issuer"`
		}
		if err := get(ctx, "/.well-known/openid-configuration", &discovery); err != nil {
			return IssuerKeys{}, err
		}
		issuer, _ := discovery.Issuer.(string)
		if issuer == "" {
			return IssuerKeys{}, errors.New("issuer discovery has no issuer")
		}
		var jwks json.RawMessage
		if err := get(ctx, "/openid/v1/jwks", &jwks); err != nil {
			return IssuerKeys{}, err
		}
		if err := checkKeySet(jwks); err != nil {
			return IssuerKeys{}, err
		}
		return IssuerKeys{Issuer: issuer, JWKS: jwks}, nil
	}, nil
}

func checkKeySet(raw json.RawMessage) error {
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(raw, &set); err != nil || set.Keys == nil {
		return errors.New("issuer keyset has no keys")
	}
	return nil
}

// JWKSAuthenticator is a [TokenAuthenticator] that verifies a projected
// ServiceAccount token against the cluster issuer's keys: signature, issuer,
// audience, expiry and a bounded lifetime. Any failure, including not being
// able to fetch the keys, is "not authenticated" (fail closed).
type JWKSAuthenticator struct {
	source   IssuerKeySource
	audience string
	now      func() time.Time

	// fetchMu serializes refreshes: a caller arriving while a fetch is in
	// flight waits for it and then, being inside the rate limit, reuses its
	// result instead of fetching again.
	fetchMu     sync.Mutex
	lastFetchAt time.Time // zero: never fetched

	mu   sync.RWMutex
	keys *issuerVerifier
}

type issuerVerifier struct {
	issuer  string
	keyfunc jwt.Keyfunc
}

// NewJWKSAuthenticator verifies tokens for audience (empty means
// [TickTokenAudience]) with keys from source. now is the clock; nil means
// time.Now.
func NewJWKSAuthenticator(source IssuerKeySource, audience string, now func() time.Time) *JWKSAuthenticator {
	if audience == "" {
		audience = TickTokenAudience
	}
	if now == nil {
		now = time.Now
	}
	return &JWKSAuthenticator{source: source, audience: audience, now: now}
}

var errUnknownKey = errors.New("unknown signing key")

// Authenticate implements [TokenAuthenticator].
func (a *JWKSAuthenticator) Authenticate(ctx context.Context, token string) (string, bool) {
	if a.verifier() == nil {
		a.refresh(ctx)
	}
	sub, err := a.verify(token)
	if !errors.Is(err, errUnknownKey) {
		return sub, err == nil
	}
	// A key we do not hold: the API server may have rotated. One refetch
	// (rate limited), then one more try.
	a.refresh(ctx)
	sub, err = a.verify(token)
	return sub, err == nil
}

func (a *JWKSAuthenticator) verifier() *issuerVerifier {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.keys
}

func (a *JWKSAuthenticator) verify(token string) (string, error) {
	v := a.verifier()
	if v == nil {
		return "", errors.New("no issuer keys")
	}
	claims := &jwt.RegisteredClaims{}
	_, err := jwt.ParseWithClaims(token, claims, v.keyfunc,
		jwt.WithIssuer(v.issuer),
		jwt.WithAudience(a.audience),
		jwt.WithValidMethods(signingAlgorithms),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(a.now),
	)
	if err != nil {
		if errors.Is(err, jwkset.ErrKeyNotFound) {
			return "", errUnknownKey
		}
		return "", err
	}
	if claims.IssuedAt == nil || claims.Subject == "" {
		return "", errors.New("token lacks iat or sub")
	}
	if claims.ExpiresAt.Sub(claims.IssuedAt.Time) > TickTokenMaxLifetime {
		return "", errors.New("token lifetime exceeds the tick maximum")
	}
	return claims.Subject, nil
}

func (a *JWKSAuthenticator) refresh(ctx context.Context) {
	a.fetchMu.Lock()
	defer a.fetchMu.Unlock()
	if !a.lastFetchAt.IsZero() && a.now().Sub(a.lastFetchAt) < keyRefreshMinInterval {
		return
	}
	a.lastFetchAt = a.now()
	keys, err := a.source(ctx)
	if err == nil {
		var kf keyfunc.Keyfunc
		if kf, err = keyfunc.NewJWKSetJSON(keys.JWKS); err == nil {
			a.mu.Lock()
			a.keys = &issuerVerifier{issuer: keys.Issuer, keyfunc: kf.Keyfunc}
			a.mu.Unlock()
			return
		}
	}
	// Keep any keys we already hold.
	log.Printf("Fetching the ServiceAccount issuer keys failed: %v", err)
}
