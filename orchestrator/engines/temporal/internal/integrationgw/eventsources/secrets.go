package eventsources

import (
	"context"
	"log"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
)

// SecretLookup is what the server needs from a secret source --
// [SecretKeyReader] in production, a map in tests.
type SecretLookup interface {
	// Get returns one key of one Secret. ok is false for a missing Secret,
	// a missing or empty key, or an unreadable one; every caller treats that
	// as "verification fails" (401) or "don't sign" -- never as an empty
	// secret. refresh bypasses a cached value (rate limited).
	Get(ctx context.Context, name, key string, refresh bool) (value string, ok bool)
}

// Secret cache defaults.
const (
	DefaultSecretTTL         = 30 * time.Second
	DefaultSecretMinRefresh  = 2 * time.Second
	DefaultSecretNegativeTTL = 5 * time.Second
	secretCacheKeySeparator  = "\x00"
)

// SecretKeyReaderOptions tunes a [SecretKeyReader]; zero values take the
// defaults.
type SecretKeyReaderOptions struct {
	// TTL is how long a found value is reused before re-reading (rotation
	// lag).
	TTL time.Duration
	// NegativeTTL is how long a MISSING value is remembered -- short, so
	// creating the Secret takes effect quickly, but non-zero so a flood of
	// unsigned requests can't turn into a flood of API reads.
	NegativeTTL time.Duration
	// MinRefreshInterval is the minimum age of a cached read before a
	// refresh re-reads it.
	MinRefreshInterval time.Duration
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

type secretCacheEntry struct {
	value     string
	ok        bool
	readAt    time.Time
	expiresAt time.Time
}

// SecretKeyReader reads one key of a Secret through the API (verb: get on
// secrets) -- not a mounted volume: sources come and go at runtime, and
// mounting every source's Secret would mean a redeploy per source, the thing
// ADR 0048 set out to remove. A short TTL cache makes a webhook burst one
// read, and lands a rotation within the TTL.
type SecretKeyReader struct {
	secrets   corev1client.SecretsGetter
	namespace string
	opts      SecretKeyReaderOptions

	mu    sync.Mutex
	cache map[string]secretCacheEntry
}

// NewSecretKeyReader reads Secrets in namespace through secrets (e.g. a
// clientset's CoreV1()).
func NewSecretKeyReader(secrets corev1client.SecretsGetter, namespace string, opts SecretKeyReaderOptions) *SecretKeyReader {
	if opts.TTL == 0 {
		opts.TTL = DefaultSecretTTL
	}
	if opts.NegativeTTL == 0 {
		opts.NegativeTTL = DefaultSecretNegativeTTL
	}
	if opts.MinRefreshInterval == 0 {
		opts.MinRefreshInterval = DefaultSecretMinRefresh
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &SecretKeyReader{secrets: secrets, namespace: namespace, opts: opts, cache: map[string]secretCacheEntry{}}
}

// Get implements [SecretLookup].
//
// refresh is used to re-check once after a credential mismatch, so a
// just-rotated Secret is accepted without waiting out the TTL or restarting
// the pod. It is bounded by MinRefreshInterval per key, so a stream of bad
// credentials can't turn into a stream of API reads.
//
// The value is the Secret's raw bytes as a string. (The TypeScript gateway
// decoded them as UTF-8, replacing invalid sequences; the two agree for every
// text secret.)
func (r *SecretKeyReader) Get(ctx context.Context, name, key string, refresh bool) (string, bool) {
	cacheKey := name + secretCacheKeySeparator + key
	now := r.opts.Now()
	r.mu.Lock()
	hit, cached := r.cache[cacheKey]
	r.mu.Unlock()
	if cached && hit.expiresAt.After(now) {
		recentlyRead := now.Sub(hit.readAt) < r.opts.MinRefreshInterval
		if !refresh || recentlyRead {
			return hit.value, hit.ok
		}
	}

	var value string
	secret, err := r.secrets.Secrets(r.namespace).Get(ctx, name, metav1.GetOptions{})
	switch {
	case err == nil:
		value = string(secret.Data[key])
	case apierrors.IsNotFound(err):
		// Remembered for the negative TTL below.
	default:
		// Not cached: a transient API failure should not pin "no secret" for
		// the negative TTL. Still fails closed for this request.
		log.Printf("Secret %s/%s unreadable: %v", name, key, err)
		return "", false
	}
	ok := value != ""
	readAt := r.opts.Now()
	ttl := r.opts.TTL
	if !ok {
		ttl = r.opts.NegativeTTL
	}
	r.mu.Lock()
	r.cache[cacheKey] = secretCacheEntry{value: value, ok: ok, readAt: readAt, expiresAt: readAt.Add(ttl)}
	r.mu.Unlock()
	return value, ok
}
