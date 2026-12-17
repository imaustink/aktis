package claudeauth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"log"
	"math"
	"sync"
	"time"

	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
)

// K8sStoreOptions configures K8sSecretStore.
type K8sStoreOptions struct {
	Client    corev1client.SecretsGetter
	Namespace string
	// PollInterval overrides credstore.DefaultPollInterval (tests).
	PollInterval time.Duration
	DisableWatch bool
	// Now is injectable for tests (grant expiry).
	Now func() time.Time
	// Logf receives the soft-failure log lines; defaults to log.Printf.
	Logf func(format string, args ...any)
	// RunLive, when set, reports whether a write-back grant's owning AgentRun
	// (an ownerReference on the grant's Secret, in Namespace) is still
	// running. A grant whose run is live keeps resolving past expiresAt: a
	// Remote Control run has no lifetime the engine knows at launch, and the
	// egress proxy renews its login with the grant for as long as it runs.
	// Nil: expiresAt alone decides, as for a grant no run adopted.
	RunLive func(ctx context.Context, owner metav1.OwnerReference) (bool, error)
}

// K8sSecretStore is the Kubernetes-Secret-backed Store and Enumerator
// (docs/adr/0034), replacing the Redis implementation whose pod restart cost
// every user in the cluster their Claude authorization.
//
// Structurally the sibling of idlink.K8sSecretStore: the same
// credstore.RecordStore primitive, the same AES-256-GCM field encryption under
// the same IDENTITY_LINK_ENCRYPTION_KEY (no new secret to provision), for the
// token/credentialsJson fields this credential has instead. Secret names,
// labels and data keys are byte-identical to the TypeScript store's, so
// existing links, credentials and write-back grants keep working.
//
// setup-token and login records live under DISTINCT object-name prefixes
// (see storeFor) so one subject can hold a live record of each kind
// independently, with neither Set nor Delete ever clobbering the other.
//
// Like the TS store, Get, Set, Delete, WaitForCompletion and
// ResolveWritebackToken soft-fail: an API or decryption failure is logged and
// reads as a miss / timeout / invalid grant, or is ignored, and never comes
// back as an error. ListSubjects, CreateWritebackToken and
// SweepExpiredWritebackTokens fail loudly (see each).
type K8sSecretStore struct {
	key    []byte
	opts   K8sStoreOptions
	logf   func(format string, args ...any)
	grants *credstore.RecordStore

	mu     sync.Mutex
	byKind map[Kind]*credstore.RecordStore
}

var (
	_ Store      = (*K8sSecretStore)(nil)
	_ Enumerator = (*K8sSecretStore)(nil)
)

// NewK8sSecretStore builds the store. key must be 32 bytes (see
// credstore.ParseKey).
func NewK8sSecretStore(key []byte, opts K8sStoreOptions) (*K8sSecretStore, error) {
	if err := credstore.CheckKey(key, "Claude-auth"); err != nil {
		return nil, err
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	logf := opts.Logf
	if logf == nil {
		logf = log.Printf
	}
	return &K8sSecretStore{
		key:  key,
		opts: opts,
		logf: logf,
		grants: credstore.NewRecordStore(credstore.Options{
			Client:       opts.Client,
			Namespace:    opts.Namespace,
			NamePrefix:   "claude-writeback-grant",
			KeyLabel:     "aktis.ai/grant",
			CommonLabels: map[string]string{"aktis.ai/credential": "claude-writeback-grant"},
		}),
		byKind: map[Kind]*credstore.RecordStore{},
	}, nil
}

func normalizeKind(kind Kind) Kind {
	if kind == "" {
		return KindSetupToken
	}
	return kind
}

func (s *K8sSecretStore) storeFor(kind Kind) *credstore.RecordStore {
	kind = normalizeKind(kind)
	s.mu.Lock()
	defer s.mu.Unlock()
	if rs, ok := s.byKind[kind]; ok {
		return rs
	}
	prefix := "claude-auth-setup-token"
	if kind == KindLogin {
		prefix = "claude-auth-login"
	}
	rs := credstore.NewRecordStore(credstore.Options{
		Client:     s.opts.Client,
		Namespace:  s.opts.Namespace,
		NamePrefix: prefix,
		KeyLabel:   "aktis.ai/subject",
		CommonLabels: map[string]string{
			"aktis.ai/credential":       "claude-auth",
			"aktis.ai/claude-auth-kind": string(kind),
		},
		PollInterval: s.opts.PollInterval,
		DisableWatch: s.opts.DisableWatch,
	})
	s.byKind[kind] = rs
	return rs
}

func (s *K8sSecretStore) fromFields(fields map[string]string, kind Kind) (*Record, error) {
	rec := &Record{Kind: normalizeKind(kind), CreatedAt: fields["createdAt"]}
	if k, ok := fields["kind"]; ok {
		rec.Kind = Kind(k)
	}
	var err error
	if v, ok := fields["token"]; ok {
		if rec.Token, err = credstore.DecryptField(s.key, v); err != nil {
			return nil, err
		}
	}
	if v, ok := fields["credentialsJson"]; ok {
		if rec.CredentialsJSON, err = credstore.DecryptField(s.key, v); err != nil {
			return nil, err
		}
	}
	return rec, nil
}

// Get implements Store; a failure is logged and reads as a miss.
func (s *K8sSecretStore) Get(ctx context.Context, subject string, kind Kind) (*Record, error) {
	fields, err := s.storeFor(kind).Get(ctx, subject)
	if err == nil && fields != nil {
		var rec *Record
		if rec, err = s.fromFields(fields, kind); err == nil {
			return rec, nil
		}
	}
	if err != nil {
		s.logf("K8sSecretClaudeTokenStore.get failed (treating as miss): %v", err)
	}
	return nil, nil
}

// ListSubjects implements Enumerator: every subject holding a record of kind,
// via a label-selector scan.
//
// Unlike Get/Set/Delete, this deliberately does NOT swallow its error. Those
// soft-fail because their caller has a sensible response to "no answer"
// (offer a link, skip the write). A sweep that reads a failed list as an
// empty one would silently do nothing forever, which is precisely the outcome
// it exists to prevent -- so the caller is told and can say so.
func (s *K8sSecretStore) ListSubjects(ctx context.Context, kind Kind) ([]string, error) {
	records, err := s.storeFor(kind).List(ctx, nil)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(records))
	for _, r := range records {
		out = append(out, r.Key)
	}
	return out, nil
}

// Set implements Store; a failure is logged and ignored, as in the TS store.
// Callers that must know (the renewer) read back.
func (s *K8sSecretStore) Set(ctx context.Context, subject string, record Record) error {
	if err := s.set(ctx, subject, record); err != nil {
		s.logf("K8sSecretClaudeTokenStore.set failed (ignored): %v", err)
	}
	return nil
}

func (s *K8sSecretStore) set(ctx context.Context, subject string, record Record) error {
	kind := normalizeKind(record.Kind)
	fields := map[string]string{"kind": string(kind), "createdAt": record.CreatedAt}
	var err error
	if record.Token != "" {
		if fields["token"], err = credstore.EncryptField(s.key, record.Token); err != nil {
			return err
		}
	}
	if record.CredentialsJSON != "" {
		if fields["credentialsJson"], err = credstore.EncryptField(s.key, record.CredentialsJSON); err != nil {
			return err
		}
	}
	return s.storeFor(kind).Put(ctx, subject, fields, nil)
}

// Delete implements Store; a failure is logged and ignored, as in the TS
// store.
func (s *K8sSecretStore) Delete(ctx context.Context, subject string, kind Kind) error {
	if err := s.storeFor(kind).Delete(ctx, subject); err != nil {
		s.logf("K8sSecretClaudeTokenStore.delete failed (ignored): %v", err)
	}
	return nil
}

// Rekey implements Store.
//
// Ordering here is load-bearing: refuse to clobber the destination, read the
// source, write, READ BACK, and only then delete the source.
//
// The destination check reads the raw record rather than going through Get,
// which turns any failure into a miss. A transient API error must not read as
// "not occupied", or the destination's live credential would be replaced by
// the source's; it is an error instead, and nothing is written. (A record
// that exists but won't decrypt counts as occupied for the same reason.)
//
// Set swallows its own errors by design, so an unverified delete could drop
// the human's only credential on a transient write failure -- the one outcome
// strictly worse than the extra login this method exists to avoid.
func (s *K8sSecretStore) Rekey(ctx context.Context, fromSubject, toSubject string, kind Kind) (RekeyResult, error) {
	if fromSubject == toSubject {
		return RekeyOccupied, nil
	}
	existing, err := s.storeFor(kind).Get(ctx, toSubject)
	if err != nil {
		return "", fmt.Errorf("rekey: reading destination %q: %w", toSubject, err)
	}
	if existing != nil {
		return RekeyOccupied, nil
	}
	record, _ := s.Get(ctx, fromSubject, kind)
	if record == nil {
		return RekeyNotFound, nil
	}
	_ = s.Set(ctx, toSubject, *record)
	if landed, _ := s.Get(ctx, toSubject, kind); landed == nil {
		return RekeyNotFound, nil
	}
	_ = s.Delete(ctx, fromSubject, kind)
	return RekeyMoved, nil
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// CreateWritebackToken implements Store.
//
// Only the token's SHA-256 is the record key, so the durable copy can't be
// replayed as a bearer token by anything that can read the namespace -- the
// same reason a server stores password hashes rather than passwords. The
// plaintext exists only in the mint response and the run's environment.
func (s *K8sSecretStore) CreateWritebackToken(ctx context.Context, subject string, ttl time.Duration) (string, string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", "", err
	}
	token := base64.RawURLEncoding.EncodeToString(raw)
	hashed := hashToken(token)
	// The TTL is recorded as given (floored to whole seconds), not clamped to
	// a minimum. Its predecessor clamped because Redis rejects a non-positive
	// EX; here expiry is enforced in ResolveWritebackToken, so clamping would
	// quietly turn "grant nothing" into "grant a second" -- and expiresAt
	// should mean what the caller asked for.
	seconds := math.Floor(ttl.Seconds())
	expiresAt := isoTime(time.UnixMilli(s.opts.Now().UnixMilli() + int64(seconds)*1000))
	// Fails loudly (unlike Set/Delete, which swallow): the caller injects the
	// returned token into an AgentRun, and a grant the API server never
	// accepted would look valid to the run and 401 on every write-back
	// attempt.
	if err := s.grants.Put(ctx, hashed, map[string]string{"subject": subject, "expiresAt": expiresAt}, nil); err != nil {
		return "", "", err
	}
	return token, s.grants.NameFor(hashed), nil
}

// SweepExpiredWritebackTokens implements Enumerator: it deletes every
// write-back grant whose window ended more than grace ago, and returns how
// many it deleted.
//
// The grants' only collector. A grant adopted by its AgentRun (the
// secretName CreateWritebackToken returns, handed to the run as an owner
// target) goes with the run only if the run is deleted, which a finished run
// is not; a grant whose run never launched has no owner at all. Kubernetes
// has no TTL on a Secret, so without this sweep both linger forever. An
// expired grant is kept only while its run is live (RunLive); anything else
// past expiresAt already resolves to nothing, so deleting it changes no
// behaviour. grace only keeps clock skew between replicas from racing a
// run's last write-back.
//
// A grant without a parseable expiresAt is left alone rather than guessed at:
// ResolveWritebackToken treats it as unexpired, so deleting it could revoke a
// live grant. A failed list (or delete) is an error: a sweep that read a
// failure as "nothing to do" would do nothing forever.
func (s *K8sSecretStore) SweepExpiredWritebackTokens(ctx context.Context, now time.Time, grace time.Duration) (int, error) {
	records, err := s.grants.List(ctx, nil)
	if err != nil {
		return 0, err
	}
	cutoff := now.Add(-grace)
	deleted := 0
	for _, r := range records {
		expiresAt, ok := parseISO(r.Fields["expiresAt"])
		if !ok || expiresAt.After(cutoff) {
			continue
		}
		// An expired grant whose run is still live keeps authorizing it
		// (RunLive), so it stays. Once the run is over it is swept like any
		// other: a finished AgentRun is not deleted (the engine deletes only
		// a run it gave up on), so garbage collection would never reclaim it.
		// A run that cannot be read leaves the grant for the next sweep
		// rather than revoking a login a live run may still be using.
		if owner := agentRunOwner(r.Owners); s.opts.RunLive != nil && owner != nil {
			live, err := s.opts.RunLive(ctx, *owner)
			if err != nil {
				s.logf("K8sSecretClaudeTokenStore.sweepExpiredWritebackTokens: cannot read AgentRun %s (keeping its grant): %v", owner.Name, err)
				continue
			}
			if live {
				continue
			}
		}
		if err := s.grants.Delete(ctx, r.Key); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

// ResolveWritebackToken implements Store; "" for an unknown or expired token
// (and, logged, on a read failure).
func (s *K8sSecretStore) ResolveWritebackToken(ctx context.Context, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	rec, err := s.grants.GetRecord(ctx, hashToken(token))
	if err != nil {
		s.logf("K8sSecretClaudeTokenStore.resolveWritebackToken failed (treating as invalid): %v", err)
		return "", nil
	}
	if rec == nil || rec.Fields["subject"] == "" {
		return "", nil
	}
	fields := rec.Fields
	// Expiry is enforced HERE, not by the store: Kubernetes has no TTL on a
	// Secret, so a grant whose object outlives its window (the owning
	// AgentRun not yet swept, or never created because the launch failed)
	// must still stop authorizing write-backs at the time it was minted for.
	if exp, ok := parseISO(fields["expiresAt"]); ok && !exp.After(s.opts.Now()) && !s.runLive(ctx, rec.Owners) {
		return "", nil
	}
	return fields["subject"], nil
}

// runLive: whether an expired grant's owning AgentRun is still running, so
// the grant lasts as long as its run. False without RunLive, without an
// AgentRun owner, or when the run cannot be read.
func (s *K8sSecretStore) runLive(ctx context.Context, owners []metav1.OwnerReference) bool {
	owner := agentRunOwner(owners)
	if s.opts.RunLive == nil || owner == nil {
		return false
	}
	live, err := s.opts.RunLive(ctx, *owner)
	if err != nil {
		s.logf("K8sSecretClaudeTokenStore.resolveWritebackToken: cannot read AgentRun %s (treating the expired grant as invalid): %v", owner.Name, err)
		return false
	}
	return live
}

// agentRunOwner is the AgentRun among a grant Secret's owners, if any.
func agentRunOwner(owners []metav1.OwnerReference) *metav1.OwnerReference {
	for i := range owners {
		if owners[i].Kind == "AgentRun" {
			return &owners[i]
		}
	}
	return nil
}

// WaitForCompletion implements Store; a failure reads as a timeout.
func (s *K8sSecretStore) WaitForCompletion(ctx context.Context, subject string, timeout time.Duration, kind Kind) (*Record, error) {
	fields := s.storeFor(kind).WaitFor(ctx, subject, timeout)
	if fields == nil {
		return nil, nil
	}
	rec, err := s.fromFields(fields, kind)
	if err != nil {
		s.logf("K8sSecretClaudeTokenStore.waitForCompletion failed (treating as timeout): %v", err)
		return nil, nil
	}
	return rec, nil
}

// parseISO is Date.parse for the ISO timestamps this store writes; ok=false
// is NaN.
func parseISO(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	return t, err == nil
}
