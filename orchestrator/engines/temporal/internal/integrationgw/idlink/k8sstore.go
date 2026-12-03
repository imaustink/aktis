package idlink

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
)

// AccountIDLabel indexes a link record by its provider account id
// (docs/adr/0049 §5). The value is a hash: account ids are not all valid
// label values (Atlassian's contain `:`), and a label is an index, not the
// record -- the exact accountId field is re-checked on every hit, so a
// truncated-hash collision can never resolve the wrong subject.
const AccountIDLabel = "aktis.ai/account-id"

// AccountIDLabelValue is AccountIDLabel's value for accountID.
func AccountIDLabelValue(accountID string) string {
	sum := sha256.Sum256([]byte(accountID))
	return hex.EncodeToString(sum[:])[:63]
}

// K8sStoreOptions configures K8sSecretStore.
type K8sStoreOptions struct {
	Client    corev1client.SecretsGetter
	Namespace string
	// PollInterval overrides credstore.DefaultPollInterval (tests).
	PollInterval time.Duration
	DisableWatch bool
	// Logf receives the soft-failure log lines; defaults to log.Printf.
	Logf func(format string, args ...any)
}

// K8sSecretStore is the Kubernetes-Secret-backed Store (docs/adr/0034),
// replacing the Redis implementation that lost every link in the cluster
// when its persistence-disabled pod restarted.
//
// It sets no expiry on its records: an account link is durable state that
// persists until the user re-links.
//
// token/refreshToken are encrypted at rest (AES-256-GCM);
// githubLogin/expiresAt/refreshExpiresAt/accountId stay plaintext so a record
// is inspectable with kubectl without the key, and so "who is this?" can be
// answered without touching ciphertext. Secret names, labels and data keys
// are byte-identical to the TypeScript store's.
//
// Get, Set and WaitForCompletion soft-fail exactly as the TS store did: an
// API or decryption failure is logged and reads as a miss (Get, Wait) or is
// ignored (Set). Delete and FindSubjectsByAccount propagate their errors.
type K8sSecretStore struct {
	key  []byte
	opts K8sStoreOptions
	logf func(format string, args ...any)

	mu sync.Mutex
	// One RecordStore per provider, created on demand: the provider belongs
	// in the object-name prefix (so `identity-link-github-<hash>` says what
	// it is at a glance) rather than being folded into the hashed key, which
	// would make every record's name equally opaque.
	perProvider map[string]*credstore.RecordStore
}

// NewK8sSecretStore builds the store. key must be 32 bytes (see
// credstore.ParseKey).
func NewK8sSecretStore(key []byte, opts K8sStoreOptions) (*K8sSecretStore, error) {
	if err := credstore.CheckKey(key, "Identity-link"); err != nil {
		return nil, err
	}
	logf := opts.Logf
	if logf == nil {
		logf = log.Printf
	}
	return &K8sSecretStore{key: key, opts: opts, logf: logf, perProvider: map[string]*credstore.RecordStore{}}, nil
}

var slugInvalid = regexp.MustCompile(`[^a-z0-9]+`)

// providerSlug sanitizes a provider name to DNS-1123 for the object name. In
// practice it is always a plain lowercase word; this guards against a future
// provider name with a character that would make every write 422.
func providerSlug(provider string) string {
	slug := strings.Trim(slugInvalid.ReplaceAllString(strings.ToLower(provider), "-"), "-")
	if slug == "" {
		return "provider"
	}
	return slug
}

func (s *K8sSecretStore) storeFor(provider string) *credstore.RecordStore {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rs, ok := s.perProvider[provider]; ok {
		return rs
	}
	slug := providerSlug(provider)
	rs := credstore.NewRecordStore(credstore.Options{
		Client:     s.opts.Client,
		Namespace:  s.opts.Namespace,
		NamePrefix: "identity-link-" + slug,
		KeyLabel:   "aktis.ai/subject",
		CommonLabels: map[string]string{
			"aktis.ai/credential": "identity-link",
			"aktis.ai/provider":   slug,
		},
		PollInterval: s.opts.PollInterval,
		DisableWatch: s.opts.DisableWatch,
	})
	s.perProvider[provider] = rs
	return rs
}

func (s *K8sSecretStore) fromFields(fields map[string]string) (*LinkedCredential, error) {
	token, err := credstore.DecryptField(s.key, fields["token"])
	if err != nil {
		return nil, err
	}
	cred := &LinkedCredential{
		GithubLogin:      fields["githubLogin"],
		ExpiresAt:        fields["expiresAt"],
		RefreshExpiresAt: fields["refreshExpiresAt"],
		Token:            token,
		AccountID:        fields["accountId"],
	}
	if rt := fields["refreshToken"]; rt != "" {
		if cred.RefreshToken, err = credstore.DecryptField(s.key, rt); err != nil {
			return nil, err
		}
	}
	return cred, nil
}

// Get implements Store; failures are logged and read as a miss.
func (s *K8sSecretStore) Get(ctx context.Context, provider, subject string) (*LinkedCredential, error) {
	fields, err := s.storeFor(provider).Get(ctx, subject)
	if err == nil && fields != nil {
		var cred *LinkedCredential
		if cred, err = s.fromFields(fields); err == nil {
			return cred, nil
		}
	}
	if err != nil {
		s.logf("K8sSecretIdentityLinkStore.get failed (treating as miss): %v", err)
	}
	return nil, nil
}

// Set implements Store; failures are logged and ignored, as in the TS store.
func (s *K8sSecretStore) Set(ctx context.Context, provider, subject string, cred LinkedCredential) error {
	if err := s.set(ctx, provider, subject, cred); err != nil {
		s.logf("K8sSecretIdentityLinkStore.set failed (ignored): %v", err)
	}
	return nil
}

func (s *K8sSecretStore) set(ctx context.Context, provider, subject string, cred LinkedCredential) error {
	token, err := credstore.EncryptField(s.key, cred.Token)
	if err != nil {
		return err
	}
	fields := map[string]string{
		"githubLogin": cred.GithubLogin,
		"expiresAt":   cred.ExpiresAt,
		"token":       token,
	}
	// Omitted rather than written empty: a Secret field is a string, so an
	// absent refresh token and an empty one would otherwise be
	// indistinguishable on read.
	if cred.RefreshExpiresAt != "" {
		fields["refreshExpiresAt"] = cred.RefreshExpiresAt
	}
	if cred.RefreshToken != "" {
		if fields["refreshToken"], err = credstore.EncryptField(s.key, cred.RefreshToken); err != nil {
			return err
		}
	}
	var labels map[string]string
	// Plaintext like githubLogin: an account id is not secret, and the KB ACL
	// pre-filter and the /identity route both read it back.
	if cred.AccountID != "" {
		fields["accountId"] = cred.AccountID
		labels = map[string]string{AccountIDLabel: AccountIDLabelValue(cred.AccountID)}
	}
	return s.storeFor(provider).Put(ctx, subject, fields, labels)
}

// FindSubjectsByAccount implements AccountFinder. A failed list is an error.
func (s *K8sSecretStore) FindSubjectsByAccount(ctx context.Context, provider, accountID string) ([]string, error) {
	if accountID == "" {
		return []string{}, nil
	}
	records, err := s.storeFor(provider).List(ctx, map[string]string{AccountIDLabel: AccountIDLabelValue(accountID)})
	if err != nil {
		return nil, err
	}
	out := []string{}
	for _, r := range records {
		// The label is a hashed index; the plaintext field is the answer.
		if r.Fields["accountId"] == accountID {
			out = append(out, r.Key)
		}
	}
	return out, nil
}

// WaitForCompletion implements Store; a failure reads as a timeout.
func (s *K8sSecretStore) WaitForCompletion(ctx context.Context, provider, subject string, timeout time.Duration) (*LinkedCredential, error) {
	fields := s.storeFor(provider).WaitFor(ctx, subject, timeout)
	if fields == nil {
		return nil, nil
	}
	cred, err := s.fromFields(fields)
	if err != nil {
		s.logf("K8sSecretIdentityLinkStore.waitForCompletion failed (treating as timeout): %v", err)
		return nil, nil
	}
	return cred, nil
}

// Delete implements Store. Unlike Set, failures propagate: a Disconnect that
// silently left the credential in place would tell the user it was gone
// while agents kept using it.
func (s *K8sSecretStore) Delete(ctx context.Context, provider, subject string) error {
	return s.storeFor(provider).Delete(ctx, subject)
}
