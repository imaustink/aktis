package connections

import (
	"context"
	"strings"
	"time"

	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore"
)

// PrincipalDirectory maps a verified email to the chat subject
// (`openwebui:<id>`) whose credentials the Connections page manages
// (docs/adr/0046).
//
// Needed because the page and the chat know the same human by different
// names: the page signs in against the IdP and learns an email, while every
// stored credential is keyed by Open WebUI's internal user id. Open WebUI
// forwards both in the signed per-request JWT, so agent-orchestrator records
// the pair here each time it verifies one (PUT /connections/api/principals).
//
// The mapping is deliberately the only thing written -- no credential is
// ever re-keyed onto the email. Re-keying is what produced the PR #144 triage
// re-authorization loop; a lookup table cannot.
//
// Latest write wins. Open WebUI enforces one account per email, so two live
// subjects cannot both claim one; a newer subject for an email means the old
// account was deleted and recreated, and following it is the right answer.
type PrincipalDirectory interface {
	Record(ctx context.Context, email, subject string) error
	// Lookup returns "" when the email is unknown.
	Lookup(ctx context.Context, email string) (string, error)
}

// K8sSecretPrincipalDirectory is the Secret-backed PrincipalDirectory.
type K8sSecretPrincipalDirectory struct {
	store *credstore.RecordStore
	now   func() time.Time
}

// NewK8sSecretPrincipalDirectory builds the directory in namespace.
func NewK8sSecretPrincipalDirectory(client corev1client.SecretsGetter, namespace string) *K8sSecretPrincipalDirectory {
	return &K8sSecretPrincipalDirectory{
		store: credstore.NewRecordStore(credstore.Options{
			Client:       client,
			Namespace:    namespace,
			NamePrefix:   "connections-principal",
			KeyLabel:     "aktis.ai/email",
			CommonLabels: map[string]string{"aktis.ai/credential": "connections-principal"},
		}),
		now: time.Now,
	}
}

// Record implements PrincipalDirectory.
func (d *K8sSecretPrincipalDirectory) Record(ctx context.Context, email, subject string) error {
	key := NormalizeEmail(email)
	// Skips the write when nothing changed -- the orchestrator calls this
	// once per user per process, but a fleet restart would otherwise rewrite
	// every record at once.
	existing, err := d.store.Get(ctx, key)
	if err != nil {
		return err
	}
	if existing != nil && existing["subject"] == subject {
		return nil
	}
	return d.store.Put(ctx, key, map[string]string{
		"subject":   subject,
		"updatedAt": d.now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}, nil)
}

// Lookup implements PrincipalDirectory.
func (d *K8sSecretPrincipalDirectory) Lookup(ctx context.Context, email string) (string, error) {
	fields, err := d.store.Get(ctx, NormalizeEmail(email))
	if err != nil || fields == nil {
		return "", err
	}
	return fields["subject"], nil
}

// NormalizeEmail is the directory's key form.
func NormalizeEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}
