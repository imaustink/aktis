package credstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
)

// RecordKeyField is the Secret data key holding the record's own plaintext
// key.
//
// The object NAME is a hash, so this is the only lossless record of whose
// credential a Secret is: the mirrored label is sanitized for Kubernetes'
// charset (`openwebui:1234` becomes `openwebui-1234`) and truncated at 63
// characters, so it is a search aid, not an identifier. Without this, a
// credential filed under an unexpected subject -- the class of bug ADR
// 0029/0031 are about -- could be seen to exist but not attributed.
//
// Not secret: these keys are logins and user ids. Stripped from what Get and
// List return, so a record's own fields are all a store ever sees.
const RecordKeyField = "_recordKey"

// DefaultPollInterval is how often WaitFor re-reads while waiting.
const DefaultPollInterval = 5 * time.Second

// Options configures one record type's RecordStore.
type Options struct {
	// Client is typically clientset.CoreV1(). The verbs used (get, list,
	// create, update, delete, watch on secrets) are exactly what the
	// gateway's RBAC Role grants.
	Client corev1client.SecretsGetter
	// Namespace the records live in -- the gateway's own, via the downward API.
	Namespace string
	// NamePrefix identifies this record type, e.g. `identity-link-github`.
	NamePrefix string
	// KeyLabel is the label key the plaintext record key is mirrored onto
	// for `kubectl get -l`.
	KeyLabel string
	// CommonLabels are stamped on every record, so an operator (and a
	// cleanup sweep, via List) can find them all.
	CommonLabels map[string]string
	// PollInterval overrides DefaultPollInterval (tests).
	PollInterval time.Duration
	// DisableWatch makes WaitFor poll only.
	DisableWatch bool
}

// Record is one stored record as List returns it.
type Record struct {
	Key    string
	Fields map[string]string
	// Owners are the Secret's ownerReferences (e.g. the AgentRun a
	// write-back grant was adopted by).
	Owners []metav1.OwnerReference
}

// RecordStore is one record type's worth of Secret-backed storage: a durable,
// arbitrarily-keyed record per Secret (docs/adr/0034).
//
// # Why Secrets
//
// These records were in Redis, which runs with persistence disabled on an
// emptyDir. It restarted, every stored credential and identity link in the
// cluster went with it, and the next turn asked a human who had linked months
// earlier to link again. Durability of a credential is the platform's job, so
// these live in etcd now, backed up with the cluster.
//
// # Naming
//
// Record keys are things like `openwebui:1234` and `github:imaustink` -- a
// colon is not legal in a DNS-1123 object name, and an IdP `sub` can exceed
// 253 characters. So the object name is `<prefix>-<sha256(key)[:16 hex]>`,
// which sidesteps both and keeps every read an exact get by computed name: no
// listing, no label-selector scan on the read path. 64 bits is ample: these
// keys are not attacker-chosen, and a collision would need two of this
// deployment's own users.
//
// One store per (credential store, record kind), so each kind gets its own
// prefix -- which lets one subject hold, say, a `setup-token` and a `login`
// credential independently.
type RecordStore struct {
	client       corev1client.SecretsGetter
	namespace    string
	namePrefix   string
	keyLabel     string
	commonLabels map[string]string
	pollInterval time.Duration
	disableWatch bool
}

// NewRecordStore builds a RecordStore.
func NewRecordStore(o Options) *RecordStore {
	poll := o.PollInterval
	if poll <= 0 {
		poll = DefaultPollInterval
	}
	return &RecordStore{
		client:       o.Client,
		namespace:    o.Namespace,
		namePrefix:   o.NamePrefix,
		keyLabel:     o.KeyLabel,
		commonLabels: o.CommonLabels,
		pollInterval: poll,
		disableWatch: o.DisableWatch,
	}
}

// NameFor is the Secret name for a record key (see Naming above).
func (s *RecordStore) NameFor(key string) string {
	sum := sha256.Sum256([]byte(key))
	return s.namePrefix + "-" + hex.EncodeToString(sum[:])[:16]
}

func (s *RecordStore) secrets() corev1client.SecretInterface { return s.client.Secrets(s.namespace) }

var (
	labelInvalid  = regexp.MustCompile(`[^A-Za-z0-9._-]`)
	labelLeading  = regexp.MustCompile(`^[^A-Za-z0-9]+`)
	labelTrailing = regexp.MustCompile(`[^A-Za-z0-9]+$`)
)

// SanitizeLabelValue makes raw a legal label value: at most 63 characters of
// [A-Za-z0-9._-], starting and ending alphanumeric, "unknown" if nothing is
// left. Lossy -- a search aid, never an identifier.
func SanitizeLabelValue(raw string) string {
	cleaned := labelLeading.ReplaceAllString(labelInvalid.ReplaceAllString(raw, "-"), "")
	if len(cleaned) > 63 {
		cleaned = cleaned[:63]
	}
	if cleaned = labelTrailing.ReplaceAllString(cleaned, ""); cleaned == "" {
		return "unknown"
	}
	return cleaned
}

// IsNotFound reports whether err means "no such object", as opposed to a
// failure that must not be read as an empty store.
//
// The distinction is load-bearing: treating every error as a miss makes a
// transient API-server blip look exactly like "this user never linked", and
// ADR 0031's pre-flight acts on that answer by offering a link. So a 404 (and
// only a 404) is a miss; everything else propagates.
func IsNotFound(err error) bool { return apierrors.IsNotFound(err) }

// IsConflict reports whether err means "an object with that name already
// exists", which Put turns into an update.
func IsConflict(err error) bool { return apierrors.IsAlreadyExists(err) }

// Get reads a record's fields; (nil, nil) when there is none.
//
// Any failure other than a 404 is returned as an error, so the caller can
// tell a genuine miss from a failure it must not treat as one.
func (s *RecordStore) Get(ctx context.Context, key string) (map[string]string, error) {
	rec, err := s.GetRecord(ctx, key)
	if rec == nil || err != nil {
		return nil, err
	}
	return rec.Fields, nil
}

// GetRecord is Get with the Secret's ownerReferences; (nil, nil) when there
// is no record.
func (s *RecordStore) GetRecord(ctx context.Context, key string) (*Record, error) {
	secret, err := s.secrets().Get(ctx, s.NameFor(key), metav1.GetOptions{})
	if err != nil {
		if IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	fields := make(map[string]string, len(secret.Data))
	for field, value := range secret.Data {
		if field == RecordKeyField {
			continue // bookkeeping, not part of the record
		}
		fields[field] = string(value)
	}
	// A Secret that exists but carries no fields is a corrupt record, not a
	// credential -- report it absent so the caller re-links rather than
	// handing a half-record to a decryptor.
	if len(fields) == 0 {
		return nil, nil
	}
	return &Record{Key: key, Fields: fields, Owners: secret.OwnerReferences}, nil
}

// Put creates or replaces a record. extraLabels are indexes a caller can List
// by without a key; CommonLabels and the key label win over them.
//
// Create-then-update-on-conflict rather than server-side apply, so it needs
// no read-before-write. Only AlreadyExists becomes an update; anything else
// (a missing RBAC rule, an unreachable API server) surfaces as itself rather
// than being retried into a second, misleading failure.
func (s *RecordStore) Put(ctx context.Context, key string, fields, extraLabels map[string]string) error {
	name := s.NameFor(key)
	labels := make(map[string]string, len(extraLabels)+len(s.commonLabels)+1)
	for k, v := range extraLabels {
		labels[k] = v
	}
	for k, v := range s.commonLabels {
		labels[k] = v
	}
	labels[s.keyLabel] = SanitizeLabelValue(key)

	// Data rather than the TS's stringData: the API server folds stringData
	// into data on write, so the stored object is identical.
	data := make(map[string][]byte, len(fields)+1)
	for k, v := range fields {
		data[k] = []byte(v)
	}
	data[RecordKeyField] = []byte(key)

	body := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: s.namespace, Labels: labels},
		Data:       data,
	}
	_, err := s.secrets().Create(ctx, body, metav1.CreateOptions{})
	if err == nil || !IsConflict(err) {
		return err
	}
	_, err = s.secrets().Update(ctx, body, metav1.UpdateOptions{})
	return err
}

// Delete removes a record. One already gone is a success.
func (s *RecordStore) Delete(ctx context.Context, key string) error {
	err := s.secrets().Delete(ctx, s.NameFor(key), metav1.DeleteOptions{})
	if err != nil && !IsNotFound(err) {
		return err
	}
	return nil
}

// List returns every record of this type (CommonLabels plus extraLabels as a
// label selector).
//
// The one label-selector scan here, and a deliberate exception to "no
// listing", which is a rule about the READ path. A maintenance sweep has no
// key to compute a name from; enumerating is the task. Never call it on a
// request path, and never to answer "does this subject have a record" (Get).
//
// Records whose plaintext key was not stored are skipped rather than guessed
// at: the name is a one-way hash, and acting on an unattributable credential
// is worse than leaving it alone. A failed list is an error, not an empty
// result.
func (s *RecordStore) List(ctx context.Context, extraLabels map[string]string) ([]Record, error) {
	merged := make(map[string]string, len(s.commonLabels)+len(extraLabels))
	for k, v := range s.commonLabels {
		merged[k] = v
	}
	for k, v := range extraLabels {
		merged[k] = v
	}
	pairs := make([]string, 0, len(merged))
	for k, v := range merged {
		pairs = append(pairs, k+"="+v)
	}
	sort.Strings(pairs)

	list, err := s.secrets().List(ctx, metav1.ListOptions{LabelSelector: strings.Join(pairs, ",")})
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, secret := range list.Items {
		var key string
		fields := map[string]string{}
		for field, value := range secret.Data {
			if field == RecordKeyField {
				key = string(value)
			} else {
				fields[field] = string(value)
			}
		}
		if key == "" || len(fields) == 0 {
			continue
		}
		out = append(out, Record{Key: key, Fields: fields, Owners: secret.OwnerReferences})
	}
	return out, nil
}

// WaitFor returns a record once it exists for key, or nil at timeout (or when
// ctx ends). It replaces the Redis pub/sub wait the stores used to share.
//
// Watch AND poll, deliberately both rather than a fallback: the watch makes
// the common case immediate (the user finishes linking in their browser, the
// turn continues within a second), and the poll means a watch that never
// established, silently died, or dropped an event costs at most one poll
// interval. "Try watch, else poll" only handles the failures that announce
// themselves.
//
// Both paths resolve by re-reading through Get, so a caller never receives a
// record assembled from a watch event's payload: one read path. A failed read
// is not an answer; the next one or the timeout decides.
func (s *RecordStore) WaitFor(ctx context.Context, key string, timeout time.Duration) map[string]string {
	if f, err := s.Get(ctx, key); err == nil && f != nil {
		return f
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	probe := func() map[string]string {
		f, err := s.Get(ctx, key)
		if err != nil {
			return nil
		}
		return f
	}

	var events <-chan watch.Event
	if !s.disableWatch {
		// By name, so the API server does the filtering: this connection is
		// open for a human OAuth round-trip and has no business receiving
		// every Secret event in the namespace.
		w, err := s.secrets().Watch(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + s.NameFor(key)})
		if err == nil {
			defer w.Stop()
			events = w.ResultChan()
		}
		// Re-check now the watch is (or failed to be) established, closing
		// the gap between the first read and the watch taking effect.
		if f := probe(); f != nil {
			return f
		}
	}

	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case ev, ok := <-events:
			if !ok {
				events = nil // watch ended; the poll carries on
				continue
			}
			if ev.Type != watch.Added && ev.Type != watch.Modified {
				continue
			}
		}
		if f := probe(); f != nil {
			return f
		}
	}
}
