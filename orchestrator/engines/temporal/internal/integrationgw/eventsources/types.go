// Package eventsources is the integration gateway's view of EventSource CRs
// (ADR 0048, docs/event-triggers.md §1): how events ARRIVE and how far they
// are trusted, plus the two credentials the event routes check -- a source's
// webhook Secret ([SecretKeyReader]) and a cron tick's projected
// ServiceAccount token ([JWKSAuthenticator]).
//
// Matching EventTriggers is the orchestrator's business; the gateway reads
// them only to skip sender lookups for deliveries none could match.
//
// A source is validated once, when it is seen. A source whose spec is
// malformed is UNUSABLE -- its route answers 404 exactly as if it did not
// exist, and the reason is logged. Sender CEL is not compiled here: this
// process has no CEL runtime. The orchestrator evaluates it per delivery
// (`/events/prefilter`), and an expression that doesn't compile fails that
// evaluation, which drops the delivery -- the same fail-closed outcome: a
// half-understood sender gate never runs as if there were none.
//
// The gateway does not gate on the CR's Ready condition. core-controller
// computes that independently (and its cron readiness depends on its own tick
// configuration); serving or refusing a route is decided by whether THIS
// process could compile the source.
package eventsources

// The CR types below mirror core-controller's api/v1alpha2/eventsource_types.go
// (same JSON field names), which owns the CRD schema. Optional scalars whose absence must be told apart from a zero value
// are pointers.

// EventSource is an EventSource custom resource.
type EventSource struct {
	APIVersion string     `json:"apiVersion,omitempty"`
	Kind       string     `json:"kind,omitempty"`
	Metadata   ObjectMeta `json:"metadata"`
	Spec       Spec       `json:"spec"`
}

// ObjectMeta is the slice of Kubernetes object metadata the gateway reads.
type ObjectMeta struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace,omitempty"`
	UID             string `json:"uid,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
	Generation      int64  `json:"generation,omitempty"`
}

// Spec is an EventSource's spec. Exactly one of Webhook, Cron, Run and
// Conflicts must be set.
type Spec struct {
	Webhook   *WebhookSource   `json:"webhook,omitempty"`
	Cron      *CronSource      `json:"cron,omitempty"`
	Run       *RunSource       `json:"run,omitempty"`
	Conflicts *ConflictsSource `json:"conflicts,omitempty"`
	Sender    *EventSender     `json:"sender,omitempty"`
}

// VerifyScheme is how a webhook delivery is authenticated.
type VerifyScheme string

// The supported webhook verification schemes.
const (
	VerifyHMACSHA256 VerifyScheme = "hmacSha256"
	VerifySlackV0    VerifyScheme = "slackV0"
	VerifyBearer     VerifyScheme = "bearer"
)

// SecretKeySelector points at one key of one Secret in the source's
// namespace.
type SecretKeySelector struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

// WebhookVerify is a webhook source's verification config.
type WebhookVerify struct {
	Scheme    VerifyScheme      `json:"scheme"`
	Header    string            `json:"header,omitempty"`
	Prefix    string            `json:"prefix,omitempty"`
	SecretRef SecretKeySelector `json:"secretRef"`
}

// WebhookSource is `spec.webhook`.
type WebhookSource struct {
	Verify           WebhookVerify `json:"verify"`
	DeliveryIDHeader string        `json:"deliveryIdHeader,omitempty"`
}

// CronSource is `spec.cron`. Payload is arbitrary JSON, decoded as
// encoding/json decodes into an interface value.
type CronSource struct {
	Schedule string `json:"schedule"`
	TimeZone string `json:"timeZone,omitempty"`
	Suspend  bool   `json:"suspend,omitempty"`
	Payload  any    `json:"payload,omitempty"`
}

// RunSource is `spec.run` (docs/adr/0052 §1): it receives the gateway's
// synthetic run-completion events for triggers that set `onComplete.emitTo`
// to it, and has no configuration of its own.
type RunSource struct{}

// ConflictsSource is `spec.conflicts` (docs/adr/0055 §1): the gateway sweeps
// the open pull requests Author opened and emits one `conflict` event per PR
// that conflicts with its base, once per base commit.
type ConflictsSource struct {
	// Author is a GitHub search `author:` qualifier, e.g. "app/k5s-bot".
	Author *string `json:"author,omitempty"`
	// IntervalSeconds between sweeps; min 60, default 300. A float so a
	// fractional value is seen and rejected rather than truncated.
	IntervalSeconds *float64 `json:"intervalSeconds,omitempty"`
	// SkipLabels: PRs carrying any of these are skipped (work in flight).
	SkipLabels []string `json:"skipLabels,omitempty"`
}

// EventSender is `spec.sender`: CEL that extracts the delivery's sender.
type EventSender struct {
	Provider       *string `json:"provider,omitempty"`
	LoginFrom      *string `json:"loginFrom,omitempty"`
	IsBotFrom      *string `json:"isBotFrom,omitempty"`
	RepositoryFrom *string `json:"repositoryFrom,omitempty"`
	// AccountIDFrom is CEL for the sender's immutable account id
	// (docs/adr/0049 §5).
	AccountIDFrom *string `json:"accountIdFrom,omitempty"`
	DropBots      *bool   `json:"dropBots,omitempty"`
}
