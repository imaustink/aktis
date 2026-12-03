package eventsources

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

// Plural is the EventSource CRD's resource name.
const Plural = "eventsources"

// SourceKind is what a compiled source does.
type SourceKind string

// The source kinds.
const (
	// KindWebhook: deliveries arrive at the source's webhook route.
	KindWebhook SourceKind = "webhook"
	// KindCron: core-controller's CronJob ticks the source's tick route.
	KindCron SourceKind = "cron"
	// KindRun (docs/adr/0052 §1) receives this gateway's own run-completion
	// events. It has no route (no path, no verify) -- nothing outside this
	// process can deliver to it, which is what lets a run event carry a
	// sender the gateway re-verified itself rather than one a caller claimed.
	KindRun SourceKind = "run"
	// KindConflicts (docs/adr/0055 §1): the gateway sweeps an author's open
	// pull requests and emits a `conflict` event for each one that conflicts
	// with its base. No route either -- the gateway is the only producer.
	KindConflicts SourceKind = "conflicts"
)

// Source is a usable (compiled) EventSource. Exactly the field matching Kind
// is set (Sender only, and optionally, for KindWebhook). Treat it as
// read-only: registries hand out shared pointers.
type Source struct {
	Name      string
	Kind      SourceKind
	Webhook   *WebhookSource     // KindWebhook
	Sender    *CompiledSender    // KindWebhook, when spec.sender is set
	Cron      *CronSource        // KindCron
	Conflicts *CompiledConflicts // KindConflicts
}

// CompiledSender is a webhook source's validated sender block.
type CompiledSender struct {
	// Provider is always "github".
	Provider string
	// Expressions is the CEL, as written. It is evaluated per delivery by the
	// orchestrator (`/events/prefilter`), the one CEL runtime. One that
	// doesn't compile (asked of `/events/compile` by the server) makes the
	// source 404, as an unknown one does; core-controller's Ready condition
	// reports it too (InvalidCEL).
	Expressions orchestrator.SenderExpressions
	// DropBots (default true) drops bot-authored events: the self-trigger
	// guard.
	DropBots bool
}

// CompiledConflicts is a conflicts source's validated config.
type CompiledConflicts struct {
	Author     string
	Interval   time.Duration
	SkipLabels []string
}

// DefaultConflictsIntervalSeconds is spec.conflicts.intervalSeconds when unset.
const DefaultConflictsIntervalSeconds = 300

const minConflictsIntervalSeconds = 60

// conflictsAuthor mirrors the CRD's pattern for spec.conflicts.author (a
// GitHub search `author:` qualifier). Anchored, so nothing can smuggle extra
// search qualifiers into the sweep's query.
var conflictsAuthor = regexp.MustCompile(`^(app/)?[A-Za-z0-9][A-Za-z0-9-]*(\[bot\])?$`)

var verifySchemes = []VerifyScheme{VerifyHMACSHA256, VerifySlackV0, VerifyBearer}

// errSenderNotWebhook is shared by every non-webhook kind.
var errSenderNotWebhook = errors.New("spec.sender is only valid with spec.webhook")

// jsonish renders v the way JSON.stringify did in the TypeScript gateway's
// messages ("undefined" for an absent value).
func jsonish[T any](v *T) string {
	if v == nil {
		return "undefined"
	}
	b, _ := json.Marshal(*v)
	return string(b)
}

func checkField(field string, expr *string) (string, error) {
	if expr == nil || strings.TrimSpace(*expr) == "" {
		return "", fmt.Errorf("%s is empty", field)
	}
	return *expr, nil
}

// Decode reads an EventSource from an unstructured object (an informer item).
func Decode(obj *unstructured.Unstructured) (*EventSource, error) {
	raw, err := json.Marshal(obj.Object)
	if err != nil {
		return nil, err
	}
	var es EventSource
	if err := json.Unmarshal(raw, &es); err != nil {
		return nil, fmt.Errorf("unreadable spec: %w", err)
	}
	return &es, nil
}

// CompileUnstructured is [Decode] then [Compile].
func CompileUnstructured(obj *unstructured.Unstructured) (*Source, error) {
	es, err := Decode(obj)
	if err != nil {
		return nil, err
	}
	return Compile(es)
}

// Compile validates resource and returns its usable form, or the reason it is
// unusable.
func Compile(resource *EventSource) (*Source, error) {
	if resource == nil || resource.Metadata.Name == "" {
		return nil, errors.New("missing metadata.name")
	}
	name := resource.Metadata.Name
	spec := resource.Spec
	set := 0
	for _, present := range []bool{spec.Webhook != nil, spec.Cron != nil, spec.Run != nil, spec.Conflicts != nil} {
		if present {
			set++
		}
	}
	if set != 1 {
		return nil, errors.New("exactly one of spec.webhook / spec.cron / spec.run / spec.conflicts must be set")
	}

	switch {
	case spec.Conflicts != nil:
		// Like a run source, its events' sender is chosen and verified by
		// the gateway (the PR's assignee), never evaluated out of a body.
		if spec.Sender != nil {
			return nil, errSenderNotWebhook
		}
		c := spec.Conflicts
		if c.Author == nil || !conflictsAuthor.MatchString(*c.Author) {
			return nil, fmt.Errorf("spec.conflicts.author %s is not a GitHub login or app/<slug>", jsonish(c.Author))
		}
		interval := float64(DefaultConflictsIntervalSeconds)
		if c.IntervalSeconds != nil {
			interval = *c.IntervalSeconds
		}
		if interval != math.Trunc(interval) || interval > 1<<53-1 || interval < minConflictsIntervalSeconds {
			return nil, fmt.Errorf("spec.conflicts.intervalSeconds must be an integer >= %d", minConflictsIntervalSeconds)
		}
		for _, l := range c.SkipLabels {
			if l == "" {
				return nil, errors.New("spec.conflicts.skipLabels must be non-empty strings")
			}
		}
		skip := append([]string{}, c.SkipLabels...)
		return &Source{Name: name, Kind: KindConflicts, Conflicts: &CompiledConflicts{
			Author:     *c.Author,
			Interval:   time.Duration(interval) * time.Second,
			SkipLabels: skip,
		}}, nil

	case spec.Run != nil:
		// A run event's sender is the chain's origin, re-verified by the
		// gateway on every hop, never something evaluated out of a body -- a
		// sender block here could only be misread as a second gate.
		if spec.Sender != nil {
			return nil, errSenderNotWebhook
		}
		return &Source{Name: name, Kind: KindRun}, nil

	case spec.Cron != nil:
		if spec.Sender != nil {
			return nil, errSenderNotWebhook
		}
		cron := *spec.Cron
		return &Source{Name: name, Kind: KindCron, Cron: &cron}, nil
	}

	webhook := *spec.Webhook
	verify := webhook.Verify
	known := false
	names := make([]string, len(verifySchemes))
	for i, s := range verifySchemes {
		names[i] = string(s)
		known = known || verify.Scheme == s
	}
	if !known {
		return nil, fmt.Errorf("spec.webhook.verify.scheme must be one of %s", strings.Join(names, ", "))
	}
	if verify.SecretRef.Name == "" || verify.SecretRef.Key == "" {
		return nil, errors.New("spec.webhook.verify.secretRef.name and .key are required")
	}
	if verify.Scheme == VerifyHMACSHA256 && verify.Header == "" {
		return nil, errors.New("spec.webhook.verify.header is required for hmacSha256")
	}

	src := &Source{Name: name, Kind: KindWebhook, Webhook: &webhook}
	if s := spec.Sender; s != nil {
		if s.Provider == nil || *s.Provider != "github" {
			return nil, fmt.Errorf(`spec.sender.provider %s is not supported (only "github")`, jsonish(s.Provider))
		}
		login, err := checkField("spec.sender.loginFrom", s.LoginFrom)
		if err != nil {
			return nil, err
		}
		exprs := orchestrator.SenderExpressions{LoginFrom: login}
		optional := []struct {
			field string
			value *string
			dst   *string
		}{
			{"isBotFrom", s.IsBotFrom, &exprs.IsBotFrom},
			{"repositoryFrom", s.RepositoryFrom, &exprs.RepositoryFrom},
			{"accountIdFrom", s.AccountIDFrom, &exprs.AccountIDFrom},
		}
		for _, o := range optional {
			if o.value == nil {
				continue
			}
			v, err := checkField("spec.sender."+o.field, o.value)
			if err != nil {
				return nil, err
			}
			*o.dst = v
		}
		dropBots := true
		if s.DropBots != nil {
			dropBots = *s.DropBots
		}
		src.Sender = &CompiledSender{Provider: "github", Expressions: exprs, DropBots: dropBots}
	}
	return src, nil
}
