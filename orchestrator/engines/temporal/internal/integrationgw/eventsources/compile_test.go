package eventsources

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/orchestrator"
)

// obj builds an unstructured EventSource, the shape the informer hands over.
func obj(name string, spec map[string]any) *unstructured.Unstructured {
	meta := map[string]any{}
	if name != "" {
		meta["name"] = name
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha1",
		"kind":       "EventSource",
		"metadata":   meta,
		"spec":       spec,
	}}
}

func webhookSpec(extra map[string]any) map[string]any {
	spec := map[string]any{
		"webhook": map[string]any{"verify": map[string]any{
			"scheme": "hmacSha256", "header": "x-sig", "prefix": "sha256=",
			"secretRef": map[string]any{"name": "s", "key": "k"},
		}},
	}
	for k, v := range extra {
		spec[k] = v
	}
	return spec
}

func webhookObj(name string, extra map[string]any) *unstructured.Unstructured {
	return obj(name, webhookSpec(extra))
}

func sender(fields map[string]any) map[string]any {
	s := map[string]any{"provider": "github"}
	for k, v := range fields {
		s[k] = v
	}
	return s
}

func TestCompileWebhookWithSender(t *testing.T) {
	src, err := CompileUnstructured(webhookObj("github", map[string]any{"sender": sender(map[string]any{"loginFrom": "body.sender.login"})}))
	require.NoError(t, err)
	assert.Equal(t, KindWebhook, src.Kind)
	assert.Equal(t, "github", src.Name)
	require.NotNil(t, src.Sender)
	assert.True(t, src.Sender.DropBots, "dropBots defaults to true")
	assert.Equal(t, "github", src.Sender.Provider)
	assert.Equal(t, WebhookSource{Verify: WebhookVerify{
		Scheme: VerifyHMACSHA256, Header: "x-sig", Prefix: "sha256=", SecretRef: SecretKeySelector{Name: "s", Key: "k"},
	}}, *src.Webhook)

	src, err = CompileUnstructured(webhookObj("g", map[string]any{"sender": sender(map[string]any{"loginFrom": "x", "dropBots": false})}))
	require.NoError(t, err)
	assert.False(t, src.Sender.DropBots)

	src, err = CompileUnstructured(webhookObj("plain", nil))
	require.NoError(t, err)
	assert.Nil(t, src.Sender)
}

func TestCompileRejectsEmptySenderExpressions(t *testing.T) {
	_, err := CompileUnstructured(webhookObj("bad", map[string]any{"sender": sender(map[string]any{"loginFrom": "  "})}))
	assert.EqualError(t, err, "spec.sender.loginFrom is empty")
	_, err = CompileUnstructured(webhookObj("bad", map[string]any{"sender": sender(nil)}))
	assert.EqualError(t, err, "spec.sender.loginFrom is empty")
	_, err = CompileUnstructured(webhookObj("bad2", map[string]any{"sender": sender(map[string]any{"loginFrom": "body.sender.login", "isBotFrom": ""})}))
	assert.EqualError(t, err, "spec.sender.isBotFrom is empty")
	_, err = CompileUnstructured(webhookObj("bad3", map[string]any{"sender": sender(map[string]any{"loginFrom": "x", "accountIdFrom": " "})}))
	assert.EqualError(t, err, "spec.sender.accountIdFrom is empty")
}

func TestCompileRejectsUnsupportedSenderProvider(t *testing.T) {
	_, err := CompileUnstructured(webhookObj("x", map[string]any{"sender": map[string]any{"provider": "gitlab", "loginFrom": "x"}}))
	assert.EqualError(t, err, `spec.sender.provider "gitlab" is not supported (only "github")`)
	_, err = CompileUnstructured(webhookObj("x", map[string]any{"sender": map[string]any{"loginFrom": "x"}}))
	assert.EqualError(t, err, `spec.sender.provider undefined is not supported (only "github")`)
}

// This process has no CEL runtime (docs/event-triggers.md §8). An expression
// that doesn't compile fails its evaluation in the orchestrator, which drops
// the delivery, and core-controller reports it as InvalidCEL.
func TestCompileKeepsSenderCELAsWritten(t *testing.T) {
	src, err := CompileUnstructured(webhookObj("raw", map[string]any{"sender": sender(map[string]any{
		"loginFrom": "body.sender.login +", "accountIdFrom": "body.sender.id",
	})}))
	require.NoError(t, err)
	assert.Equal(t, orchestrator.SenderExpressions{LoginFrom: "body.sender.login +", AccountIDFrom: "body.sender.id"}, src.Sender.Expressions)
}

func TestCompileRejectsMalformedSources(t *testing.T) {
	cases := map[string]*unstructured.Unstructured{
		"no name":   webhookObj("", nil),
		"no kind":   obj("x", map[string]any{}),
		"no spec":   {Object: map[string]any{"metadata": map[string]any{"name": "x"}}},
		"null kind": obj("x", map[string]any{"webhook": nil}),
		"both webhook and cron": obj("x", map[string]any{
			"webhook": webhookSpec(nil)["webhook"], "cron": map[string]any{"schedule": "* * * * *"},
		}),
		"sender on cron": obj("x", map[string]any{
			"cron": map[string]any{"schedule": "* * * * *"}, "sender": sender(map[string]any{"loginFrom": "''"}),
		}),
		"hmacSha256 without a header": obj("x", map[string]any{"webhook": map[string]any{"verify": map[string]any{
			"scheme": "hmacSha256", "secretRef": map[string]any{"name": "s", "key": "k"},
		}}}),
		"unknown scheme": obj("x", map[string]any{"webhook": map[string]any{"verify": map[string]any{
			"scheme": "none", "secretRef": map[string]any{"name": "s", "key": "k"},
		}}}),
		"no verify": obj("x", map[string]any{"webhook": map[string]any{}}),
		"no secret key": obj("x", map[string]any{"webhook": map[string]any{"verify": map[string]any{
			"scheme": "bearer", "secretRef": map[string]any{"name": "s"},
		}}}),
		"no secretRef":      obj("x", map[string]any{"webhook": map[string]any{"verify": map[string]any{"scheme": "bearer"}}}),
		"mistyped scheme":   obj("x", map[string]any{"webhook": map[string]any{"verify": map[string]any{"scheme": 7}}}),
		"mistyped dropBots": webhookObj("x", map[string]any{"sender": sender(map[string]any{"loginFrom": "x", "dropBots": "no"})}),
	}
	for name, o := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := CompileUnstructured(o)
			assert.Error(t, err)
		})
	}

	_, err := CompileUnstructured(obj("x", map[string]any{}))
	assert.EqualError(t, err, "exactly one of spec.webhook / spec.cron / spec.run / spec.conflicts must be set")
	_, err = Compile(nil)
	assert.EqualError(t, err, "missing metadata.name")
}

func TestCompileWebhookSchemes(t *testing.T) {
	for _, scheme := range []string{"slackV0", "bearer"} {
		src, err := CompileUnstructured(obj("x", map[string]any{"webhook": map[string]any{
			"verify":           map[string]any{"scheme": scheme, "secretRef": map[string]any{"name": "s", "key": "k"}},
			"deliveryIdHeader": "x-delivery",
		}}))
		require.NoError(t, err, scheme)
		assert.Equal(t, VerifyScheme(scheme), src.Webhook.Verify.Scheme)
		assert.Equal(t, "x-delivery", src.Webhook.DeliveryIDHeader)
	}
}

func TestCompileCron(t *testing.T) {
	src, err := CompileUnstructured(obj("nightly", map[string]any{"cron": map[string]any{
		"schedule": "0 3 * * *", "timeZone": "UTC", "payload": map[string]any{"a": int64(1)},
	}}))
	require.NoError(t, err)
	assert.Equal(t, KindCron, src.Kind)
	assert.Equal(t, "0 3 * * *", src.Cron.Schedule)
	assert.Equal(t, "UTC", src.Cron.TimeZone)
	assert.Equal(t, map[string]any{"a": float64(1)}, src.Cron.Payload)
}

func TestCompileRunSources(t *testing.T) {
	t.Run("compiles spec.run to a kind-run source with no route config", func(t *testing.T) {
		src, err := CompileUnstructured(obj("runs", map[string]any{"run": map[string]any{}}))
		require.NoError(t, err)
		assert.Equal(t, &Source{Name: "runs", Kind: KindRun}, src)
	})

	t.Run("rejects run combined with webhook or cron, and a sender block on a run source", func(t *testing.T) {
		_, err := CompileUnstructured(webhookObj("x", map[string]any{"run": map[string]any{}}))
		assert.Error(t, err)
		_, err = CompileUnstructured(obj("x", map[string]any{"run": map[string]any{}, "cron": map[string]any{"schedule": "* * * * *"}}))
		assert.Error(t, err)
		_, err = CompileUnstructured(obj("x", map[string]any{"run": map[string]any{}, "sender": sender(map[string]any{"loginFrom": "''"})}))
		assert.EqualError(t, err, "spec.sender is only valid with spec.webhook")
	})
}

func conflicts(c map[string]any, extra map[string]any) (*Source, error) {
	spec := map[string]any{"conflicts": c}
	for k, v := range extra {
		spec[k] = v
	}
	return CompileUnstructured(obj("pr-conflicts", spec))
}

func TestCompileConflictsSources(t *testing.T) {
	t.Run("compiles with defaults", func(t *testing.T) {
		src, err := conflicts(map[string]any{"author": "app/k5s-bot"}, nil)
		require.NoError(t, err)
		assert.Equal(t, &Source{Name: "pr-conflicts", Kind: KindConflicts, Conflicts: &CompiledConflicts{
			Author: "app/k5s-bot", Interval: 300 * time.Second, SkipLabels: []string{},
		}}, src)

		src, err = conflicts(map[string]any{"author": "k5s-bot[bot]", "intervalSeconds": int64(60), "skipLabels": []any{"ai-triage"}}, nil)
		require.NoError(t, err)
		assert.Equal(t, &CompiledConflicts{Author: "k5s-bot[bot]", Interval: time.Minute, SkipLabels: []string{"ai-triage"}}, src.Conflicts)

		src, err = conflicts(map[string]any{"author": "a", "intervalSeconds": 120.0}, nil)
		require.NoError(t, err, "an integral float is an integer")
		assert.Equal(t, 2*time.Minute, src.Conflicts.Interval)
	})

	rejects := map[string]map[string]any{
		"a query-injecting author":   {"author": "x is:closed"},
		"an author with a newline":   {"author": "a\nb"},
		"a leading-dash author":      {"author": "-a"},
		"no author":                  {},
		"a non-string author":        {"author": int64(5)},
		"an interval under 60s":      {"author": "a", "intervalSeconds": int64(10)},
		"a fractional interval":      {"author": "a", "intervalSeconds": 60.5},
		"a negative interval":        {"author": "a", "intervalSeconds": int64(-60)},
		"an empty skip label":        {"author": "a", "skipLabels": []any{""}},
		"a non-string skip label":    {"author": "a", "skipLabels": []any{int64(1)}},
		"a non-array skipLabels":     {"author": "a", "skipLabels": "ai-triage"},
		"a string interval":          {"author": "a", "intervalSeconds": "60"},
		"an unsafe-integer interval": {"author": "a", "intervalSeconds": 1e300},
	}
	for name, c := range rejects {
		t.Run("rejects "+name, func(t *testing.T) {
			_, err := conflicts(c, nil)
			assert.Error(t, err)
		})
	}

	_, err := conflicts(map[string]any{"author": "x is:closed"}, nil)
	assert.EqualError(t, err, `spec.conflicts.author "x is:closed" is not a GitHub login or app/<slug>`)
	_, err = conflicts(map[string]any{}, nil)
	assert.EqualError(t, err, "spec.conflicts.author undefined is not a GitHub login or app/<slug>")

	t.Run("rejects a sender block and a second kind", func(t *testing.T) {
		_, err := conflicts(map[string]any{"author": "a"}, map[string]any{"sender": sender(map[string]any{"loginFrom": "''"})})
		assert.Error(t, err)
		_, err = conflicts(map[string]any{"author": "a"}, map[string]any{"run": map[string]any{}})
		assert.Error(t, err)
	})
}

func TestDecodeRoundTripsJSONFieldNames(t *testing.T) {
	raw := `{"metadata":{"name":"gh"},"spec":{"webhook":{"verify":{"scheme":"bearer","secretRef":{"name":"s","key":"k"}},"deliveryIdHeader":"x-id"},` +
		`"sender":{"provider":"github","loginFrom":"a","isBotFrom":"b","repositoryFrom":"c","accountIdFrom":"d","dropBots":false}}}`
	var es EventSource
	require.NoError(t, json.Unmarshal([]byte(raw), &es))
	src, err := Compile(&es)
	require.NoError(t, err)
	assert.Equal(t, orchestrator.SenderExpressions{LoginFrom: "a", IsBotFrom: "b", RepositoryFrom: "c", AccountIDFrom: "d"}, src.Sender.Expressions)
	assert.False(t, src.Sender.DropBots)
	assert.Equal(t, "x-id", src.Webhook.DeliveryIDHeader)
}

func TestStaticRegistry(t *testing.T) {
	var logs []string
	sources := []EventSource{
		{Metadata: ObjectMeta{Name: "c"}, Spec: Spec{Conflicts: &ConflictsSource{Author: ptr("a")}}},
		{Metadata: ObjectMeta{Name: "r"}, Spec: Spec{Run: &RunSource{}}},
		{Metadata: ObjectMeta{Name: "broken"}, Spec: Spec{}},
		{Spec: Spec{Run: &RunSource{}}},
	}
	reg := NewStaticRegistry(sources, func(m string) { logs = append(logs, m) })

	kinds := []SourceKind{}
	for _, s := range reg.All() {
		kinds = append(kinds, s.Kind)
	}
	assert.Equal(t, []SourceKind{KindConflicts, KindRun}, kinds, "listed by All(), in order")
	_, ok := reg.Get("broken")
	assert.False(t, ok)
	got, ok := reg.Get("r")
	require.True(t, ok)
	assert.Equal(t, KindRun, got.Kind)
	assert.Equal(t, []string{
		"EventSource broken is unusable: exactly one of spec.webhook / spec.cron / spec.run / spec.conflicts must be set",
		"EventSource <unnamed> is unusable: missing metadata.name",
	}, logs)

	empty := NewStaticRegistry(nil, nil)
	assert.Empty(t, empty.All())
}

func ptr[T any](v T) *T { return &v }
