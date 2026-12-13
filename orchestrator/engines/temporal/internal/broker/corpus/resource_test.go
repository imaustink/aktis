package corpus

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

// stubDriver is a driver that only knows its provider and the config it was
// built from.
type stubDriver struct {
	provider string
	cfg      driver.ConnectionConfig
	badScope error
}

func (d *stubDriver) Provider() string                          { return d.provider }
func (d *stubDriver) ValidateScope(driver.Scope) error          { return d.badScope }
func (d *stubDriver) ProbeGranularity() driver.ProbeGranularity { return driver.GranularityResource }
func (d *stubDriver) List(context.Context, driver.Scope, driver.Credentials, string) (driver.ListPage, error) {
	return driver.ListPage{}, nil
}
func (d *stubDriver) Fetch(context.Context, driver.Scope, driver.Credentials, string) (driver.Document, error) {
	return driver.Document{}, nil
}
func (d *stubDriver) Probe(context.Context, driver.Scope, driver.Credentials, string) (driver.ProbeResult, error) {
	return driver.ProbeResult{}, nil
}

func stubFactory(provider string) driver.Factory {
	return func(cfg driver.ConnectionConfig) (driver.Driver, error) {
		return &stubDriver{provider: provider, cfg: cfg}, nil
	}
}

func testBinder() Binder {
	return Binder{
		Factories: map[string]driver.Factory{
			"confluence": stubFactory("confluence"),
			"slack":      stubFactory("slack"),
			"gdrive":     stubFactory("gdrive"),
			"jazzhr":     stubFactory("jazzhr"),
		},
		Getenv: func(key string) string {
			if key == "ATLASSIAN_API_ORIGIN" {
				return "http://fake-atlassian"
			}
			return ""
		},
	}
}

func object(t *testing.T, obj map[string]any) *unstructured.Unstructured {
	t.Helper()
	return &unstructured.Unstructured{Object: obj}
}

func connectionObj(name string, spec map[string]any) map[string]any {
	base := map[string]any{
		"provider":    "confluence",
		"displayName": "Bitovi Confluence",
		"site":        map[string]any{"baseURL": "https://wiki.at.bitovi.com/wiki", "cloudId": "cloud-1"},
		"secretEnv": []any{
			map[string]any{"name": ServiceTokenEnv, "secretRef": map[string]any{"name": "atlassian", "key": "token"}},
		},
	}
	for k, v := range spec {
		if v == nil {
			delete(base, k)
		} else {
			base[k] = v
		}
	}
	return map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "Connection",
		"metadata": map[string]any{"name": name, "namespace": "clients"},
		"spec":     base,
	}
}

func corpusObj(name string, spec map[string]any) map[string]any {
	base := map[string]any{
		"connectionRef": "bitovi-confluence",
		"displayName":   "GLOBEX Confluence",
		"allowedRoles":  []any{"reader"},
		"scope":         map[string]any{"space": "GLOBEX"},
	}
	for k, v := range spec {
		base[k] = v
	}
	return map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "Corpus",
		"metadata": map[string]any{"name": name, "namespace": "clients"},
		"spec":     base,
		"status":   map[string]any{"collection": "corpus_clients_" + name},
	}
}

func decodeBoth(t *testing.T, corpus, conn map[string]any) (*Resource, *Connection) {
	t.Helper()
	c, err := DecodeCorpus(object(t, corpus))
	require.NoError(t, err)
	k, err := DecodeConnection(object(t, conn))
	require.NoError(t, err)
	return c, k
}

// secrets answers a fixed value; secretsAbsent answers "".
type secretCall struct{ name, key string }

func secrets(value string, calls *[]secretCall) SecretReader {
	return func(_ context.Context, name, key string) (string, error) {
		if calls != nil {
			*calls = append(*calls, secretCall{name, key})
		}
		return value, nil
	}
}

func bind(t *testing.T, corpus, conn map[string]any, read SecretReader) (*Binding, error) {
	t.Helper()
	c, k := decodeBoth(t, corpus, conn)
	return testBinder().Bind(context.Background(), c, k, read)
}

func TestBind(t *testing.T) {
	t.Run("builds a binding from a Corpus and the Connection it draws from", func(t *testing.T) {
		var calls []secretCall
		b, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", nil), secrets("svc-token", &calls))
		require.NoError(t, err)
		assert.Equal(t, "globex-confluence", b.Name)
		// Carried so a webhook delivery, which arrives per Connection, can be
		// routed to every Corpus over it.
		assert.Equal(t, "bitovi-confluence", b.Connection)
		assert.Equal(t, "confluence", b.Driver.Provider())
		assert.Equal(t, driver.Scope{Space: "GLOBEX"}, b.Scope)
		assert.Equal(t, []string{"reader"}, b.AllowedRoles)
		assert.Equal(t, "svc-token", b.ServiceToken)
		assert.Equal(t, []secretCall{{"atlassian", "token"}}, calls)

		cfg := b.Driver.(*stubDriver).cfg
		assert.Equal(t, "https://wiki.at.bitovi.com/wiki", cfg.SiteBaseURL)
		assert.Equal(t, "cloud-1", cfg.CloudID)
		assert.Equal(t, "svc-token", cfg.ServiceToken)
		assert.Equal(t, "http://fake-atlassian", cfg.Getenv("ATLASSIAN_API_ORIGIN"))
	})

	t.Run("refuses a Corpus paired with the wrong Connection", func(t *testing.T) {
		// A wiring mistake rather than a user error, and the worst one to
		// serve: a driver addressed at one system with another's scope.
		_, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("someone-else", nil), secrets("svc", nil))
		assert.ErrorContains(t, err, "but was given someone-else")
	})

	t.Run("refuses a confluence connection with no site", func(t *testing.T) {
		// A CEL rule blocks this at admission, but admission does not cover a
		// CR that predates the rule — so the consumer checks too.
		_, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", map[string]any{"site": nil}), secrets("svc", nil))
		var ce *ConfigError
		require.ErrorAs(t, err, &ce)
		assert.Contains(t, ce.Message, "needs spec.site.baseURL")
	})

	t.Run("refuses a provider no driver implements", func(t *testing.T) {
		_, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", map[string]any{"provider": "notion"}), secrets("svc", nil))
		assert.ErrorContains(t, err, `no driver implements provider "notion"`)
	})

	t.Run("refuses a binding whose driver factory fails", func(t *testing.T) {
		binder := testBinder()
		binder.Factories["slack"] = func(driver.ConnectionConfig) (driver.Driver, error) { return nil, errors.New("not yet ported") }
		c, k := decodeBoth(t, corpusObj("eng", map[string]any{"scope": map[string]any{"channel": "C1"}}),
			connectionObj("bitovi-confluence", map[string]any{"provider": "slack", "site": nil}))
		_, err := binder.Bind(context.Background(), c, k, secrets("svc", nil))
		var ce *ConfigError
		require.ErrorAs(t, err, &ce)
		assert.Contains(t, ce.Message, "slack driver: not yet ported")
	})

	t.Run("refuses when the Connection names no service credential", func(t *testing.T) {
		_, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", map[string]any{"secretEnv": []any{}}), secrets("svc", nil))
		assert.ErrorContains(t, err, "no secretEnv entry named SERVICE_TOKEN")
	})

	t.Run("refuses when the named Secret is missing or empty", func(t *testing.T) {
		// An empty token would reach the driver and fail as a 401, which reads
		// as a permissions problem rather than a missing Secret.
		_, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", nil), secrets("", nil))
		assert.ErrorContains(t, err, "missing or empty")
		_, err = bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", nil),
			func(context.Context, string, string) (string, error) {
				return "", errors.New("secrets \"atlassian\" not found")
			})
		assert.ErrorContains(t, err, "not found")
	})

	t.Run("picks the service credential BY NAME, not by position", func(t *testing.T) {
		read := func(_ context.Context, name, _ string) (string, error) {
			if name == "right" {
				return "correct-token", nil
			}
			return "wrong-token", nil
		}
		b, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", map[string]any{"secretEnv": []any{
			map[string]any{"name": "WEBHOOK_SECRET", "secretRef": map[string]any{"name": "wrong", "key": "k"}},
			map[string]any{"name": ServiceTokenEnv, "secretRef": map[string]any{"name": "right", "key": "k"}},
		}}), read)
		require.NoError(t, err)
		// A connection may legitimately carry several secrets. Taking the
		// first would authenticate to the source with something that is not
		// the ingestion credential.
		assert.Equal(t, "correct-token", b.ServiceToken)
	})

	t.Run("builds a slack binding, which needs no site coordinates", func(t *testing.T) {
		b, err := bind(t, corpusObj("eng", map[string]any{"scope": map[string]any{"channel": "C123ABC"}}),
			connectionObj("bitovi-confluence", map[string]any{"provider": "slack", "site": nil, "autoJoin": true}), secrets("xoxb", nil))
		require.NoError(t, err)
		assert.Equal(t, "slack", b.Driver.Provider())
		assert.Equal(t, "C123ABC", b.Scope.Channel)
		cfg := b.Driver.(*stubDriver).cfg
		assert.True(t, cfg.AutoJoin)
		assert.Equal(t, "xoxb", cfg.ServiceToken)
	})

	t.Run("builds a gdrive binding", func(t *testing.T) {
		b, err := bind(t, corpusObj("drive", map[string]any{"scope": map[string]any{"folderID": "FOLDER1"}}),
			connectionObj("bitovi-confluence", map[string]any{"provider": "gdrive", "site": nil}), secrets("svc", nil))
		require.NoError(t, err)
		assert.Equal(t, "gdrive", b.Driver.Provider())
	})

	t.Run("defaults allowedRoles to empty, never nil", func(t *testing.T) {
		corpus := corpusObj("globex-confluence", nil)
		delete(corpus["spec"].(map[string]any), "allowedRoles")
		b, err := bind(t, corpus, connectionObj("bitovi-confluence", nil), secrets("svc", nil))
		require.NoError(t, err)
		assert.Equal(t, []string{}, b.AllowedRoles)
	})
}

// The credential holder decides what the credential may pull (ADR 0043 §3).
// The controller checks this too; both exist because they answer at different
// moments, and this is the last one before a credential is actually spent.
func TestConnectionAllowedScopesCap(t *testing.T) {
	capped := func(caps map[string]any) map[string]any {
		return connectionObj("bitovi-confluence", map[string]any{"allowedScopes": caps})
	}

	t.Run("refuses a subset the Connection does not permit", func(t *testing.T) {
		_, err := bind(t, corpusObj("globex-confluence", nil), capped(map[string]any{"spaces": []any{"PERMITTED"}}), secrets("svc", nil))
		assert.ErrorContains(t, err, "does not permit")
	})

	t.Run("permits a subset inside the cap", func(t *testing.T) {
		_, err := bind(t, corpusObj("globex-confluence", nil), capped(map[string]any{"spaces": []any{"GLOBEX"}}), secrets("svc", nil))
		assert.NoError(t, err)
	})

	t.Run("permits anything when the Connection sets no cap", func(t *testing.T) {
		// An absent allowlist means no cap, not an empty one.
		_, err := bind(t, corpusObj("globex-confluence", nil), connectionObj("bitovi-confluence", nil), secrets("svc", nil))
		assert.NoError(t, err)
	})

	t.Run("ignores a cap for a different provider's unit", func(t *testing.T) {
		// Channels listed on a confluence connection say nothing about spaces.
		_, err := bind(t, corpusObj("globex-confluence", nil), capped(map[string]any{"channels": []any{"C123"}}), secrets("svc", nil))
		assert.NoError(t, err)
	})
}

func TestCollectionAndInterval(t *testing.T) {
	decodeCorpus := func(obj map[string]any) *Resource {
		r, err := DecodeCorpus(object(t, obj))
		require.NoError(t, err)
		return r
	}

	t.Run("reads the collection the controller published", func(t *testing.T) {
		assert.Equal(t, "corpus_clients_globex-confluence", CollectionOf(decodeCorpus(corpusObj("globex-confluence", nil))))
	})

	t.Run("has none before the Corpus has been reconciled", func(t *testing.T) {
		obj := corpusObj("globex-confluence", nil)
		delete(obj, "status")
		assert.Equal(t, "", CollectionOf(decodeCorpus(obj)))
	})

	t.Run("parses a Go-style duration", func(t *testing.T) {
		ms, ok := ReconcileIntervalMs(decodeCorpus(corpusObj("c", map[string]any{"sync": map[string]any{"mode": "poll", "reconcileInterval": "6h"}})))
		assert.True(t, ok)
		assert.EqualValues(t, 6*3_600_000, ms)
	})

	t.Run("does not schedule a corpus that indexes nothing", func(t *testing.T) {
		_, ok := ReconcileIntervalMs(decodeCorpus(corpusObj("c", map[string]any{"sync": map[string]any{"mode": "none"}})))
		assert.False(t, ok)
	})

	t.Run("does not default a missing interval", func(t *testing.T) {
		// A CEL rule requires one, so its absence is a CR that should not
		// exist. Defaulting would reconcile on a cadence nobody chose.
		_, ok := ReconcileIntervalMs(decodeCorpus(corpusObj("c", map[string]any{"sync": map[string]any{"mode": "poll"}})))
		assert.False(t, ok)
		_, ok = ReconcileIntervalMs(decodeCorpus(corpusObj("c", nil)))
		assert.False(t, ok)
	})
}

func TestJazzHRProvider(t *testing.T) {
	jazzConn := func(spec map[string]any) map[string]any {
		base := map[string]any{
			"provider": "jazzhr",
			"site":     nil,
			"secretEnv": []any{
				map[string]any{"name": ServiceTokenEnv, "secretRef": map[string]any{"name": "jazz", "key": "apiKey"}},
			},
		}
		for k, v := range spec {
			base[k] = v
		}
		return connectionObj("bitovi-jazz", base)
	}
	jazzCorpus := func(scope map[string]any) map[string]any {
		return corpusObj("senior-eng", map[string]any{"connectionRef": "bitovi-jazz", "allowedRoles": []any{"recruiter"}, "scope": scope})
	}

	t.Run("dispatches to the JazzHR driver for a named job", func(t *testing.T) {
		b, err := bind(t, jazzCorpus(map[string]any{"jobID": "job-1"}), jazzConn(nil), secrets("key", nil))
		require.NoError(t, err)
		assert.Equal(t, "jazzhr", b.Driver.Provider())
		assert.Equal(t, "job-1", b.Scope.JobID)
		assert.False(t, b.Scope.All)
	})

	t.Run("carries the Connection's jobIDs cap into a wildcard scope as AllowedUnits", func(t *testing.T) {
		b, err := bind(t, jazzCorpus(map[string]any{"all": true}), jazzConn(map[string]any{"allowedScopes": map[string]any{"jobIDs": []any{"job-1", "job-2"}}}), secrets("key", nil))
		require.NoError(t, err)
		assert.True(t, b.Scope.All)
		assert.Equal(t, []string{"job-1", "job-2"}, b.Scope.AllowedUnits)
	})

	t.Run("leaves AllowedUnits nil for an uncapped wildcard", func(t *testing.T) {
		b, err := bind(t, jazzCorpus(map[string]any{"all": true}), jazzConn(nil), secrets("key", nil))
		require.NoError(t, err)
		assert.True(t, b.Scope.All)
		assert.Nil(t, b.Scope.AllowedUnits)
	})

	t.Run("keeps a present-but-empty cap as an EMPTY, non-nil AllowedUnits", func(t *testing.T) {
		// Empty means "no units", never "every unit" (driver.ListWildcard).
		b, err := bind(t, jazzCorpus(map[string]any{"all": true}), jazzConn(map[string]any{"allowedScopes": map[string]any{"jobIDs": []any{}}}), secrets("key", nil))
		require.NoError(t, err)
		require.NotNil(t, b.Scope.AllowedUnits)
		assert.Empty(t, b.Scope.AllowedUnits)
	})

	t.Run("permits a wildcard even when the Connection caps scopes", func(t *testing.T) {
		_, err := bind(t, jazzCorpus(map[string]any{"all": true}), jazzConn(map[string]any{"allowedScopes": map[string]any{"jobIDs": []any{"job-1"}}}), secrets("key", nil))
		assert.NoError(t, err)
	})

	t.Run("still enforces the cap for a NAMED job outside it", func(t *testing.T) {
		_, err := bind(t, jazzCorpus(map[string]any{"jobID": "job-9"}), jazzConn(map[string]any{"allowedScopes": map[string]any{"jobIDs": []any{"job-1"}}}), secrets("key", nil))
		var ce *ConfigError
		assert.ErrorAs(t, err, &ce)
	})
}

func TestStatic(t *testing.T) {
	good := &Binding{Name: "b", Driver: &stubDriver{provider: "slack"}}
	other := &Binding{Name: "a", Driver: &stubDriver{provider: "slack"}}
	s, err := NewStatic(good, other)
	require.NoError(t, err)
	assert.Same(t, good, s.Get("b"))
	assert.Nil(t, s.Get("nope"))
	assert.Equal(t, []*Binding{other, good}, s.List())

	// Scope is validated once, at construction.
	_, err = NewStatic(&Binding{Name: "x", Driver: &stubDriver{provider: "slack", badScope: errors.New("bad channel id")}})
	assert.ErrorContains(t, err, "bad channel id")
}
