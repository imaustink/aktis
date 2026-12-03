package slack_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/corpus"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/slack"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/server"
)

// TestWebhookDeliveryThroughBroker is Slack webhook delivery end to end: the
// REAL Slack driver's signature check behind the REAL broker server.
//
// The broker's own TestWebhookFanOut covers routing with a stand-in parser;
// this is the half it cannot reach. The webhook endpoint is the only entry
// point a STRANGER can reach — authenticated by the provider's signature
// rather than by any token of ours — so the signature is the whole boundary
// between the internet and a broker that spends a client's credential on
// demand. And the fan-out must reach every Corpus covering the channel and
// never one on a different Connection, even when the channel id matches.
//
// e2e/specs/broker-contract.e2e.ts runs this (it needs no cluster).
func TestWebhookDeliveryThroughBroker(t *testing.T) {
	const (
		secret     = "e2e-webhook-secret"
		connection = "bitovi-slack"
	)

	type change struct {
		corpus string
		ids    []string
	}
	start := func(t *testing.T) (string, func() []change) {
		t.Helper()
		d := slack.New(slack.Options{})
		binding := func(name, conn, channel string) *corpus.Binding {
			return &corpus.Binding{Name: name, Connection: conn, Driver: d, Scope: driver.Scope{Channel: channel}, ServiceToken: "bot"}
		}
		reg, err := corpus.NewStatic(
			binding("eng-a", connection, "CENG"),
			binding("eng-b", connection, "CENG"),
			binding("leads", connection, "CLEADS"),
			// Same channel id, DIFFERENT Connection: a delivery signed by one
			// workspace must not reach another's corpus.
			binding("other-workspace", "someone-else-slack", "CENG"),
		)
		require.NoError(t, err)

		var mu sync.Mutex
		var changes []change
		srv := httptest.NewServer(server.New(server.Options{
			Auth:     server.AuthConfig{OrchestratorToken: "orch"},
			Registry: reg,
			Webhooks: &server.Webhooks{
				SecretFor: func(c string) string {
					if c == connection {
						return secret
					}
					return ""
				},
				OnChange: func(corpus string, ids []string) {
					mu.Lock()
					defer mu.Unlock()
					changes = append(changes, change{corpus, ids})
				},
			},
			Logf: t.Logf,
		}))
		t.Cleanup(srv.Close)
		return srv.URL, func() []change {
			mu.Lock()
			defer mu.Unlock()
			return append([]change(nil), changes...)
		}
	}
	corporaOf := func(cs []change) []string {
		out := []string{}
		for _, c := range cs {
			out = append(out, c.corpus)
		}
		sort.Strings(out)
		return out
	}

	// sign signs exactly as Slack signs, over the bytes as sent.
	sign := func(raw string, at time.Time) http.Header {
		ts := strconv.FormatInt(at.Unix(), 10)
		h := http.Header{}
		h.Set("X-Slack-Request-Timestamp", ts)
		h.Set("X-Slack-Signature", "v0="+driver.HMACHex(secret, "v0:"+ts+":"+raw))
		h.Set("Content-Type", "application/json")
		return h
	}
	post := func(t *testing.T, url, raw string, headers http.Header) (int, map[string]any) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(raw))
		require.NoError(t, err)
		req.Header = headers
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		var parsed map[string]any
		_ = json.Unmarshal(body, &parsed)
		return res.StatusCode, parsed
	}
	message := func(channel string) string {
		return fmt.Sprintf(`{"type":"event_callback","event":{"type":"message","channel":%q,"ts":"1700000001.000100"}}`, channel)
	}
	hook := func(base, conn string) string { return base + "/connections/" + conn + "/webhook" }

	t.Run("fans one delivery out to every Corpus covering that channel", func(t *testing.T) {
		base, changes := start(t)
		raw := message("CENG")
		status, _ := post(t, hook(base, connection), raw, sign(raw, time.Now()))
		assert.Equal(t, 202, status)
		assert.Equal(t, []string{"eng-a", "eng-b"}, corporaOf(changes()))
		for _, c := range changes() {
			assert.Equal(t, []string{"1700000001.000100"}, c.ids)
		}
	})

	t.Run("never crosses to a Corpus on a different Connection", func(t *testing.T) {
		// `other-workspace` scopes the SAME channel id. Routing by channel
		// alone would deliver another workspace's event into a client's corpus.
		base, changes := start(t)
		raw := message("CENG")
		post(t, hook(base, connection), raw, sign(raw, time.Now()))
		assert.NotContains(t, corporaOf(changes()), "other-workspace")
	})

	t.Run("leaves Corpora covering another channel alone", func(t *testing.T) {
		base, changes := start(t)
		raw := message("CLEADS")
		post(t, hook(base, connection), raw, sign(raw, time.Now()))
		assert.Equal(t, []string{"leads"}, corporaOf(changes()))
	})

	t.Run("refuses a forged signature", func(t *testing.T) {
		base, changes := start(t)
		raw := message("CENG")
		headers := sign(raw, time.Now())
		headers.Set("X-Slack-Signature", "v0="+strings.Repeat("0", 64))
		status, _ := post(t, hook(base, connection), raw, headers)
		assert.Equal(t, 401, status)
		assert.Empty(t, changes())
	})

	t.Run("refuses a replayed delivery, however well signed", func(t *testing.T) {
		// A captured delivery is valid forever without this.
		base, changes := start(t)
		raw := message("CENG")
		status, _ := post(t, hook(base, connection), raw, sign(raw, time.Now().Add(-time.Hour)))
		assert.Equal(t, 401, status)
		assert.Empty(t, changes())
	})

	t.Run("refuses a body that was re-serialised after signing", func(t *testing.T) {
		// The signature covers BYTES. A proxy that reformats JSON breaks it,
		// and so does an attacker editing a captured payload.
		base, changes := start(t)
		raw := message("CENG")
		status, _ := post(t, hook(base, connection), raw+" ", sign(raw, time.Now()))
		assert.Equal(t, 401, status)
		assert.Empty(t, changes())
	})

	t.Run("answers a URL-verification handshake without acting", func(t *testing.T) {
		base, changes := start(t)
		raw := `{"type":"url_verification","challenge":"abc"}`
		status, body := post(t, hook(base, connection), raw, sign(raw, time.Now()))
		assert.Equal(t, 200, status)
		assert.Equal(t, false, body["acted"])
		assert.Empty(t, changes())
	})

	t.Run("accepts an event about a channel nobody indexes", func(t *testing.T) {
		// The ORDINARY case. Erroring would make the provider disable the
		// endpoint.
		base, changes := start(t)
		raw := message("CNOBODY")
		status, body := post(t, hook(base, connection), raw, sign(raw, time.Now()))
		assert.Equal(t, 200, status)
		assert.Equal(t, false, body["acted"])
		assert.Empty(t, changes())
	})

	t.Run("is refused for a Connection with no signing secret", func(t *testing.T) {
		base, changes := start(t)
		raw := message("CENG")
		status, _ := post(t, hook(base, "someone-else-slack"), raw, sign(raw, time.Now()))
		assert.GreaterOrEqual(t, status, 400)
		assert.Empty(t, changes())
	})
}
