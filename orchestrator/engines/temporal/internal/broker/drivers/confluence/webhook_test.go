package confluence

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

// PARITY: the "confluence webhooks" block of
// orchestrator/apps/connection-broker/src/drivers/webhook.test.ts.

const secret = "shared-signing-secret"

func signed(body string) driver.WebhookRequest {
	h := http.Header{}
	h.Set("X-Hub-Signature", "sha256="+driver.HMACHex(secret, body))
	return driver.WebhookRequest{Headers: h, RawBody: []byte(body)}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func TestParseWebhook(t *testing.T) {
	d, err := New(Options{SiteBaseURL: "https://x.atlassian.net/wiki", CloudID: "c"})
	require.NoError(t, err)

	t.Run("names the changed page, and which space", func(t *testing.T) {
		body := mustJSON(t, map[string]any{"page": map[string]any{"id": 12345, "spaceKey": "GLOBEX"}})
		event, err := d.ParseWebhook(signed(body), secret)
		require.NoError(t, err)
		assert.Equal(t, &driver.WebhookEvent{ScopeKey: "GLOBEX", SourceIDs: []string{"12345"}}, event)
	})

	t.Run("accepts a page id sent as a string", func(t *testing.T) {
		body := mustJSON(t, map[string]any{"page": map[string]any{"id": "12345", "spaceKey": "GLOBEX"}})
		event, err := d.ParseWebhook(signed(body), secret)
		require.NoError(t, err)
		assert.Equal(t, []string{"12345"}, event.SourceIDs)
	})

	t.Run("REPORTS another space rather than filtering it out", func(t *testing.T) {
		// Which spaces are indexed is the broker's to know (ADR 0043 §4).
		body := mustJSON(t, map[string]any{"page": map[string]any{"id": 1, "spaceKey": "OTHER"}})
		event, err := d.ParseWebhook(signed(body), secret)
		require.NoError(t, err)
		assert.Equal(t, "OTHER", event.ScopeKey)
	})

	t.Run("reports an unknown change as an empty list, not as nothing", func(t *testing.T) {
		// Which the caller escalates to a full pass.
		body := mustJSON(t, map[string]any{"space": map[string]any{"spaceKey": "GLOBEX"}})
		event, err := d.ParseWebhook(signed(body), secret)
		require.NoError(t, err)
		assert.Equal(t, &driver.WebhookEvent{ScopeKey: "GLOBEX", SourceIDs: []string{}}, event)
	})

	t.Run("refuses a forged signature", func(t *testing.T) {
		req := signed(mustJSON(t, map[string]any{"page": map[string]any{"id": 1, "spaceKey": "GLOBEX"}}))
		req.Headers.Set("X-Hub-Signature", "sha256=0000")
		_, err := d.ParseWebhook(req, secret)
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("refuses a body altered after signing", func(t *testing.T) {
		req := signed(mustJSON(t, map[string]any{"page": map[string]any{"id": 1, "spaceKey": "GLOBEX"}}))
		req.RawBody = []byte(mustJSON(t, map[string]any{"page": map[string]any{"id": 2, "spaceKey": "GLOBEX"}}))
		_, err := d.ParseWebhook(req, secret)
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("refuses an unsigned request", func(t *testing.T) {
		_, err := d.ParseWebhook(driver.WebhookRequest{Headers: http.Header{}, RawBody: []byte("{}")}, secret)
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("refuses a correctly signed body that is not JSON", func(t *testing.T) {
		_, err := d.ParseWebhook(signed("not json"), secret)
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}
