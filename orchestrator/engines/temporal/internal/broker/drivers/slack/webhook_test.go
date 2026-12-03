package slack

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

const signingSecret = "shared-signing-secret"

// signed is a delivery signed exactly as Slack signs it, at the given time.
func signed(body string, at time.Time) driver.WebhookRequest {
	timestamp := strconv.FormatInt(at.Unix(), 10)
	headers := http.Header{}
	headers.Set("X-Slack-Request-Timestamp", timestamp)
	headers.Set("X-Slack-Signature", "v0="+driver.HMACHex(signingSecret, "v0:"+timestamp+":"+body))
	return driver.WebhookRequest{Headers: headers, RawBody: []byte(body)}
}

func jsonBody(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return string(raw)
}

func TestParseWebhook(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	d := New(Options{Now: func() time.Time { return now }})

	t.Run("names the thread a new message belongs to, and which channel", func(t *testing.T) {
		// The thread is the indexed unit, so a reply names its parent.
		body := jsonBody(t, obj{"event": obj{"channel": "C123ABC", "ts": "2.2", "thread_ts": "1.1"}})
		event, err := d.ParseWebhook(signed(body, now), signingSecret)
		require.NoError(t, err)
		assert.Equal(t, &driver.WebhookEvent{ScopeKey: "C123ABC", SourceIDs: []string{"1.1"}, WildcardSourceIDs: []string{"C123ABC/1.1"}}, event)
	})

	t.Run("uses the message ts when it starts a thread", func(t *testing.T) {
		body := jsonBody(t, obj{"event": obj{"channel": "C123ABC", "ts": "1.1"}})
		event, err := d.ParseWebhook(signed(body, now), signingSecret)
		require.NoError(t, err)
		assert.Equal(t, &driver.WebhookEvent{ScopeKey: "C123ABC", SourceIDs: []string{"1.1"}, WildcardSourceIDs: []string{"C123ABC/1.1"}}, event)
	})

	t.Run("reports an event with no ts as an empty list, not as nothing", func(t *testing.T) {
		// Something changed in the channel; the caller escalates to a full pass.
		body := jsonBody(t, obj{"event": obj{"channel": "C123ABC"}})
		event, err := d.ParseWebhook(signed(body, now), signingSecret)
		require.NoError(t, err)
		assert.Equal(t, &driver.WebhookEvent{ScopeKey: "C123ABC", SourceIDs: []string{}, WildcardSourceIDs: []string{}}, event)
	})

	t.Run("REPORTS another channel rather than filtering it out", func(t *testing.T) {
		// One Slack app is one Connection serving many Corpora; deciding nothing
		// covers this channel is the broker's job (ADR 0043 §4).
		body := jsonBody(t, obj{"event": obj{"channel": "COTHER", "ts": "1.1"}})
		event, err := d.ParseWebhook(signed(body, now), signingSecret)
		require.NoError(t, err)
		assert.Equal(t, "COTHER", event.ScopeKey)
	})

	t.Run("ignores an event with no channel, which is not routable", func(t *testing.T) {
		for _, body := range []string{
			jsonBody(t, obj{"event": obj{"ts": "1.1"}}),
			jsonBody(t, obj{"event": obj{"channel": 42, "ts": "1.1"}}),
			jsonBody(t, obj{"type": "event_callback"}),
			`[1,2]`,
			`null`,
		} {
			event, err := d.ParseWebhook(signed(body, now), signingSecret)
			require.NoError(t, err, body)
			assert.Nil(t, event, body)
		}
	})

	t.Run("ignores the url_verification handshake", func(t *testing.T) {
		body := jsonBody(t, obj{"type": "url_verification", "challenge": "abc"})
		event, err := d.ParseWebhook(signed(body, now), signingSecret)
		require.NoError(t, err)
		assert.Nil(t, event)
	})

	t.Run("refuses a forged signature", func(t *testing.T) {
		// This endpoint takes no bearer token, so the signature is the whole
		// boundary between a stranger and spending a client's credential.
		req := signed(jsonBody(t, obj{"event": obj{"channel": "C123ABC", "ts": "1.1"}}), now)
		req.Headers.Set("X-Slack-Signature", "v0=deadbeef")
		_, err := d.ParseWebhook(req, signingSecret)
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("refuses a delivery signed with another secret", func(t *testing.T) {
		req := signed(jsonBody(t, obj{"event": obj{"channel": "C123ABC", "ts": "1.1"}}), now)
		_, err := d.ParseWebhook(req, "not-the-secret")
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("refuses a body altered after signing", func(t *testing.T) {
		req := signed(jsonBody(t, obj{"event": obj{"channel": "C123ABC", "ts": "1.1"}}), now)
		req.RawBody = []byte(jsonBody(t, obj{"event": obj{"channel": "C123ABC", "ts": "9.9"}}))
		_, err := d.ParseWebhook(req, signingSecret)
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("refuses a replayed delivery", func(t *testing.T) {
		// Correctly signed, but from an hour ago. A signature alone does not
		// stop replay.
		body := jsonBody(t, obj{"event": obj{"channel": "C123ABC", "ts": "1.1"}})
		_, err := d.ParseWebhook(signed(body, now.Add(-time.Hour)), signingSecret)
		assert.True(t, driver.IsDenied(err))
		assert.ErrorContains(t, err, "replay window")
		// From the future, too.
		_, err = d.ParseWebhook(signed(body, now.Add(time.Hour)), signingSecret)
		assert.ErrorContains(t, err, "replay window")
		// Inside the window is fine.
		_, err = d.ParseWebhook(signed(body, now.Add(-4*time.Minute)), signingSecret)
		assert.NoError(t, err)
	})

	t.Run("refuses an unsigned request", func(t *testing.T) {
		_, err := d.ParseWebhook(driver.WebhookRequest{Headers: http.Header{}, RawBody: []byte("{}")}, signingSecret)
		assert.True(t, driver.IsDenied(err))
	})

	t.Run("refuses a signed body that is not JSON", func(t *testing.T) {
		_, err := d.ParseWebhook(signed("not json", now), signingSecret)
		assert.True(t, driver.IsDenied(err))
		assert.ErrorContains(t, err, "not JSON")
	})

	t.Run("checks against the real clock by default", func(t *testing.T) {
		body := jsonBody(t, obj{"event": obj{"channel": "C1", "ts": "1.1"}})
		_, err := New(Options{}).ParseWebhook(signed(body, time.Now()), signingSecret)
		assert.NoError(t, err)
	})
}
