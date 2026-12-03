package slack_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/slack"
)

// The fake Slack (e2e/manifests/fake-slack.yaml), driven by the REAL Slack
// driver. e2e/specs/fake-slack-fidelity.e2e.ts starts the fake out of the
// manifest the cluster deploys and runs these with FAKE_SLACK_ORIGIN set,
// requiring each to PASS; everywhere else they skip.
//
// The cluster specs rest on this fake answering what the driver asks, and a
// fake that has drifted makes them pass against a fiction. These also cover
// auto-join (the one WRITE any driver performs), a SECOND identity (so
// "withheld from this caller" is distinguishable from "broken for
// everyone"), and Slack's refusal of a bot token for search.

const (
	fakeBot         = "e2e-slack-bot"
	fakeUserFull    = "e2e-slack-user-full"
	fakeUserLimited = "e2e-slack-user-limited"
)

var (
	eng   = driver.Scope{Channel: "CENG"}
	leads = driver.Scope{Channel: "CLEADS"}
)

// fakeSlack is the running fake's origin, or a skip.
func fakeSlack(t *testing.T) string {
	t.Helper()
	origin := os.Getenv("FAKE_SLACK_ORIGIN")
	if origin == "" {
		t.Skip("run by e2e/specs/fake-slack-fidelity.e2e.ts (FAKE_SLACK_ORIGIN)")
	}
	return strings.TrimRight(origin, "/")
}

// fakeDriver builds the driver the way a Connection would; autoJoin is off
// unless a test is about it — it is opt-in per Connection.
func fakeDriver(origin string, autoJoin bool) *slack.Driver {
	return slack.New(slack.Options{APIOrigin: origin + "/api", WorkspaceURL: "https://fake.slack.com", AutoJoin: autoJoin})
}

// introspect GETs one of the fake's /_e2e/ endpoints into out (nil to discard).
func introspect(t *testing.T, origin, path string, out any) {
	t.Helper()
	client := &http.Client{Timeout: 10 * time.Second}
	res, err := client.Get(origin + path)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode, path)
	if out != nil {
		require.NoError(t, json.NewDecoder(res.Body).Decode(out))
	}
}

func joinedChannels(t *testing.T, origin string) []string {
	var joined []string
	introspect(t, origin, "/_e2e/joined", &joined)
	return joined
}

func TestE2EFakeSlackIngestion(t *testing.T) {
	origin := fakeSlack(t)
	introspect(t, origin, "/_e2e/reset", nil)
	ctx := context.Background()
	bot := driver.Credentials{Service: fakeBot}

	t.Run("lists thread PARENTS, not every message", func(t *testing.T) {
		page, err := fakeDriver(origin, true).List(ctx, eng, bot, "")
		require.NoError(t, err)
		var got []string
		for _, r := range page.Resources {
			got = append(got, r.ID)
		}
		assert.Equal(t, []string{"1700000001.000100", "1700000002.000200"}, got)
	})

	t.Run("assembles a thread into one document", func(t *testing.T) {
		doc, err := fakeDriver(origin, true).Fetch(ctx, eng, bot, "1700000001.000100")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "Roll back with the previous image tag")
		assert.Contains(t, doc.Markdown, "Do we need a change ticket first?")
		assert.Contains(t, doc.Markdown, "Only for a schema migration")
	})

	t.Run("keeps a join event out of the indexed text", func(t *testing.T) {
		doc, err := fakeDriver(origin, true).Fetch(ctx, eng, bot, "1700000001.000100")
		require.NoError(t, err)
		assert.NotContains(t, doc.Markdown, "has joined the channel")
	})

	t.Run("resolves author ids to names", func(t *testing.T) {
		doc, err := fakeDriver(origin, true).Fetch(ctx, eng, bot, "1700000001.000100")
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "**@ada**")
		assert.NotContains(t, doc.Markdown, "UADA")
	})

	t.Run("refuses a thread outside the corpus's channel", func(t *testing.T) {
		_, err := fakeDriver(origin, true).Fetch(ctx, eng, bot, "1700000003.000300")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})
}

func TestE2EFakeSlackAutoJoin(t *testing.T) {
	origin := fakeSlack(t)
	ctx := context.Background()
	bot := driver.Credentials{Service: fakeBot}

	t.Run("joins a channel it was refused, then succeeds", func(t *testing.T) {
		introspect(t, origin, "/_e2e/reset", nil)
		page, err := fakeDriver(origin, true).List(ctx, eng, bot, "")
		require.NoError(t, err)
		assert.NotEmpty(t, page.Resources)
		assert.Contains(t, joinedChannels(t, origin), "CENG", "the driver never joined #eng")
	})

	t.Run("does not join when the Connection did not ask for it", func(t *testing.T) {
		// The one write any driver performs: an operator's decision.
		introspect(t, origin, "/_e2e/reset", nil)
		_, err := fakeDriver(origin, false).List(ctx, eng, bot, "")
		assert.True(t, driver.IsDenied(err), "%v", err)
		assert.NotContains(t, joinedChannels(t, origin), "CENG")
	})

	t.Run("never joins on a caller's PROBE", func(t *testing.T) {
		// Joining on a retrieval probe would change the answer rather than
		// report it — the caller would gain access by asking whether they had it.
		introspect(t, origin, "/_e2e/reset", nil)
		_, err := fakeDriver(origin, true).Probe(ctx, eng, driver.Credentials{Delegated: fakeUserLimited}, "1700000001.000100")
		require.NoError(t, err)
		assert.NotContains(t, joinedChannels(t, origin), "CENG")
	})
}

func TestE2EFakeSlackProbe(t *testing.T) {
	origin := fakeSlack(t)
	introspect(t, origin, "/_e2e/reset", nil)
	ctx := context.Background()

	t.Run("allows a caller who is in the channel", func(t *testing.T) {
		result, err := fakeDriver(origin, false).Probe(ctx, eng, driver.Credentials{Delegated: fakeUserLimited}, "1700000001.000100")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
		assert.Equal(t, "#eng", result.Title)
	})

	t.Run("refuses a caller who is not, though the corpus indexed it", func(t *testing.T) {
		// Without the second identity, a refusal is indistinguishable from the
		// channel being broken for everyone.
		_, err := fakeDriver(origin, false).Probe(ctx, leads, driver.Credentials{Delegated: fakeUserLimited}, "1700000003.000300")
		assert.True(t, driver.IsDenied(err), "%v", err)
	})

	t.Run("allows that same channel for a caller who can see it", func(t *testing.T) {
		result, err := fakeDriver(origin, false).Probe(ctx, leads, driver.Credentials{Delegated: fakeUserFull}, "1700000003.000300")
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("refuses the service credential outright", func(t *testing.T) {
		_, err := fakeDriver(origin, false).Probe(ctx, eng, driver.Credentials{Service: fakeBot}, "1")
		assert.ErrorContains(t, err, "delegated token")
	})
}

func TestE2EFakeSlackLiveLookup(t *testing.T) {
	origin := fakeSlack(t)
	introspect(t, origin, "/_e2e/reset", nil)
	ctx := context.Background()
	full := driver.Credentials{Delegated: fakeUserFull}

	t.Run("cannot run on a bot token, whatever scopes it holds", func(t *testing.T) {
		_, err := fakeDriver(origin, false).SearchAsUser(ctx, driver.Credentials{Service: fakeBot}, eng, "deploys", 10)
		assert.ErrorContains(t, err, "delegated token")
	})

	t.Run("is bounded to the corpus's channel", func(t *testing.T) {
		// "deploys" appears in BOTH channels, so a bound that does nothing
		// would return the #leads message too.
		hits, err := fakeDriver(origin, false).SearchAsUser(ctx, full, eng, "deploys", 10)
		require.NoError(t, err)
		require.NotEmpty(t, hits)
		// Asserted on the PERMALINK, not the id: the driver builds the id from
		// the scope's channel, so an id assertion could not fail however
		// broken the bound was.
		for _, hit := range hits {
			assert.Contains(t, hit.URL, "/archives/CENG/")
		}
	})

	t.Run("is bounded even for a caller who CAN see the other channel", func(t *testing.T) {
		// Anything excluded here was excluded by the corpus's scope rather than
		// by the caller's own access.
		hits, err := fakeDriver(origin, false).SearchAsUser(ctx, full, eng, "deploys", 10)
		require.NoError(t, err)
		var excerpts []string
		for _, hit := range hits {
			assert.NotContains(t, hit.URL, "/archives/CLEADS/")
			excerpts = append(excerpts, hit.Excerpt)
		}
		// And the text itself, which nothing in the driver can relabel.
		assert.NotContains(t, strings.Join(excerpts, " "), "frozen")
	})

	t.Run("cites `<channel>/<ts>`, which the read face takes", func(t *testing.T) {
		d := fakeDriver(origin, false)
		hits, err := d.SearchAsUser(ctx, full, eng, "deploys", 10)
		require.NoError(t, err)
		require.NotEmpty(t, hits)
		assert.Regexp(t, `^CENG/\d+\.\d+$`, hits[0].ID)
		doc, err := d.ReadAsUser(ctx, full, hits[0].ID)
		require.NoError(t, err)
		assert.Contains(t, doc.Markdown, "release branch")
	})
}
