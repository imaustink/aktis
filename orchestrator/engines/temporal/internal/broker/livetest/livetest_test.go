package livetest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/gdrive"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/drivers/slack"
)

// These run in every `go test` and touch no network: they pin the plumbing
// the live tests stand on, which otherwise only runs with real credentials.

func TestParseEnvFileMatchesTheHarnesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	require.NoError(t, os.WriteFile(path, []byte(
		"# comment\n"+
			"SLACK_BOT_TOKEN=xoxb-1\n"+
			"  SLACK_CHANNEL_ID = C123  \n"+
			`QUOTED="a value"`+"\n"+
			`SINGLE='x'`+"\n"+
			"EMPTY=\n"+
			"lower=ignored\n"), 0o600))
	got, err := parseEnvFile(path)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"SLACK_BOT_TOKEN":  "xoxb-1",
		"SLACK_CHANNEL_ID": "C123",
		"QUOTED":           "a value",
		"SINGLE":           "x",
		"EMPTY":            "",
	}, got)
}

func TestProcessEnvironmentWinsOverTheFile(t *testing.T) {
	e := &Env{values: map[string]string{"LIVETEST_PROBE_KEY": "file"}}
	assert.Equal(t, "file", e.Get("LIVETEST_PROBE_KEY"))
	t.Setenv("LIVETEST_PROBE_KEY", "process")
	assert.Equal(t, "process", e.Get("LIVETEST_PROBE_KEY"))
	assert.Equal(t, "fallback", e.GetDefault("LIVETEST_ABSENT_KEY", "fallback"))
}

func TestLoadSkipsWithoutTheGate(t *testing.T) {
	t.Setenv(GateEnv, "")
	ran := false
	t.Run("gated", func(t *testing.T) {
		Load(t)
		ran = true
	})
	assert.False(t, ran, "Load must skip before returning when BROKER_LIVE is unset")
}

func TestTokenCacheReadsTheHarnessCacheAndWritesBesideTheEnv(t *testing.T) {
	root := t.TempDir()
	envDir := filepath.Join(root, "orchestrator/engines/temporal/internal/broker/livetest")
	require.NoError(t, os.MkdirAll(envDir, 0o755))
	envPath := filepath.Join(envDir, ".env")
	require.NoError(t, os.WriteFile(envPath, nil, 0o600))

	// Exactly what scripts/lib/token-cache.mjs wrote, at the path it really
	// resolved to (orchestrator/apps/.oauth-cache.json).
	legacy := filepath.Join(root, "orchestrator/apps/.oauth-cache.json")
	require.NoError(t, os.MkdirAll(filepath.Dir(legacy), 0o755))
	require.NoError(t, os.WriteFile(legacy, []byte(`{
  "atlassian": {"refreshToken": "old-atl", "savedAt": "2026-01-01T00:00:00.000Z"},
  "google": {"refreshToken": "old-goog", "savedAt": "2026-01-01T00:00:00.000Z"}
}
`), 0o600))

	e := &Env{path: envPath, values: map[string]string{}, roots: []string{root}}
	assert.Equal(t, "old-atl", e.cachedRefreshToken("atlassian"))
	assert.Equal(t, "old-goog", e.cachedRefreshToken("google"))
	assert.Equal(t, "", e.cachedRefreshToken("slack"))

	// A rotated token lands beside the env file and wins from then on.
	e.cacheRefreshToken(t, "atlassian", "new-atl")
	assert.Equal(t, "new-atl", e.cachedRefreshToken("atlassian"))
	assert.Equal(t, "old-goog", e.cachedRefreshToken("google"), "other providers still fall back")

	written := filepath.Join(envDir, cacheFile)
	info, err := os.Stat(written)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	var onDisk map[string]cacheEntry
	raw, err := os.ReadFile(written)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &onDisk))
	assert.Equal(t, "new-atl", onDisk["atlassian"].RefreshToken)
	assert.NotEmpty(t, onDisk["atlassian"].SavedAt)

	// An empty refresh token (a refresh that did not rotate) writes nothing.
	e.cacheRefreshToken(t, "google", "")
	assert.Equal(t, "old-goog", e.cachedRefreshToken("google"))
}

func TestMissingScopes(t *testing.T) {
	assert.Nil(t, missingScopes("", AtlassianSearchScopes), "an unreported scope cannot be judged")
	assert.Equal(t, []string{"search:confluence"},
		missingScopes("read:page:confluence read:space:confluence read:content-details:confluence", AtlassianSearchScopes))
	assert.Empty(t, missingScopes("read:page:confluence read:space:confluence read:content-details:confluence search:confluence", AtlassianSearchScopes),
		"offline_access is not judged")
}

// The committed samples, overridden the way the live tests do, bind through
// the production Binder.
func TestSamplesBindWithOverrides(t *testing.T) {
	e := &Env{values: map[string]string{}, roots: checkoutRoots()}
	require.NotEmpty(t, e.roots, "the test runs inside a checkout")

	b := Bind(t, "slack", slack.Factory,
		e.Sample(t, "core_v1alpha2_corpus_slack.yaml", map[string]any{"spec.scope.channel": "CTEST123"}),
		e.Sample(t, "core_v1alpha2_connection_slack.yaml", map[string]any{"spec.site.baseURL": "https://acme.slack.com"}),
		"xoxb-test")
	assert.Equal(t, driver.Scope{Channel: "CTEST123"}, b.Scope)
	assert.Equal(t, "xoxb-test", b.ServiceToken)
	assert.Equal(t, "slack", b.Driver.Provider())

	g := Bind(t, "gdrive", gdrive.Factory,
		e.Sample(t, "core_v1alpha2_corpus_gdrive.yaml", map[string]any{"spec.scope.folderID": "folder_123"}),
		e.Sample(t, "core_v1alpha2_connection_gdrive.yaml", nil),
		"ya29.token")
	assert.Equal(t, driver.Scope{FolderID: "folder_123"}, g.Scope)

	// Overrides merge: the sample's other site fields survive.
	conn := e.Sample(t, "core_v1alpha2_connection_slack.yaml", map[string]any{"spec.site.cloudId": "x"})
	site := conn.Object["spec"].(map[string]any)["site"].(map[string]any)
	assert.Equal(t, "https://bitovi.slack.com", site["baseURL"])
	assert.Equal(t, "x", site["cloudId"])
}
