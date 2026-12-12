package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func env(vars map[string]string) (func(string) string, []string) {
	var environ []string
	for k, v := range vars {
		environ = append(environ, k+"="+v)
	}
	return func(k string) string { return vars[k] }, environ
}

func TestConfigFromEnv(t *testing.T) {
	t.Run("applies the TypeScript broker's defaults", func(t *testing.T) {
		getenv, environ := env(map[string]string{"ORCHESTRATOR_TOKEN": "orch"})
		cfg, err := ConfigFromEnv(getenv, environ)
		require.NoError(t, err)
		assert.Equal(t, "default", cfg.Namespace)
		assert.Equal(t, "core.aktis.ai", cfg.CRDGroup)
		assert.Equal(t, "v1alpha2", cfg.CRDVersion)
		assert.Equal(t, 8080, cfg.Port)
		assert.Equal(t, "", cfg.TemporalAddress)
		assert.Equal(t, "default", cfg.TemporalNamespace)
		assert.Equal(t, "corpus-sync", cfg.TemporalTaskQueue)
	})

	t.Run("reads per-corpus sync tokens and per-connection webhook secrets", func(t *testing.T) {
		getenv, environ := env(map[string]string{
			"ORCHESTRATOR_TOKEN":           "orch",
			"SYNC_TOKEN_GLOBEX_CONFLUENCE": "s1",
			"SYNC_TOKEN_EMPTY":             "",
			"SYNC_TOKEN_":                  "nameless",
			"WEBHOOK_SECRET_BITOVI_SLACK":  "w1",
			"NOT_A_SYNC_TOKEN_X":           "no",
			"TEMPORAL_ADDRESS":             "temporal:7233",
			"TEMPORAL_TASK_QUEUE":          "q",
			"PORT":                         "9090",
			"NAMESPACE":                    "clients",
		})
		cfg, err := ConfigFromEnv(getenv, environ)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"globex-confluence": "s1"}, cfg.SyncTokens)
		assert.Equal(t, map[string]string{"bitovi-slack": "w1"}, cfg.WebhookSecrets)
		assert.Equal(t, "temporal:7233", cfg.TemporalAddress)
		assert.Equal(t, "q", cfg.TemporalTaskQueue)
		assert.Equal(t, 9090, cfg.Port)
		assert.Equal(t, "clients", cfg.Namespace)
	})

	t.Run("refuses to start without the orchestrator token", func(t *testing.T) {
		// A broker running without it would accept nothing and look like a
		// networking problem.
		getenv, environ := env(map[string]string{})
		_, err := ConfigFromEnv(getenv, environ)
		assert.ErrorContains(t, err, "ORCHESTRATOR_TOKEN is required")
	})

	t.Run("refuses a nonsense port", func(t *testing.T) {
		getenv, environ := env(map[string]string{"ORCHESTRATOR_TOKEN": "orch", "PORT": "eighty"})
		_, err := ConfigFromEnv(getenv, environ)
		assert.ErrorContains(t, err, "invalid PORT")
	})
}

func TestStartSyncIsOffWithoutTemporal(t *testing.T) {
	h, err := startSync(Config{}, nil)
	require.NoError(t, err)
	assert.Nil(t, h)
}
