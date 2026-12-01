package llm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func completeJSONAgainst(t *testing.T, response string) (json.RawMessage, error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(response))
	}))
	defer srv.Close()
	return New(srv.URL, "k", "m").CompleteJSON(context.Background(),
		[]Message{{Role: "user", Content: "plan"}},
		ResponseSchema{Name: "plan_action", Schema: json.RawMessage(`{"type":"object"}`)})
}

// A structured answer that can't be decoded says why, instead of reaching the
// caller's json.Unmarshal as "unexpected end of JSON input".
func TestCompleteJSONReportsWhyAnAnswerIsUnusable(t *testing.T) {
	for _, c := range []struct {
		name     string
		response string
		want     error
		contains string
	}{
		{"cut off at the output limit",
			`{"choices":[{"message":{"role":"assistant","content":"{\"action\":\"respond\",\"response\":\"# Toll House"},"finish_reason":"length"}]}`,
			ErrIncomplete, "characters received"},
		{"refused",
			`{"choices":[{"message":{"role":"assistant","content":null,"refusal":"I can't help with that."},"finish_reason":"stop"}]}`,
			ErrRefused, "I can't help with that."},
		{"filtered",
			`{"choices":[{"message":{"role":"assistant","content":null},"finish_reason":"content_filter"}]}`,
			ErrFiltered, ""},
		{"empty",
			`{"choices":[{"message":{"role":"assistant","content":""},"finish_reason":"stop"}]}`,
			ErrEmpty, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := completeJSONAgainst(t, c.response)
			require.Error(t, err)
			assert.True(t, errors.Is(err, c.want), "got %v", err)
			assert.Contains(t, err.Error(), "plan_action")
			if c.contains != "" {
				assert.Contains(t, err.Error(), c.contains)
			}
		})
	}
}

func TestCompleteJSONReturnsACompleteAnswer(t *testing.T) {
	for name, response := range map[string]string{
		"finish_reason stop":    `{"choices":[{"message":{"role":"assistant","content":"{\"action\":\"respond\"}"},"finish_reason":"stop"}]}`,
		"no finish_reason sent": `{"choices":[{"message":{"role":"assistant","content":"{\"action\":\"respond\"}"}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := completeJSONAgainst(t, response)
			require.NoError(t, err)
			assert.JSONEq(t, `{"action":"respond"}`, string(raw))
		})
	}
}
