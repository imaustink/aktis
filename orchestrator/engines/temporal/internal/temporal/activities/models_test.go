package activities_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
)

// staticModels hands every model the same client.
type staticModels struct{ llm activities.LLM }

func (s staticModels) Client(context.Context, catalog.ModelRef) (activities.LLM, error) {
	return s.llm, nil
}

func secretsClient(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{{Version: "v1", Resource: "secrets"}: "SecretList"}, objs...)
}

// secret is a Secret opted in as a model credential.
func secret(ns, name, key, value string) *unstructured.Unstructured {
	s := unlabelledSecret(ns, name, key, value)
	s.SetLabels(map[string]string{activities.ModelCredentialSecretLabel: "true"})
	return s
}

func unlabelledSecret(ns, name, key, value string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Secret",
		"metadata": map[string]any{"name": name, "namespace": ns},
		"data":     map[string]any{key: base64.StdEncoding.EncodeToString([]byte(value))},
	}}
}

// A builtin agent plans on its revision's model (docs/adr/0065 §4): the
// ModelConfig's endpoint, model id and Secret key, never the engine's own.
func TestPlanAgentActionUsesTheRevisionsModel(t *testing.T) {
	var gotModel, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(raw, &body)
		gotModel, gotAuth = body.Model, r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"{\"action\":\"finish\",\"tool_id\":\"\",\"tool_input\":\"\",\"question\":\"\",\"agent_id\":\"\",\"goal\":\"\",\"message\":\"done\"}"}}]}`))
	}))
	defer srv.Close()

	a := &activities.AgentLoopActivities{
		LLM:    erroringLLM{nil}, // the engine's model must not be used
		Models: activities.K8sModels{Kube: secretsClient(secret("models", "llm-key", "apiKey", "sk-agent"))},
	}
	plan, err := a.PlanAgentAction(context.Background(), activities.PlanAgentActionInput{
		Goal: "hi",
		Model: &catalog.ModelRef{
			Provider: "openai-compatible", Model: "qwen3", Endpoint: srv.URL,
			Namespace: "models", SecretName: "llm-key", SecretKey: "apiKey",
		},
	})
	require.NoError(t, err)
	require.Equal(t, "done", plan.Message)
	require.Equal(t, "qwen3", gotModel)
	require.Equal(t, "Bearer sk-agent", gotAuth)
}

// No ModelConfig, no plan: the builtin runtime has no default model.
func TestPlanAgentActionRequiresAModel(t *testing.T) {
	a := &activities.AgentLoopActivities{LLM: erroringLLM{nil}, Models: staticModels{}}
	_, err := a.PlanAgentAction(context.Background(), activities.PlanAgentActionInput{Goal: "hi"})
	require.ErrorContains(t, err, "modelConfigRef")
}

func TestK8sModelsRefusesWhatBuiltinCannotSpeak(t *testing.T) {
	m := activities.K8sModels{Kube: secretsClient()}
	for name, ref := range map[string]catalog.ModelRef{
		"anthropic":                 {Provider: "anthropic", Model: "claude"},
		"openai-compatible, no url": {Provider: "openai-compatible", Model: "x"},
		"per-caller credential":     {Provider: "openai", Model: "x", IdentityProvider: "openai"},
		"secret without the key":    {Provider: "openai", Model: "x", Namespace: "models", SecretName: "missing", SecretKey: "k"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := m.Client(context.Background(), ref)
			require.Error(t, err)
		})
	}
}

// A ModelConfig's author chooses both the endpoint and the Secret: a Secret
// its owner did not opt in as a model credential is refused, and its value
// never reaches the endpoint.
func TestK8sModelsRefusesAnUnlabelledSecret(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
	}))
	defer srv.Close()

	a := &activities.AgentLoopActivities{
		LLM:    erroringLLM{nil},
		Models: activities.K8sModels{Kube: secretsClient(unlabelledSecret("models", "github-app", "apiKey", "sk-not-a-model-key"))},
	}
	_, err := a.PlanAgentAction(context.Background(), activities.PlanAgentActionInput{
		Goal: "hi",
		Model: &catalog.ModelRef{
			Provider: "openai-compatible", Model: "qwen3", Endpoint: srv.URL,
			Namespace: "models", SecretName: "github-app", SecretKey: "apiKey",
		},
	})
	require.ErrorContains(t, err, activities.ModelCredentialSecretLabel)
	require.NotContains(t, err.Error(), "sk-not-a-model-key")
	require.False(t, called, "the endpoint must not be called")
}
