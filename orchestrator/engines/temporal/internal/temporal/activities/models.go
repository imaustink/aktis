package activities

import (
	"context"
	"encoding/base64"
	"fmt"

	"go.temporal.io/sdk/temporal"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/llm"
)

// ModelResolver builds the chat client for an agent's model, as its revision
// resolved it from a ModelConfig (docs/adr/0065 §1, §4): the builtin loop
// takes its model from there, never from the engine-wide OPENAI_MODEL.
type ModelResolver interface {
	Client(ctx context.Context, model catalog.ModelRef) (LLM, error)
}

// DefaultOpenAIEndpoint is provider openai's API base URL.
const DefaultOpenAIEndpoint = "https://api.openai.com/v1"

var secretGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

// ModelCredentialSecretLabel must be "true" on a Secret a ModelConfig's
// credential.secretKeyRef names. Mirrors the core-controller API constant:
// the Secret's owner opting in is what stops a ModelConfig's author, who also
// chooses the endpoint the key is sent to, from naming any Secret the worker
// can read and having its value posted to a host they control.
const ModelCredentialSecretLabel = "core.aktis.ai/model-credential"

// K8sModels reads a ModelConfig credential's Secret per call: a get always
// sees a rotated key, and the key never enters workflow history (the
// workflow only carries the reference).
type K8sModels struct {
	Kube dynamic.Interface
}

// misconfigured is a model problem no retry fixes.
func misconfigured(format string, args ...any) error {
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(format, args...), "model_config", nil)
}

func (k K8sModels) Client(ctx context.Context, m catalog.ModelRef) (LLM, error) {
	endpoint := m.Endpoint
	switch m.Provider {
	case "openai":
		if endpoint == "" {
			endpoint = DefaultOpenAIEndpoint
		}
	case "openai-compatible":
		if endpoint == "" {
			return nil, misconfigured("model %s: provider openai-compatible needs an endpoint", m.Model)
		}
	default:
		// The agent controller refuses this (Compatible=False,
		// ProviderUnsupported); checked again rather than trusted.
		return nil, misconfigured("model %s: the builtin runtime speaks the OpenAI chat API; provider %q is not supported", m.Model, m.Provider)
	}
	if m.Model == "" {
		return nil, misconfigured("the agent's ModelConfig names no model")
	}
	if m.IdentityProvider != "" {
		return nil, misconfigured("model %s: a per-caller credential (identityProvider %q) is not supported by the builtin runtime; use secretKeyRef", m.Model, m.IdentityProvider)
	}
	key := ""
	if m.SecretName != "" {
		if k.Kube == nil {
			return nil, fmt.Errorf("model %s: no Kubernetes client to read its credential", m.Model)
		}
		secret, err := k.Kube.Resource(secretGVR).Namespace(m.Namespace).Get(ctx, m.SecretName, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("model %s: read credential Secret %s/%s: %w", m.Model, m.Namespace, m.SecretName, err)
		}
		if secret.GetLabels()[ModelCredentialSecretLabel] != "true" {
			return nil, misconfigured("model %s: Secret %s/%s is not labelled %s=true, so it is not a model credential",
				m.Model, m.Namespace, m.SecretName, ModelCredentialSecretLabel)
		}
		encoded, _, _ := unstructured.NestedString(secret.Object, "data", m.SecretKey)
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil || len(raw) == 0 {
			return nil, misconfigured("model %s: Secret %s/%s has no usable key %q", m.Model, m.Namespace, m.SecretName, m.SecretKey)
		}
		key = string(raw)
	}
	return NonRetryableAnswers(llm.New(endpoint, key, m.Model)), nil
}
