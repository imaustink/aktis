/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ModelProvider is the API a model is reached through.
// +kubebuilder:validation:Enum=anthropic;openai;openai-compatible
type ModelProvider string

const (
	ModelProviderAnthropic        ModelProvider = "anthropic"
	ModelProviderOpenAI           ModelProvider = "openai"
	ModelProviderOpenAICompatible ModelProvider = "openai-compatible"
)

// ModelCredential is where a model's API credential comes from: exactly one
// of a Secret key (a shared key) or an IdentityProvider (a per-caller
// credential, e.g. a linked Claude account). Pods only ever see a
// placeholder; the egress proxy sets the real header (ADR 0065 §5).
// +kubebuilder:validation:XValidation:rule="has(self.secretKeyRef) != has(self.identityProvider)",message="exactly one of secretKeyRef or identityProvider must be set"
type ModelCredential struct {
	// secretKeyRef is a Secret key in the ModelConfig's namespace. The
	// Secret must be labelled core.aktis.ai/model-credential=true: the
	// ModelConfig's author also chooses the endpoint the key is sent to, so
	// the Secret's own owner opting in is what stops a ModelConfig from
	// sending an unrelated Secret to a host its author controls. The builtin
	// runtime reads it from the engine's catalog namespace only, so a
	// builtin agent cannot use a ModelConfig shared from another namespace
	// with a secretKeyRef.
	// +optional
	SecretKeyRef *SecretKeySelector `json:"secretKeyRef,omitempty"`

	// identityProvider names an IdentityProvider (in the ModelConfig's
	// namespace) whose per-caller credential is used.
	// +optional
	// +kubebuilder:validation:MinLength=1
	IdentityProvider string `json:"identityProvider,omitempty"`
}

// ModelCredentialSecretLabel must be "true" on a Secret named by a
// ModelConfig's credential.secretKeyRef (see ModelCredential).
const ModelCredentialSecretLabel = "core.aktis.ai/model-credential"

// ModelConfigSpec names a model and how to reach it. It is the only place a
// model is named (docs/adr/0065 §1).
// +kubebuilder:validation:XValidation:rule="self.provider != 'openai-compatible' || has(self.endpoint)",message="endpoint is required for provider openai-compatible"
type ModelConfigSpec struct {
	// provider is the API: anthropic, openai, or openai-compatible (any
	// endpoint speaking the OpenAI chat API: vLLM, Ollama, LiteLLM, ...).
	// +required
	Provider ModelProvider `json:"provider"`

	// model is the provider's model id.
	// +required
	// +kubebuilder:validation:MinLength=1
	Model string `json:"model"`

	// endpoint is the API base URL, when not the provider's default.
	// +optional
	// +kubebuilder:validation:Pattern=`^https?://`
	Endpoint string `json:"endpoint,omitempty"`

	// credential is optional, for an unauthenticated (e.g. in-cluster)
	// endpoint.
	// +optional
	Credential *ModelCredential `json:"credential,omitempty"`

	// allowedNamespaces lists the namespaces whose AgentTemplates and Agents
	// may use this ModelConfig. Its own namespace always may; "*" is every
	// namespace.
	// +optional
	AllowedNamespaces AllowedNamespaces `json:"allowedNamespaces,omitempty"`
}

// ModelConfigStatus is the observed state of a ModelConfig.
type ModelConfigStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions: Ready (the credential's IdentityProvider exists).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Provider",type=string,JSONPath=`.spec.provider`
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.model`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`

// ModelConfig is a model and how to reach it (docs/adr/0065 §1).
type ModelConfig struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ModelConfigSpec `json:"spec"`
	// +optional
	Status ModelConfigStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ModelConfigList contains a list of ModelConfig.
type ModelConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ModelConfig `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ModelConfig{}, &ModelConfigList{})
}
