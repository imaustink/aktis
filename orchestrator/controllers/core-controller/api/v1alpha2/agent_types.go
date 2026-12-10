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

// AgentTemplateSource is exactly one of an inline template or a reference
// to an AgentTemplate in the Agent's namespace.
// +kubebuilder:validation:XValidation:rule="has(self.inline) != has(self.ref)",message="exactly one of inline or ref must be set"
type AgentTemplateSource struct {
	// +optional
	Inline *AgentTemplateSpec `json:"inline,omitempty"`
	// +optional
	Ref *LocalObjectReference `json:"ref,omitempty"`
}

// AgentIdentity is the identity an agent's runs act as (docs/adr/0049).
// +kubebuilder:validation:XValidation:rule="!has(self.defaultIdentity) || !has(self.allowedIdentities) || self.defaultIdentity in self.allowedIdentities",message="defaultIdentity must be one of allowedIdentities"
type AgentIdentity struct {
	// identityProviders the agent can use on the caller's behalf (e.g.
	// "github"); the caller must have linked them, depending on the mode.
	// +optional
	// +listType=set
	IdentityProviders []string `json:"identityProviders,omitempty"`

	// defaultIdentity: agent (its own credential), delegated (the caller's),
	// or hybrid (caller reads, agent writes). Unset infers hybrid when
	// "github" is declared, agent otherwise. An EventTrigger may override it
	// within allowedIdentities.
	// +optional
	DefaultIdentity IdentityMode `json:"defaultIdentity,omitempty"`

	// allowedIdentities limits which modes an EventTrigger's
	// target.identity may select. Unset allows all three.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=3
	AllowedIdentities []IdentityMode `json:"allowedIdentities,omitempty"`
}

// AgentObservability is an agent's trace settings (docs/adr/0050 §5).
type AgentObservability struct {
	// capture opts runs in to recording prompt and output text ("content"),
	// up to the deployment's ceiling. Runs with a caller's credentials or
	// that can reach a knowledge base or MCP tool are always "metadata".
	// +optional
	// +kubebuilder:validation:Enum=metadata;content
	// +kubebuilder:default=metadata
	Capture string `json:"capture,omitempty"`
}

// AgentSpec pairs a runtime (how) with a template (what), and says who may
// call it and as whom. Nothing else (docs/adr/0065 §1).
type AgentSpec struct {
	// runtimeRef names the AgentRuntime in the Agent's namespace.
	// +required
	RuntimeRef LocalObjectReference `json:"runtimeRef"`

	// template is the agent's AgentTemplateSpec, inline or by reference.
	// The catalog block (description, input, output, orchestratorPrompt)
	// comes from it.
	// +required
	Template AgentTemplateSource `json:"template"`

	// access gates who may retrieve and call this agent.
	// +required
	Access Access `json:"access"`

	// identity is the identity its runs act as.
	// +optional
	Identity *AgentIdentity `json:"identity,omitempty"`

	// observability tunes this agent's traces.
	// +optional
	Observability *AgentObservability `json:"observability,omitempty"`

	// egressPolicyRefs are EgressPolicies (in the Agent's namespace) its pods
	// may reach, on top of the origins its revision implies and the
	// runtime's policies (ADR 0065 §5; enforced from phase 4).
	// +optional
	EgressPolicyRefs []LocalObjectReference `json:"egressPolicyRefs,omitempty"`
}

// AgentStatus is the observed state of an Agent.
type AgentStatus struct {
	// observedGeneration is the Agent generation the conditions describe.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// latestRevision is the newest AgentRevision compiled from this Agent.
	// +optional
	LatestRevision string `json:"latestRevision,omitempty"`

	// servingRevision is the AgentRevision new runs use: the newest Ready
	// one. A failed edit leaves it on the last good revision; a running
	// AgentRun stays on the revision it started with.
	// +optional
	ServingRevision string `json:"servingRevision,omitempty"`

	// warnings are problems that do not block a revision (e.g. an MCP
	// server that has not reported its tools yet).
	// +optional
	Warnings []string `json:"warnings,omitempty"`

	// conditions:
	//   - Accepted: the spec is understood.
	//   - ResolvedRefs: every reference resolved, is permitted, and is not
	//     reporting Ready=False.
	//   - Compatible: the runtime type can honour every binding.
	//   - Ready: the current generation is compiled and serving.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Runtime",type=string,JSONPath=`.spec.runtimeRef.name`
// +kubebuilder:printcolumn:name="Serving",type=string,JSONPath=`.status.servingRevision`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Agent pairs an AgentRuntime with an AgentTemplate (docs/adr/0065 §1). The
// controller compiles each generation into an immutable AgentRevision.
type Agent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec AgentSpec `json:"spec"`
	// +optional
	Status AgentStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentList contains a list of Agent.
type AgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Agent `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Agent{}, &AgentList{})
}
