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

// RuntimeType is how an agent runs (docs/adr/0065 §4).
// +kubebuilder:validation:Enum=builtin;claudeCode;opencode;byo
type RuntimeType string

const (
	// RuntimeTypeBuiltin is the Temporal-hosted declarative loop: no pod.
	RuntimeTypeBuiltin RuntimeType = "builtin"
	// RuntimeTypeClaudeCode is the generic Claude Code image.
	RuntimeTypeClaudeCode RuntimeType = "claudeCode"
	// RuntimeTypeOpencode is the generic opencode image.
	RuntimeTypeOpencode RuntimeType = "opencode"
	// RuntimeTypeBYO is any image that implements runtime contract v2.
	RuntimeTypeBYO RuntimeType = "byo"
)

// AgentRuntimeSpec is how agents run: one runtime image serves every Agent
// whose runtimeRef names it. It holds nothing about what an agent does.
// +kubebuilder:validation:XValidation:rule="self.type == 'builtin' ? !has(self.workload) : has(self.workload)",message="workload is required for claudeCode, opencode and byo, and forbidden for builtin (it has no pod)"
type AgentRuntimeSpec struct {
	// type selects the runtime. Changing an Agent from claudeCode to
	// opencode is a runtimeRef change; see docs/crds.md for what each type
	// can honour.
	// +required
	Type RuntimeType `json:"type"`

	// workload is the agent pod. Its serviceAccountName and secretEnv
	// Secrets must exist in the namespace of every Agent using this runtime
	// (an AgentRuntime is only referenced from its own namespace).
	// +optional
	Workload *Workload `json:"workload,omitempty"`

	// identityProviders are the providers its pods may act with: the model
	// credential (e.g. "claude") and those its Agents' runs use on a caller's
	// behalf (e.g. "github"; docs/adr/0065 §1).
	// +optional
	// +listType=set
	IdentityProviders []string `json:"identityProviders,omitempty"`

	// egressPolicyRefs are EgressPolicies every agent on this runtime gets,
	// in addition to its own (ADR 0065 §5; enforced from phase 4).
	// +optional
	EgressPolicyRefs []LocalObjectReference `json:"egressPolicyRefs,omitempty"`
}

// AgentRuntimeStatus is the observed state of an AgentRuntime.
type AgentRuntimeStatus struct {
	// observedGeneration is the generation the conditions describe.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// image is the workload image as resolved for new runs.
	// +optional
	Image string `json:"image,omitempty"`

	// warnings are problems that do not stop the runtime being Ready, such
	// as an image pinned by tag instead of digest.
	// +optional
	Warnings []string `json:"warnings,omitempty"`

	// conditions: Ready (the workload's ServiceAccount, Secrets' references,
	// resources, IdentityProviders and EgressPolicies all check out).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.status.image`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`

// AgentRuntime is how agents run (docs/adr/0065 §1).
type AgentRuntime struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec AgentRuntimeSpec `json:"spec"`
	// +optional
	Status AgentRuntimeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentRuntimeList contains a list of AgentRuntime.
type AgentRuntimeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentRuntime `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentRuntime{}, &AgentRuntimeList{})
}
