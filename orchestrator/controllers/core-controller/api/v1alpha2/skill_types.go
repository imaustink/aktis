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

// SkillMarkdownSource reads a skill's markdown from a ConfigMap key in the
// Skill's namespace.
type SkillMarkdownSource struct {
	// +required
	ConfigMapKeyRef ConfigMapKeySelector `json:"configMapKeyRef"`
}

// SkillFile maps one ConfigMap key to a path inside the skill's directory.
// ConfigMap keys can't contain "/", so nested files are listed here.
type SkillFile struct {
	// key in the ConfigMap's data.
	// +required
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`

	// path relative to the skill's directory; not absolute, no "..".
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('/') && !self.split('/').exists(s, s == '..' || s == '')",message="path must be relative, without empty or '..' segments"
	Path string `json:"path"`
}

// SkillConfigMapSource is a skill bundle (a SKILL.md plus the files it
// references) held in a ConfigMap in the Skill's namespace.
type SkillConfigMapSource struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// files maps keys to paths. Empty projects every key flat under its own
	// name, enough for a skill that is a lone SKILL.md.
	// +optional
	// +kubebuilder:validation:MaxItems=128
	Files []SkillFile `json:"files,omitempty"`
}

// SkillOCISource is a skill bundle published as an OCI artifact, mounted as
// an image volume (needs the ImageVolume feature on the cluster).
type SkillOCISource struct {
	// reference is the artifact, pinned by digest: `repo@sha256:<hex>`.
	// +required
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^[^@ ]+@sha256:[a-f0-9]{64}$`
	Reference string `json:"reference"`
}

// SkillSource is a file bundle: exactly one of a ConfigMap or an OCI
// artifact.
// +kubebuilder:validation:XValidation:rule="has(self.configMap) != has(self.oci)",message="exactly one of configMap or oci must be set"
type SkillSource struct {
	// +optional
	ConfigMap *SkillConfigMapSource `json:"configMap,omitempty"`
	// +optional
	OCI *SkillOCISource `json:"oci,omitempty"`
}

// SkillSpec is one concept (docs/adr/0065 §1): trusted instructions, as
// markdown or a file bundle, plus the tools and sub-agents they may use. A
// Skill is never run as a pod. It carries no allowedRoles: its audience is
// derived from what it binds (ADR 0011).
// +kubebuilder:validation:XValidation:rule="(has(self.markdown) ? 1 : 0) + (has(self.markdownFrom) ? 1 : 0) + (has(self.source) ? 1 : 0) == 1",message="exactly one of markdown, markdownFrom or source must be set"
type SkillSpec struct {
	Catalog `json:",inline"`

	// markdown is the skill's instructions, inline. Trusted,
	// operator-authored.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Markdown string `json:"markdown,omitempty"`

	// markdownFrom reads the markdown from a ConfigMap key.
	// +optional
	MarkdownFrom *SkillMarkdownSource `json:"markdownFrom,omitempty"`

	// source is a file bundle (a directory with a SKILL.md), materialised
	// into agent pods at /etc/aktis/skills/<name>. The builtin runtime,
	// which has no filesystem, cannot use one.
	// +optional
	Source *SkillSource `json:"source,omitempty"`

	// tools are the tools this skill may use; binding the skill grants
	// them. May be empty for a respond-only skill.
	// +optional
	// +kubebuilder:validation:MaxItems=128
	Tools []ToolBinding `json:"tools,omitempty"`

	// subAgents are the Agents (same namespace) this skill may delegate to.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	SubAgents []SubAgentBinding `json:"subAgents,omitempty"`

	// allowedPrincipals privately scopes this skill (ADR 0060); intersected
	// with the allowedPrincipals of every private thing it binds, so it can
	// narrow but never widen.
	// +optional
	// +listType=set
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`

	// allowCallerTools controls whether tools the caller supplies in the
	// request (ADR 0035) may be offered alongside this skill's. Unset means
	// allowed (the OpenAI wire-contract default). Not an authorization
	// boundary.
	// +optional
	AllowCallerTools *bool `json:"allowCallerTools,omitempty"`

	// allowedNamespaces lists the namespaces whose Agents and AgentTemplates
	// may bind this skill. Its own namespace always may; "*" is every
	// namespace.
	// +optional
	AllowedNamespaces AllowedNamespaces `json:"allowedNamespaces,omitempty"`
}

// SkillStatus is the observed state of a Skill.
type SkillStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions: Ready (its markdown source and same-namespace refs
	// resolve).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion

// Skill is trusted instructions plus the tools they may use
// (docs/adr/0008, 0065).
type Skill struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec SkillSpec `json:"spec"`
	// +optional
	Status SkillStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SkillList contains a list of Skill.
type SkillList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Skill `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Skill{}, &SkillList{})
}
