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

package v1alpha1

// v1alpha1 is no longer served (docs/adr/0065, docs/crds.md "Migrating from
// v1alpha1"). It stays listed in each surviving CRD, `served: false` with a
// schema that preserves any fields, only so the API server accepts the CRD
// update on a cluster whose status.storedVersions still names v1alpha1. The
// core-controller's `migrate-aktis` hook rewrites every object at v1alpha2
// and then drops v1alpha1 from storedVersions; the release after next
// deletes this package. Nothing reads these types.

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// Agent is the unserved v1alpha1 placeholder; see the package comment.
type Agent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentList contains a list of Agent.
type AgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Agent `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// AgentRun is the unserved v1alpha1 placeholder; see the package comment.
type AgentRun struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentRunList contains a list of AgentRun.
type AgentRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentRun `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// Connection is the unserved v1alpha1 placeholder; see the package comment.
type Connection struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ConnectionList contains a list of Connection.
type ConnectionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Connection `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// Corpus is the unserved v1alpha1 placeholder; see the package comment.
type Corpus struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// CorpusList contains a list of Corpus.
type CorpusList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Corpus `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// EventSource is the unserved v1alpha1 placeholder; see the package comment.
type EventSource struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// EventSourceList contains a list of EventSource.
type EventSourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []EventSource `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// EventTrigger is the unserved v1alpha1 placeholder; see the package comment.
type EventTrigger struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// EventTriggerList contains a list of EventTrigger.
type EventTriggerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []EventTrigger `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// IdentityProvider is the unserved v1alpha1 placeholder; see the package comment.
type IdentityProvider struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// IdentityProviderList contains a list of IdentityProvider.
type IdentityProviderList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []IdentityProvider `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion
// +kubebuilder:resource:shortName=kb

// KnowledgeBase is the unserved v1alpha1 placeholder; see the package comment.
type KnowledgeBase struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// KnowledgeBaseList contains a list of KnowledgeBase.
type KnowledgeBaseList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []KnowledgeBase `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// MCPServer is the unserved v1alpha1 placeholder; see the package comment.
type MCPServer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// MCPServerList contains a list of MCPServer.
type MCPServerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []MCPServer `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// Skill is the unserved v1alpha1 placeholder; see the package comment.
type Skill struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SkillList contains a list of Skill.
type SkillList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Skill `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// Tool is the unserved v1alpha1 placeholder; see the package comment.
type Tool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ToolList contains a list of Tool.
type ToolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Tool `json:"items"`
}

// +kubebuilder:object:root=true
// +kubebuilder:unservedversion

// ToolRun is the unserved v1alpha1 placeholder; see the package comment.
type ToolRun struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +optional
	Spec runtime.RawExtension `json:"spec,omitzero"`
	// +optional
	Status runtime.RawExtension `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ToolRunList contains a list of ToolRun.
type ToolRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ToolRun `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Agent{}, &AgentList{})
	SchemeBuilder.Register(&AgentRun{}, &AgentRunList{})
	SchemeBuilder.Register(&Connection{}, &ConnectionList{})
	SchemeBuilder.Register(&Corpus{}, &CorpusList{})
	SchemeBuilder.Register(&EventSource{}, &EventSourceList{})
	SchemeBuilder.Register(&EventTrigger{}, &EventTriggerList{})
	SchemeBuilder.Register(&IdentityProvider{}, &IdentityProviderList{})
	SchemeBuilder.Register(&KnowledgeBase{}, &KnowledgeBaseList{})
	SchemeBuilder.Register(&MCPServer{}, &MCPServerList{})
	SchemeBuilder.Register(&Skill{}, &SkillList{})
	SchemeBuilder.Register(&Tool{}, &ToolList{})
	SchemeBuilder.Register(&ToolRun{}, &ToolRunList{})
}
