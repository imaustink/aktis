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
	"k8s.io/apimachinery/pkg/runtime"
)

// MCPToolPolicy exposes one remote tool, optionally overriding the server's
// access and approval for it. Exposure is default-deny: a tool without an
// entry is not exposed unless the server sets exposeUnlistedTools.
type MCPToolPolicy struct {
	// name is the tool's name as the server reports it in tools/list.
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// disabled withdraws the tool: nothing can bind or call it. Keeps its
	// policy on record, and also withdraws a tool exposeUnlistedTools would
	// otherwise expose.
	// +optional
	Disabled bool `json:"disabled,omitempty"`

	// access replaces the server's access for this tool.
	// +optional
	Access *Access `json:"access,omitempty"`

	// approval replaces the server's approval for this tool.
	// +optional
	Approval Approval `json:"approval,omitempty"`

	// hidden keeps the tool out of semantic retrieval (ADR 0008): callable
	// when bound, never offered openly.
	// +optional
	Hidden bool `json:"hidden,omitempty"`
}

// MCPServerSpec is an authenticated route to one Model Context Protocol
// server (ADR 0045, 0065). Operator-authored and privileged: it adds an
// externally controlled call path reachable by agents.
type MCPServerSpec struct {
	// transport: only streamable-http (stateless per call, so each call can
	// carry the caller's token).
	// +required
	// +kubebuilder:validation:Enum=streamable-http
	Transport string `json:"transport"`

	// url is the server's endpoint: https:// for an external server, http://
	// allowed for an in-cluster Service.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^https?://`
	URL string `json:"url"`

	// displayName names the server for operators.
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// secretEnv is the DISCOVERY credential (a shared service identity used
	// for tools/list), from Secret keys in the server's namespace. Never
	// used for a call.
	// +optional
	SecretEnv []SecretEnvVar `json:"secretEnv,omitempty"`

	// identity is the INVOCATION credential, resolved per call; it fails
	// closed and never falls back to the discovery credential.
	// +optional
	Identity *ToolIdentity `json:"identity,omitempty"`

	// access is the default for every exposed tool.
	// +required
	Access Access `json:"access"`

	// approval is the default approval for every tool. Empty means the
	// binding agent's approvalDefault, else "never".
	// +optional
	Approval Approval `json:"approval,omitempty"`

	// tools is the allowlist of exposed tools, keyed by the remote name,
	// each with optional overrides. Default-deny: a discovered tool not
	// listed here is not exposed and cannot be bound, unless
	// exposeUnlistedTools is set.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=512
	Tools []MCPToolPolicy `json:"tools,omitempty"`

	// exposeUnlistedTools opts in to exposing every discovered tool not in
	// tools, with the server's access and approval. Default false: only
	// listed tools are exposed.
	// +optional
	ExposeUnlistedTools bool `json:"exposeUnlistedTools,omitempty"`

	// allowedNamespaces lists the namespaces whose Agents, AgentTemplates and
	// Skills may bind this server. Its own namespace always may; "*" is every
	// namespace.
	// +optional
	AllowedNamespaces AllowedNamespaces `json:"allowedNamespaces,omitempty"`
}

// MCPDiscoveredTool is one tool the server advertised on the last successful
// tools/list. A report, not a grant.
type MCPDiscoveredTool struct {
	// +required
	Name string `json:"name"`
	// +optional
	Description string `json:"description,omitempty"`
	// inputSchema is the tool's JSON Schema, verbatim.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	InputSchema *runtime.RawExtension `json:"inputSchema,omitempty"`
}

// MCPServerStatus is the observed state of an MCPServer. Two writers share
// it: the core-controller sets Accepted (spec validity); the mcp-broker
// sets discoveredTools and Ready/Degraded (discovery).
type MCPServerStatus struct {
	// discoveredTools is the inventory from the last successful tools/list,
	// written by the mcp-broker.
	// +optional
	// +listType=map
	// +listMapKey=name
	DiscoveredTools []MCPDiscoveredTool `json:"discoveredTools,omitempty"`

	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// conditions: Accepted (core-controller), Ready and Degraded
	// (mcp-broker).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Transport",type=string,JSONPath=`.spec.transport`
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.spec.url`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`

// MCPServer is an authenticated route to one MCP server and the policy for
// its tools (ADR 0045, 0065). It replaces MCPTool.
type MCPServer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec MCPServerSpec `json:"spec"`
	// +optional
	Status MCPServerStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// MCPServerList contains a list of MCPServer.
type MCPServerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []MCPServer `json:"items"`
}

func init() {
	SchemeBuilder.Register(&MCPServer{}, &MCPServerList{})
}
