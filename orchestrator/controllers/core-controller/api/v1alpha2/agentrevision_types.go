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

// Labels and paths an AgentRevision and its runs carry.
const (
	// AgentRevisionAgentUIDLabel is on every AgentRevision: the owning
	// Agent's UID (names can exceed a label value's 63 characters).
	AgentRevisionAgentUIDLabel = "core.aktis.ai/agent-uid"

	// AgentRevisionInUseFinalizer is on every AgentRevision. When the
	// revision is deleted (by retention, or with its Agent), the controller
	// removes it only once no non-terminal AgentRun names the revision, so a
	// running agent keeps its revision and skills ConfigMap (docs/adr/0065
	// §2).
	AgentRevisionInUseFinalizer = "core.aktis.ai/revision-in-use"
	// AgentRevisionLabel is on an AgentRun's Job and pod: the revision it
	// runs.
	AgentRevisionLabel = "core.aktis.ai/revision"
	// SkillsMountDir is where skills are materialised in an agent pod, one
	// directory per skill (ADR 0065 §3.5).
	SkillsMountDir = "/etc/aktis/skills"
)

// RevisionAgent identifies the Agent a revision was compiled from.
type RevisionAgent struct {
	// +required
	Name string `json:"name"`
	// +required
	UID string `json:"uid"`
	// generation is the Agent generation that first compiled to this
	// revision. A later generation that compiles identically reuses it
	// (Agent.status.observedGeneration says which generation is serving).
	// Not part of the revision's hash.
	// +required
	Generation int64 `json:"generation"`
}

// RevisionRuntime is the AgentRuntime as resolved.
type RevisionRuntime struct {
	// name of the AgentRuntime (same namespace as the revision).
	// +required
	Name string `json:"name"`
	// +required
	Type RuntimeType `json:"type"`
	// workload is the runtime's workload, copied; absent for builtin. An
	// AgentRun's Job is built from this, never from the live AgentRuntime.
	// +optional
	Workload *Workload `json:"workload,omitempty"`
	// identityProviders are the AgentRuntime's: the model credential and
	// the providers its runs use on a caller's behalf.
	// +optional
	IdentityProviders []string `json:"identityProviders,omitempty"`
}

// RevisionModel is the ModelConfig as resolved.
type RevisionModel struct {
	// configRef is the ModelConfig it came from.
	// +required
	ConfigRef ObjectReference `json:"configRef"`
	// +required
	Provider ModelProvider `json:"provider"`
	// +required
	Model string `json:"model"`
	// endpoint, when not the provider's default.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// credential is where the real credential lives (a reference, never a
	// value); the Secret is in configRef's namespace. The pod gets a
	// placeholder (ADR 0065 §5).
	// +optional
	Credential *ModelCredential `json:"credential,omitempty"`
}

// RevisionTool is one entry of the tool manifest: a tool the agent may call,
// with everything the workflow needs to check and dispatch the call.
type RevisionTool struct {
	// name is what the runtime sends as tool_call.tool: the Tool's name, or
	// "<server>__<remote tool>" for an MCP tool (characters outside
	// [A-Za-z0-9_-] become "_", capped at 64). Unique within a revision.
	// +required
	Name string `json:"name"`

	// kind is the target kind: Tool or MCPServer.
	// +required
	Kind ToolKind `json:"kind"`

	// target is the Tool or MCPServer, namespace always filled in.
	// +required
	Target ObjectReference `json:"target"`

	// execution is a Tool's kind (job, local or agent); empty for MCP.
	// +optional
	Execution ToolExecution `json:"execution,omitempty"`

	// agent, for execution agent, is the Agent (in target's namespace) each
	// call dispatches an AgentRun of.
	// +optional
	Agent string `json:"agent,omitempty"`

	// remoteName is the MCP tool's name on the server (the tools/call
	// argument); empty for a Tool.
	// +optional
	RemoteName string `json:"remoteName,omitempty"`

	// +optional
	Description string `json:"description,omitempty"`

	// input describes the input in words, when there is no schema.
	// +optional
	Input string `json:"input,omitempty"`

	// inputSchema is the input's JSON Schema (a Tool's spec.inputSchema, or
	// the MCP server's discovered schema).
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	InputSchema *runtime.RawExtension `json:"inputSchema,omitempty"`

	// approval is the effective approval: the stricter of the target's
	// policy (or the template's approvalDefault when it sets none) and the
	// binding's.
	// +required
	Approval Approval `json:"approval"`

	// access is the target's effective access (an MCP tool's override, else
	// its server's). The workflow checks the caller against it per call.
	// +required
	Access Access `json:"access"`

	// identity is whose credential a call presents.
	// +optional
	Identity *ToolIdentity `json:"identity,omitempty"`

	// grantedBy says why the agent has the tool: "template", or
	// "skill:<namespace>/<name>".
	// +required
	GrantedBy string `json:"grantedBy"`
}

// RevisionSkill is one Skill as resolved.
type RevisionSkill struct {
	// name is the skill's directory under /etc/aktis/skills (its Skill
	// name; unique within a revision).
	// +required
	Name string `json:"name"`

	// skillRef is the Skill it came from.
	// +required
	SkillRef ObjectReference `json:"skillRef"`

	// +optional
	Description string `json:"description,omitempty"`

	// markdown is the resolved text, for a markdown or markdownFrom skill.
	// Pod runtimes also get it as <path>/SKILL.md.
	// +optional
	Markdown string `json:"markdown,omitempty"`

	// files are the bundle's paths (relative to path), for a configMap
	// source. Their content is in the revision's skills ConfigMap.
	// +optional
	Files []string `json:"files,omitempty"`

	// ociReference is the bundle artifact, for an oci source; mounted as an
	// image volume at path.
	// +optional
	OCIReference string `json:"ociReference,omitempty"`

	// digest is the sha256 of the skill's files (markdown or bundle), so a
	// content change makes a new revision.
	// +optional
	Digest string `json:"digest,omitempty"`

	// path is the skill's directory in an agent pod.
	// +required
	Path string `json:"path"`

	// allowCallerTools is the Skill's setting, copied.
	// +optional
	AllowCallerTools *bool `json:"allowCallerTools,omitempty"`
}

// RevisionSubAgent is an Agent this one may delegate to. It runs from its
// own serving revision at call time, so it is not frozen here.
type RevisionSubAgent struct {
	// name of the Agent (same namespace).
	// +required
	Name string `json:"name"`
	// description is when to delegate: the binding's override, else the
	// sub-agent's catalog description.
	// +optional
	Description string `json:"description,omitempty"`
	// grantedBy: "template" or "skill:<namespace>/<name>".
	// +required
	GrantedBy string `json:"grantedBy"`
}

// RevisionEgress is what an agent pod may reach (enforced from ADR 0065
// phase 4).
type RevisionEgress struct {
	// origins are implied by the revision: the model endpoint, as
	// scheme://host[:port].
	// +optional
	Origins []string `json:"origins,omitempty"`
	// deniedOrigins are the bound MCP servers' origins. The proxy removes
	// them from the run's allowlist whichever origin or EgressPolicy names
	// them, so MCP tools are reached only through the workflow, under the
	// binding's tool subset, RBAC and approval (docs/adr/0065 §5).
	// +optional
	DeniedOrigins []string `json:"deniedOrigins,omitempty"`
	// policyRefs are the Agent's and the runtime's EgressPolicies.
	// +optional
	PolicyRefs []LocalObjectReference `json:"policyRefs,omitempty"`
}

// AgentRevisionSpec is one Agent generation compiled: the template resolved,
// every reference resolved, the tool manifest built. Immutable; written only
// by the core-controller. The engine reads it to send the runtime's
// `config` (ADR 0065 §3), and the AgentRun controller builds the pod from
// it.
type AgentRevisionSpec struct {
	// +required
	Agent RevisionAgent `json:"agent"`

	// +required
	Runtime RevisionRuntime `json:"runtime"`

	// catalog is the template's catalog block.
	// +required
	Catalog Catalog `json:"catalog"`

	// systemPrompt is the resolved text (systemPrompt or systemPromptFrom).
	// +optional
	SystemPrompt string `json:"systemPrompt,omitempty"`

	// model is absent when the template names none (the runtime's default).
	// +optional
	Model *RevisionModel `json:"model,omitempty"`

	// tools is the tool manifest, sorted by name.
	// +optional
	Tools []RevisionTool `json:"tools,omitempty"`

	// skills, in the template's binding order.
	// +optional
	Skills []RevisionSkill `json:"skills,omitempty"`

	// subAgents, sorted by name.
	// +optional
	SubAgents []RevisionSubAgent `json:"subAgents,omitempty"`

	// outputSchema is the template's, copied.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	OutputSchema *runtime.RawExtension `json:"outputSchema,omitempty"`

	// +optional
	MaxIterations int32 `json:"maxIterations,omitempty"`

	// runtimeOptions is the template's, copied: free-form options the
	// runtime receives in its run config.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	RuntimeOptions *runtime.RawExtension `json:"runtimeOptions,omitempty"`

	// +optional
	ApprovalTimeoutSeconds int32 `json:"approvalTimeoutSeconds,omitempty"`

	// access is the Agent's.
	// +required
	Access Access `json:"access"`

	// identity is the Agent's.
	// +optional
	Identity *AgentIdentity `json:"identity,omitempty"`

	// observability is the Agent's.
	// +optional
	Observability *AgentObservability `json:"observability,omitempty"`

	// +optional
	Egress RevisionEgress `json:"egress,omitempty"`

	// sourceDigest is a sha256 over the spec of every object the compile
	// read (the Agent, its AgentTemplate, AgentRuntime, ModelConfig, Tools,
	// Skills, EgressPolicies and MCPServers) and each bound MCPServer's
	// status.discoveredTools. It is part of the revision's name hash, so a
	// change to any of them (an MCPServer's url or auth, a Tool's image)
	// yields a new revision even when the compiled config looks the same
	// (docs/adr/0065 §2).
	// +optional
	SourceDigest string `json:"sourceDigest,omitempty"`
}

// AgentRevisionStatus is the observed state of an AgentRevision.
type AgentRevisionStatus struct {
	// skillsConfigMap holds the files of the revision's markdown and
	// configMap skills, for pod runtimes; owned by the revision.
	// +optional
	SkillsConfigMap string `json:"skillsConfigMap,omitempty"`

	// conditions: Ready (everything the revision needs, such as its skills
	// ConfigMap, exists). A deleted revision is held by
	// AgentRevisionInUseFinalizer until no non-terminal AgentRun names it. The AgentRun controller refuses to start a run
	// from a revision that is not Ready.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agent.name`
// +kubebuilder:printcolumn:name="Generation",type=integer,JSONPath=`.spec.agent.generation`
// +kubebuilder:printcolumn:name="Runtime",type=string,JSONPath=`.spec.runtime.type`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// AgentRevision is the compiled, immutable config of one Agent generation
// (docs/adr/0065 §2). Named <agent>-<hash of spec>, so identical compiles
// share one; owned by the Agent; the controller keeps the newest ten plus
// the serving one and any a live AgentRun uses.
type AgentRevision struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="an AgentRevision's spec is immutable"
	Spec AgentRevisionSpec `json:"spec"`
	// +optional
	Status AgentRevisionStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// AgentRevisionList contains a list of AgentRevision.
type AgentRevisionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentRevision `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentRevision{}, &AgentRevisionList{})
}
