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

// ToolExecution is how a Tool runs.
// +kubebuilder:validation:Enum=job;local;agent
type ToolExecution string

const (
	// ToolExecutionJob runs the tool as a one-shot Job (a ToolRun).
	ToolExecutionJob ToolExecution = "job"
	// ToolExecutionLocal runs packaged code in an executor sidecar of the
	// orchestrator pod (ADR 0014; formerly the LocalTool kind).
	ToolExecutionLocal ToolExecution = "local"
	// ToolExecutionAgent dispatches an AgentRun of the Agent named by
	// agentRef for each call (replaces v1alpha1's spec.agentRef).
	ToolExecutionAgent ToolExecution = "agent"
)

// LocalToolPackage is packaged code fetched from a language registry and run
// by a per-language executor sidecar (ADR 0014). Creating one is
// privileged: it fetches and runs third-party code. Gate it with RBAC.
// +kubebuilder:validation:XValidation:rule="self.runtime == 'shell' ? (has(self.sourceURL) && has(self.checksum)) : (has(self.package) && has(self.version))",message="shell needs sourceURL and checksum; node, python and go need package and version"
type LocalToolPackage struct {
	// runtime selects the executor sidecar.
	// +required
	// +kubebuilder:validation:Enum=node;python;go;shell
	Runtime string `json:"runtime"`

	// package is the registry coordinate: an npm package (node), a PyPI
	// distribution (python), or a Go module path with the command (go).
	// +optional
	Package string `json:"package,omitempty"`

	// version is the EXACT version (no ranges or tags); the sidecar rejects
	// anything else.
	// +optional
	Version string `json:"version,omitempty"`

	// entry is the module, console script or binary, when not the default.
	// +optional
	Entry string `json:"entry,omitempty"`

	// sourceURL is the pinned https:// script location (shell only).
	// +optional
	// +kubebuilder:validation:Pattern=`^https://`
	SourceURL string `json:"sourceURL,omitempty"`

	// checksum is the lowercase hex sha256 of the fetched artifact, verified
	// before it runs. Required for shell, recommended otherwise.
	// +optional
	// +kubebuilder:validation:Pattern=`^[a-f0-9]{64}$`
	Checksum string `json:"checksum,omitempty"`

	// env are static, non-secret environment variables.
	// +optional
	Env []EnvVar `json:"env,omitempty"`

	// secretEnv are resolved by the orchestrator (the sidecars hold no
	// Kubernetes identity) and passed over the pod-local socket.
	// +optional
	SecretEnv []SecretEnvVar `json:"secretEnv,omitempty"`

	// network opts in to egress; otherwise the sidecar unshares the network
	// namespace.
	// +optional
	Network bool `json:"network,omitempty"`

	// resources are per-execution bounds, mapped to rlimits.
	// +optional
	Resources ResourceRequirements `json:"resources,omitempty"`
}

// ToolSpec is a callable capability: a container Job, packaged local code,
// or another Agent (docs/adr/0010, 0014, 0065).
// +kubebuilder:validation:XValidation:rule="self.kind == 'job' ? (has(self.job) && !has(self.local) && !has(self.agentRef)) : self.kind == 'local' ? (has(self.local) && !has(self.job) && !has(self.agentRef)) : (has(self.agentRef) && !has(self.job) && !has(self.local))",message="kind job needs only job; kind local needs only local; kind agent needs only agentRef"
// +kubebuilder:validation:XValidation:rule="self.kind != 'agent' || (!has(self.timeoutSeconds) && !has(self.identity))",message="a kind agent Tool runs as its Agent: timeoutSeconds and identity are not used"
type ToolSpec struct {
	// kind is how the tool runs: job (a ToolRun Job), local (a sidecar) or
	// agent (an AgentRun of agentRef).
	// +required
	Kind ToolExecution `json:"kind"`

	Catalog `json:",inline"`

	// inputSchema is a JSON Schema for the tool's input. Without one, the
	// input is a single string described by `input`.
	// +optional
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:validation:Type=object
	InputSchema *runtime.RawExtension `json:"inputSchema,omitempty"`

	// access gates who may retrieve and call the tool.
	// +required
	Access Access `json:"access"`

	// approval is whether each call needs a human's approval. Empty means
	// the binding agent's approvalDefault, else "never".
	// +optional
	Approval Approval `json:"approval,omitempty"`

	// identity is whose credential a call presents.
	// +optional
	Identity *ToolIdentity `json:"identity,omitempty"`

	// timeoutSeconds bounds one call (a Job's activeDeadlineSeconds, or the
	// sidecar's kill). A ToolRun's own timeout wins. Default 300 for a job,
	// 30 for a local tool.
	// +optional
	// +kubebuilder:validation:Minimum=1
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// job is the container, for kind job.
	// +optional
	Job *Workload `json:"job,omitempty"`

	// local is the package, for kind local.
	// +optional
	Local *LocalToolPackage `json:"local,omitempty"`

	// agentRef, for kind agent, names an Agent in the Tool's namespace. Each
	// call dispatches an AgentRun from that Agent's serving revision.
	// +optional
	AgentRef *LocalObjectReference `json:"agentRef,omitempty"`

	// allowedNamespaces lists the namespaces whose Agents, AgentTemplates and
	// Skills may bind this tool. Its own namespace always may; "*" is every
	// namespace.
	// +optional
	AllowedNamespaces AllowedNamespaces `json:"allowedNamespaces,omitempty"`
}

// ToolStatus is the observed state of a Tool.
type ToolStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// +optional
	Warnings []string `json:"warnings,omitempty"`

	// conditions: Ready (a job's ServiceAccount exists; agent identity has
	// credentials to act with).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:storageversion
// +kubebuilder:printcolumn:name="Kind",type=string,JSONPath=`.spec.kind`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`

// Tool is a callable capability (docs/adr/0010, 0065).
type Tool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ToolSpec `json:"spec"`
	// +optional
	Status ToolStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ToolList contains a list of Tool.
type ToolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Tool `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Tool{}, &ToolList{})
}
