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

// Blocks shared by several kinds (docs/adr/0065 §1). Each is defined once
// here and embedded, so "description", "allowedRoles" or "image" mean the
// same thing on every kind that has them.

// Catalog is how callers find and use a thing: the text the orchestrator
// embeds for retrieval and shows its planner. Embedded inline in Tool and
// Skill, so its fields sit at the top of their spec. An AgentRevision
// carries the Agent's: its template's description, input and
// orchestratorPrompt (no output; outputSchema replaces it).
type Catalog struct {
	// description is fed to the orchestrator's embedder for retrieval and is
	// the tool description a model sees.
	// +required
	// +kubebuilder:validation:MinLength=1
	Description string `json:"description"`

	// input describes, in plain language, what a caller passes (a goal, an
	// argv/stdin contract, ...).
	// +optional
	Input string `json:"input,omitempty"`

	// output describes, in plain language, what the caller gets back.
	// +optional
	Output string `json:"output,omitempty"`

	// orchestratorPrompt is guidance for the PARENT planner on when and how
	// to use this (what to pass, how to read replies). It never reaches the
	// thing's own loop. Trusted, catalog-authored.
	// +optional
	OrchestratorPrompt string `json:"orchestratorPrompt,omitempty"`
}

// Access is who may see and call a thing (ADR 0004, 0060).
type Access struct {
	// allowedRoles gates retrieval and calls (fail-closed): the caller needs
	// at least one of these roles.
	// +required
	// +kubebuilder:validation:MinItems=1
	// +listType=set
	AllowedRoles []string `json:"allowedRoles"`

	// allowedPrincipals privately scopes the thing to named callers on top
	// of allowedRoles (ADR 0060). Empty means public: allowedRoles alone
	// decides. A principal is a caller subject as the orchestrator resolves
	// it (e.g. "openwebui:<user-id>").
	// +optional
	// +listType=set
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`

	// tier is an operator-defined cost/trust class (e.g. "standard",
	// "privileged").
	// +optional
	Tier string `json:"tier,omitempty"`
}

// Approval is whether a human must approve a call before it runs (ADR 0003).
// "never" runs silently; "always" pauses for a human; "auto" consults an
// evaluator and escalates when unsure (until one is configured it behaves
// as "always"). The workflow enforces it, never the runtime (ADR 0065 §3.4).
// +kubebuilder:validation:Enum=never;always;auto
type Approval string

const (
	ApprovalNever  Approval = "never"
	ApprovalAuto   Approval = "auto"
	ApprovalAlways Approval = "always"
)

// Stricter returns the stricter of two approvals (never < auto < always);
// empty counts as never.
func (a Approval) Stricter(b Approval) Approval {
	rank := func(x Approval) int {
		switch x {
		case ApprovalAlways:
			return 2
		case ApprovalAuto:
			return 1
		default:
			return 0
		}
	}
	if rank(b) > rank(a) {
		return b
	}
	if a == "" {
		return ApprovalNever
	}
	return a
}

// EnvVar is a plain name/value pair for a container. Secrets belong in
// secretEnv, never here.
type EnvVar struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +required
	Value string `json:"value"`
}

// SecretKeySelector references one key of a Secret in the referrer's
// namespace. Only the reference lives in a spec, never the value.
type SecretKeySelector struct {
	// name of the Secret.
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// key within the Secret's data.
	// +required
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// ConfigMapKeySelector references one key of a ConfigMap in the referrer's
// namespace.
type ConfigMapKeySelector struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +required
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// SecretEnvVar is a container environment variable whose value comes from a
// Secret key in the same namespace, resolved via secretKeyRef when the Job
// is built.
type SecretEnvVar struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +required
	SecretRef SecretKeySelector `json:"secretRef"`
}

// ResourceRequirements mirrors corev1.ResourceRequirements' requests/limits.
type ResourceRequirements struct {
	// +optional
	Requests map[string]string `json:"requests,omitempty"`
	// +optional
	Limits map[string]string `json:"limits,omitempty"`
}

// InitContainer is a narrow init container run before the main "run"
// container. It shares the pod's /tmp emptyDir and gets the run's merged
// secretEnv under its own.
type InitContainer struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +required
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// +optional
	Command []string `json:"command,omitempty"`
	// +optional
	Args []string `json:"args,omitempty"`
	// +optional
	Env []EnvVar `json:"env,omitempty"`
	// +optional
	SecretEnv []SecretEnvVar `json:"secretEnv,omitempty"`
}

// Workload is a container the core-controller runs as a hardened one-shot
// Job (non-root, read-only root filesystem, all capabilities dropped,
// seccomp RuntimeDefault, /tmp an emptyDir). Shared by AgentRuntime (an
// agent pod) and job Tools (a tool pod).
type Workload struct {
	// image to run. Pin it by digest (`repo@sha256:...`) where you can; a
	// tag is accepted and reported as a warning in the owner's status.
	// +required
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// command overrides the image's entrypoint.
	// +optional
	Command []string `json:"command,omitempty"`

	// args are the container args. A ToolRun's own args replace them.
	// +optional
	Args []string `json:"args,omitempty"`

	// serviceAccountName the pod runs as. Must already exist in the run's
	// namespace; nothing creates it.
	// +required
	// +kubebuilder:validation:MinLength=1
	ServiceAccountName string `json:"serviceAccountName"`

	// resources are the container's requests and limits.
	// +optional
	Resources ResourceRequirements `json:"resources,omitempty"`

	// env are static, non-secret environment variables.
	// +optional
	Env []EnvVar `json:"env,omitempty"`

	// secretEnv are environment variables from Secret keys in the run's
	// namespace. For values the process must hold itself; model and GitHub
	// credentials move to the egress proxy (ADR 0065 §5).
	// +optional
	SecretEnv []SecretEnvVar `json:"secretEnv,omitempty"`

	// initContainers run before the main container, sharing its /tmp.
	// +optional
	InitContainers []InitContainer `json:"initContainers,omitempty"`
}

// LocalObjectReference names an object in the referrer's namespace.
type LocalObjectReference struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// ObjectReference names an object, by default in the referrer's namespace.
// A reference into another namespace needs the target's
// spec.allowedNamespaces to admit the referrer's namespace; the controller
// reports a refusal as a condition (ResolvedRefs=False, RefNotPermitted).
type ObjectReference struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// namespace of the target; empty means the referrer's own.
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// IdentityMode is the identity an agent run acts as on the systems its
// resource providers reach (docs/adr/0049).
// +kubebuilder:validation:Enum=agent;delegated;hybrid
type IdentityMode string

const (
	// IdentityModeAgent: the agent's own credential for reads and writes.
	IdentityModeAgent IdentityMode = "agent"
	// IdentityModeDelegated: the caller's own credential for reads and writes.
	IdentityModeDelegated IdentityMode = "delegated"
	// IdentityModeHybrid: the caller's credential for reads, the agent's for
	// writes (docs/adr/0041).
	IdentityModeHybrid IdentityMode = "hybrid"
)

// ToolIdentityMode is the identity a single tool call acts as (docs/adr/0049
// step 5). A call has no read/write split, so there is no "hybrid".
// +kubebuilder:validation:Enum=agent;delegated
type ToolIdentityMode string

const (
	// ToolIdentityModeAgent: each resource provider's
	// IdentityProvider.spec.agentCredential, the operator's own credential.
	ToolIdentityModeAgent ToolIdentityMode = "agent"
	// ToolIdentityModeDelegated: the caller's own linked credential.
	ToolIdentityModeDelegated ToolIdentityMode = "delegated"
)

// ToolIdentity is whose credential a tool call presents (Tool, MCPServer).
type ToolIdentity struct {
	// identityProviders names IdentityProvider CRs whose credential a call
	// presents. With "delegated" the caller must have linked each; a missing
	// or expired link fails the call closed.
	// +optional
	// +listType=set
	IdentityProviders []string `json:"identityProviders,omitempty"`

	// defaultIdentity: "delegated" (the default) presents the caller's own
	// credential; "agent" presents each provider's agentCredential, so any
	// role-permitted caller acts with the operator's credential (keep
	// allowedRoles tight). Runtime providers (the model credential) are
	// always the caller's.
	// +optional
	DefaultIdentity ToolIdentityMode `json:"defaultIdentity,omitempty"`
}

// AllowedNamespaces lists the namespaces whose objects may reference this
// one. The object's own namespace is always allowed; "*" allows every
// namespace.
// +listType=set
type AllowedNamespaces []string

// Permits reports whether a referrer in namespace ns may use an object in
// namespace own that carries this list.
func (a AllowedNamespaces) Permits(own, ns string) bool {
	if ns == "" || ns == own {
		return true
	}
	for _, n := range a {
		if n == "*" || n == ns {
			return true
		}
	}
	return false
}

// RunOutcome is the structured outcome a read-only agent run reports
// (docs/adr/0055).
// +kubebuilder:validation:Enum=verdict;coordination;plan
type RunOutcome string

const (
	// RunOutcomeVerdict records a review verdict (aktis-verdict).
	RunOutcomeVerdict RunOutcome = "verdict"
	// RunOutcomeCoordination records a factory coordination decision
	// (aktis-coordinate).
	RunOutcomeCoordination RunOutcome = "coordination"
	// RunOutcomePlan records how many phases (stacked pull requests) an
	// issue needs (aktis-plan).
	RunOutcomePlan RunOutcome = "plan"
)

// Condition types and reasons shared by the v1alpha2 kinds.
const (
	// ConditionReady: the object is usable (for an Agent: its current
	// generation is serving).
	ConditionReady = "Ready"
	// ConditionAccepted: the spec is understood (checks CEL cannot express).
	ConditionAccepted = "Accepted"
	// ConditionResolvedRefs: every reference resolved and is permitted.
	ConditionResolvedRefs = "ResolvedRefs"
	// ConditionCompatible: the runtime type can honour every binding.
	ConditionCompatible = "Compatible"
)
