package catalog

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// Spec mirrors of the core-controller api/v1alpha2 types: catalog fields and
// what a workflow needs to dispatch. Launch fields (image, env, resources)
// are core-controller's.

type accessSpec struct {
	AllowedRoles      []string `json:"allowedRoles"`
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`
	Tier              string   `json:"tier,omitempty"`
}

type toolIdentitySpec struct {
	IdentityProviders []string `json:"identityProviders,omitempty"`
	DefaultIdentity   string   `json:"defaultIdentity,omitempty"`
}

type catalogSpec struct {
	Description        string `json:"description"`
	Input              string `json:"input,omitempty"`
	Output             string `json:"output,omitempty"`
	OrchestratorPrompt string `json:"orchestratorPrompt,omitempty"`
}

type envVarSpec struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type secretKeySpec struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

type secretEnvVarSpec struct {
	Name      string        `json:"name"`
	SecretRef secretKeySpec `json:"secretRef"`
}

// localPackageSpec mirrors api/v1alpha2 LocalToolPackage (ADR 0014): the
// packaging/execution fields the engine forwards to the executor sidecar.
type localPackageSpec struct {
	Runtime   string             `json:"runtime"`
	Package   string             `json:"package,omitempty"`
	Version   string             `json:"version,omitempty"`
	Entry     string             `json:"entry,omitempty"`
	SourceURL string             `json:"sourceURL,omitempty"`
	Checksum  string             `json:"checksum,omitempty"`
	Env       []envVarSpec       `json:"env,omitempty"`
	SecretEnv []secretEnvVarSpec `json:"secretEnv,omitempty"`
	Network   bool               `json:"network,omitempty"`
}

type toolSpec struct {
	Kind string `json:"kind"`
	catalogSpec
	InputSchema    json.RawMessage   `json:"inputSchema,omitempty"`
	Access         accessSpec        `json:"access"`
	Approval       string            `json:"approval,omitempty"`
	Identity       *toolIdentitySpec `json:"identity,omitempty"`
	TimeoutSeconds int32             `json:"timeoutSeconds,omitempty"`
	Local          *localPackageSpec `json:"local,omitempty"`
}

type mcpToolPolicySpec struct {
	Name     string      `json:"name"`
	Disabled bool        `json:"disabled,omitempty"`
	Access   *accessSpec `json:"access,omitempty"`
	Approval string      `json:"approval,omitempty"`
	Hidden   bool        `json:"hidden,omitempty"`
}

type mcpServerObject struct {
	Spec struct {
		Access              accessSpec          `json:"access"`
		Approval            string              `json:"approval,omitempty"`
		Identity            *toolIdentitySpec   `json:"identity,omitempty"`
		Tools               []mcpToolPolicySpec `json:"tools,omitempty"`
		ExposeUnlistedTools bool                `json:"exposeUnlistedTools,omitempty"`
	} `json:"spec"`
	Status struct {
		DiscoveredTools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description,omitempty"`
			InputSchema json.RawMessage `json:"inputSchema,omitempty"`
		} `json:"discoveredTools,omitempty"`
	} `json:"status"`
}

type objectRefSpec struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
}

type toolBindingSpec struct {
	ToolRef struct {
		Kind      string `json:"kind"`
		Name      string `json:"name"`
		Namespace string `json:"namespace,omitempty"`
	} `json:"toolRef"`
	Tools           []string `json:"tools,omitempty"`
	RequireApproval []string `json:"requireApproval,omitempty"`
	Approval        string   `json:"approval,omitempty"`
}

type skillSpec struct {
	catalogSpec
	Markdown     string `json:"markdown,omitempty"`
	MarkdownFrom *struct {
		ConfigMapKeyRef secretKeySpec `json:"configMapKeyRef"`
	} `json:"markdownFrom,omitempty"`
	Source    *json.RawMessage  `json:"source,omitempty"`
	Tools     []toolBindingSpec `json:"tools,omitempty"`
	SubAgents []struct {
		AgentRef struct {
			Name string `json:"name"`
		} `json:"agentRef"`
	} `json:"subAgents,omitempty"`
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`
	AllowCallerTools  *bool    `json:"allowCallerTools,omitempty"`
}

type agentRevisionObject struct {
	Spec struct {
		Agent struct {
			Name string `json:"name"`
			UID  string `json:"uid"`
		} `json:"agent"`
		Runtime struct {
			Type string `json:"type"`
			// identityProviders are the AgentRuntime's (the model credential
			// and the systems its runs act on); the revision's identity block
			// is only the Agent's mode (docs/crds.md, AgentRevision).
			IdentityProviders []string `json:"identityProviders,omitempty"`
		} `json:"runtime"`
		Catalog      catalogSpec `json:"catalog"`
		SystemPrompt string      `json:"systemPrompt,omitempty"`
		Model        *struct {
			ConfigRef  objectRefSpec `json:"configRef"`
			Provider   string        `json:"provider"`
			Model      string        `json:"model"`
			Endpoint   string        `json:"endpoint,omitempty"`
			Credential *struct {
				SecretKeyRef     *secretKeySpec `json:"secretKeyRef,omitempty"`
				IdentityProvider string         `json:"identityProvider,omitempty"`
			} `json:"credential,omitempty"`
		} `json:"model,omitempty"`
		Tools []struct {
			Name        string            `json:"name"`
			Kind        string            `json:"kind"`
			Target      objectRefSpec     `json:"target"`
			Execution   string            `json:"execution,omitempty"`
			RemoteName  string            `json:"remoteName,omitempty"`
			Description string            `json:"description,omitempty"`
			Input       string            `json:"input,omitempty"`
			InputSchema json.RawMessage   `json:"inputSchema,omitempty"`
			Approval    string            `json:"approval"`
			Access      accessSpec        `json:"access"`
			Identity    *toolIdentitySpec `json:"identity,omitempty"`
			GrantedBy   string            `json:"grantedBy"`
		} `json:"tools,omitempty"`
		Skills []struct {
			Name        string `json:"name"`
			Description string `json:"description,omitempty"`
			Markdown    string `json:"markdown,omitempty"`
			Path        string `json:"path"`
		} `json:"skills,omitempty"`
		SubAgents []struct {
			Name        string `json:"name"`
			Description string `json:"description,omitempty"`
		} `json:"subAgents,omitempty"`
		OutputSchema           json.RawMessage `json:"outputSchema,omitempty"`
		MaxIterations          int32           `json:"maxIterations,omitempty"`
		RuntimeOptions         json.RawMessage `json:"runtimeOptions,omitempty"`
		ApprovalTimeoutSeconds int32           `json:"approvalTimeoutSeconds,omitempty"`
		Access                 accessSpec      `json:"access"`
		Identity               *struct {
			DefaultIdentity   string   `json:"defaultIdentity,omitempty"`
			AllowedIdentities []string `json:"allowedIdentities,omitempty"`
		} `json:"identity,omitempty"`
		Observability *struct {
			Capture string `json:"capture,omitempty"`
		} `json:"observability,omitempty"`
	} `json:"spec"`
	Status struct {
		Conditions []metav1.Condition `json:"conditions,omitempty"`
	} `json:"status"`
}

func decodeSpec(obj *unstructured.Unstructured, into any) error {
	spec, found, err := unstructured.NestedMap(obj.Object, "spec")
	if err != nil || !found {
		return fmt.Errorf("%s %q has no spec: %w", obj.GetKind(), obj.GetName(), err)
	}
	return runtime.DefaultUnstructuredConverter.FromUnstructured(spec, into)
}

// decodeJSON decodes a whole object (spec and status) through JSON, which
// keeps schemaless fields (inputSchema, outputSchema) as raw JSON.
func decodeJSON(obj *unstructured.Unstructured, into any) error {
	raw, err := json.Marshal(obj.Object)
	if err != nil {
		return fmt.Errorf("%s %q: %w", obj.GetKind(), obj.GetName(), err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		return fmt.Errorf("%s %q: %w", obj.GetKind(), obj.GetName(), err)
	}
	return nil
}

func decodeSpecJSON(obj *unstructured.Unstructured, into any) error {
	spec, found, err := unstructured.NestedMap(obj.Object, "spec")
	if err != nil || !found {
		return fmt.Errorf("%s %q has no spec: %w", obj.GetKind(), obj.GetName(), err)
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return fmt.Errorf("%s %q: %w", obj.GetKind(), obj.GetName(), err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		return fmt.Errorf("%s %q: %w", obj.GetKind(), obj.GetName(), err)
	}
	return nil
}

// schemaObject is raw when it is a JSON object, else nil: a schema stored as
// anything else is dropped rather than handed to a model API.
func schemaObject(raw json.RawMessage) json.RawMessage {
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") || !json.Valid([]byte(trimmed)) {
		return nil
	}
	return json.RawMessage(trimmed)
}

// DecodeTool reads a Tool (kind job or local, ADR 0010/0014/0065). A local
// Tool carries LocalExec, which selects the sidecar dispatch path.
func DecodeTool(obj *unstructured.Unstructured) (ToolDescriptor, error) {
	var spec toolSpec
	if err := decodeSpecJSON(obj, &spec); err != nil {
		return ToolDescriptor{}, err
	}
	d := ToolDescriptor{
		ID:                obj.GetName(),
		Description:       spec.Description,
		Input:             spec.Input,
		Output:            spec.Output,
		InputSchema:       schemaObject(spec.InputSchema),
		AllowedRoles:      spec.Access.AllowedRoles,
		AllowedPrincipals: spec.Access.AllowedPrincipals,
		Tier:              spec.Access.Tier,
		Approval:          spec.Approval,
	}
	if spec.Identity != nil {
		d.IdentityProviders = spec.Identity.IdentityProviders
		d.DefaultIdentity = spec.Identity.DefaultIdentity
	}
	switch spec.Kind {
	case "job":
	case "local":
		if spec.Local == nil {
			return ToolDescriptor{}, fmt.Errorf("tool %q is kind local without spec.local", obj.GetName())
		}
		d.LocalExec = localExec(*spec.Local, spec.TimeoutSeconds)
	default:
		return ToolDescriptor{}, fmt.Errorf("tool %q has unknown kind %q", obj.GetName(), spec.Kind)
	}
	return d, nil
}

func localExec(l localPackageSpec, timeoutSeconds int32) *LocalExecSpec {
	var env map[string]string
	if len(l.Env) > 0 {
		env = make(map[string]string, len(l.Env))
		for _, e := range l.Env {
			env[e.Name] = e.Value
		}
	}
	var secretEnv []SecretEnvRef
	for _, e := range l.SecretEnv {
		secretEnv = append(secretEnv, SecretEnvRef{Name: e.Name, SecretName: e.SecretRef.Name, SecretKey: e.SecretRef.Key})
	}
	return &LocalExecSpec{
		Runtime:        l.Runtime,
		Package:        l.Package,
		Version:        l.Version,
		Entry:          l.Entry,
		SourceURL:      l.SourceURL,
		Checksum:       l.Checksum,
		Env:            env,
		SecretEnv:      secretEnv,
		Network:        l.Network,
		TimeoutSeconds: timeoutSeconds,
	}
}

// MCPToolName is an MCP tool's descriptor id and manifest name:
// "<server>__<tool>", characters outside [A-Za-z0-9_-] replaced, capped at 64.
// Mirrors core-controller's mcpToolName, so an id in the catalog is the name
// in every AgentRevision.
func MCPToolName(server, tool string) string {
	clean := func(s string) string {
		return strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
				return r
			}
			return '_'
		}, s)
	}
	name := clean(server) + "__" + clean(tool)
	if len(name) <= 64 {
		return name
	}
	sum := sha256.Sum256([]byte(server + "/" + tool))
	return name[:55] + "_" + hex.EncodeToString(sum[:])[:8]
}

// DecodeMCPServer reads the tools an MCPServer exposes (ADR 0045, 0065), one
// descriptor each, sorted by id. Exposure is default-deny: a discovered tool
// is exposed when spec.tools lists it (and it is not disabled), or when it is
// unlisted and exposeUnlistedTools is set. A tool not yet discovered has no
// schema to offer, so it is not exposed until the broker reports it.
func DecodeMCPServer(obj *unstructured.Unstructured) ([]ToolDescriptor, error) {
	var s mcpServerObject
	if err := decodeJSON(obj, &s); err != nil {
		return nil, err
	}
	server := obj.GetName()
	policy := map[string]mcpToolPolicySpec{}
	for _, p := range s.Spec.Tools {
		policy[p.Name] = p
	}
	var out []ToolDescriptor
	for _, d := range s.Status.DiscoveredTools {
		p, listed := policy[d.Name]
		if (listed && p.Disabled) || (!listed && !s.Spec.ExposeUnlistedTools) {
			continue
		}
		acc := s.Spec.Access
		if p.Access != nil {
			acc = *p.Access
		}
		approval := p.Approval
		if approval == "" {
			approval = s.Spec.Approval
		}
		schema := schemaObject(d.InputSchema)
		td := ToolDescriptor{
			ID:          MCPToolName(server, d.Name),
			Description: d.Description,
			// Input carries the schema so EmbeddingText() vectorizes
			// "description\n\nInput: <schema>", as it did for MCPTool.
			Input:             string(schema),
			InputSchema:       schema,
			AllowedRoles:      acc.AllowedRoles,
			AllowedPrincipals: acc.AllowedPrincipals,
			Tier:              acc.Tier,
			Approval:          approval,
			Hidden:            p.Hidden,
			MCPExec:           &MCPExecSpec{ServerRef: server, RemoteToolName: d.Name, InputSchema: string(schema)},
		}
		if s.Spec.Identity != nil {
			td.IdentityProviders = s.Spec.Identity.IdentityProviders
			td.DefaultIdentity = s.Spec.Identity.DefaultIdentity
		}
		out = append(out, td)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// ConfigMapReader reads one ConfigMap key, for a Skill's markdownFrom.
type ConfigMapReader func(name, key string) (string, error)

// ErrSkillNotInEngine is returned for a Skill whose content is a file bundle
// (spec.source): only a pod runtime can mount one, so the in-engine planner
// is never offered it. A revision still carries it to its pod.
var ErrSkillNotInEngine = errors.New("a file-bundle skill (spec.source) is mounted into agent pods and is not offered in-engine")

// approvalRank orders approvals: never < auto < always.
func approvalRank(a string) int {
	switch strings.ToLower(strings.TrimSpace(a)) {
	case "always":
		return 2
	case "auto":
		return 1
	}
	return 0
}

// StricterApproval returns the stricter of two approvals ("" counts as none).
func StricterApproval(a, b string) string {
	if approvalRank(b) > approvalRank(a) {
		return b
	}
	return a
}

// DecodeSkill reads a Skill (ADR 0065 §1). EffectiveRoles and the private
// scope are left to DeriveSkillAccess, which also expands whole-server MCP
// bindings into tool ids. readCM resolves markdownFrom; nil refuses one.
func DecodeSkill(obj *unstructured.Unstructured, readCM ConfigMapReader) (SkillDescriptor, error) {
	var spec skillSpec
	if err := decodeSpecJSON(obj, &spec); err != nil {
		return SkillDescriptor{}, err
	}
	d := SkillDescriptor{
		ID:               obj.GetName(),
		Description:      spec.Description,
		Input:            spec.Input,
		Output:           spec.Output,
		Markdown:         spec.Markdown,
		AllowCallerTools: spec.AllowCallerTools,
		// Copied as authored; DeriveSkillAccess turns it into the effective scope.
		AllowedPrincipals: spec.AllowedPrincipals,
	}
	switch {
	case spec.Source != nil:
		return SkillDescriptor{}, ErrSkillNotInEngine
	case spec.MarkdownFrom != nil:
		if readCM == nil {
			return SkillDescriptor{}, fmt.Errorf("skill %q reads its markdown from a ConfigMap, and no ConfigMap reader is configured", obj.GetName())
		}
		ref := spec.MarkdownFrom.ConfigMapKeyRef
		text, err := readCM(ref.Name, ref.Key)
		if err != nil {
			return SkillDescriptor{}, fmt.Errorf("skill %q markdownFrom %s/%s: %w", obj.GetName(), ref.Name, ref.Key, err)
		}
		d.Markdown = text
	}

	approve := func(id, a string) {
		if a == "" {
			return
		}
		if d.ToolApprovals == nil {
			d.ToolApprovals = map[string]string{}
		}
		d.ToolApprovals[id] = StricterApproval(d.ToolApprovals[id], a)
	}
	for _, b := range spec.Tools {
		switch b.ToolRef.Kind {
		case ToolKindMCPServer:
			if len(b.Tools) == 0 {
				d.ToolServers = append(d.ToolServers, b.ToolRef.Name)
				approve(serverApprovalKey(b.ToolRef.Name), b.Approval)
				// requireApproval names tools of the whole server too; the
				// per-id entries survive expandToolServers.
				for _, t := range b.RequireApproval {
					approve(MCPToolName(b.ToolRef.Name, t), "always")
				}
				continue
			}
			for _, t := range b.Tools {
				id := MCPToolName(b.ToolRef.Name, t)
				d.ToolIDs = append(d.ToolIDs, id)
				approve(id, b.Approval)
			}
			for _, t := range b.RequireApproval {
				approve(MCPToolName(b.ToolRef.Name, t), "always")
			}
		default: // Tool
			d.ToolIDs = append(d.ToolIDs, b.ToolRef.Name)
			approve(b.ToolRef.Name, b.Approval)
		}
	}
	for _, s := range spec.SubAgents {
		d.AgentIDs = append(d.AgentIDs, s.AgentRef.Name)
	}
	return d, nil
}

// serverApprovalKey is the ToolApprovals key of a whole-server binding's
// approval, applied to each of its tools when the binding is expanded.
func serverApprovalKey(server string) string { return "mcpserver:" + server }

// ServingRevision is an Agent's status.servingRevision: the revision new runs
// use. Empty when it has none.
func ServingRevision(agent *unstructured.Unstructured) string {
	name, _, _ := unstructured.NestedString(agent.Object, "status", "servingRevision")
	return name
}

// DecodeAgentRevision reads the descriptor of Agent agent from its serving
// AgentRevision rev (docs/adr/0065 §2). It refuses a revision that is not
// Ready or was compiled from another Agent, so an Agent is offered only when
// it can be launched.
func DecodeAgentRevision(agent, rev *unstructured.Unstructured) (AgentDescriptor, error) {
	var r agentRevisionObject
	if err := decodeJSON(rev, &r); err != nil {
		return AgentDescriptor{}, err
	}
	if r.Spec.Agent.Name != agent.GetName() || (r.Spec.Agent.UID != "" && agent.GetUID() != "" && r.Spec.Agent.UID != string(agent.GetUID())) {
		return AgentDescriptor{}, fmt.Errorf("AgentRevision %q belongs to Agent %q, not %q", rev.GetName(), r.Spec.Agent.Name, agent.GetName())
	}
	if c := condition(r.Status.Conditions, "Ready"); c == nil || c.Status != metav1.ConditionTrue {
		return AgentDescriptor{}, fmt.Errorf("AgentRevision %q is not Ready", rev.GetName())
	}
	spec := r.Spec
	d := AgentDescriptor{
		ID:                     agent.GetName(),
		Description:            spec.Catalog.Description,
		Input:                  spec.Catalog.Input,
		Output:                 spec.Catalog.Output,
		OrchestratorPrompt:     spec.Catalog.OrchestratorPrompt,
		AllowedRoles:           spec.Access.AllowedRoles,
		AllowedPrincipals:      spec.Access.AllowedPrincipals,
		Tier:                   spec.Access.Tier,
		Revision:               rev.GetName(),
		Runtime:                spec.Runtime.Type,
		SystemPrompt:           spec.SystemPrompt,
		OutputSchema:           schemaObject(spec.OutputSchema),
		MaxIterations:          spec.MaxIterations,
		RuntimeOptions:         schemaObject(spec.RuntimeOptions),
		ApprovalTimeoutSeconds: spec.ApprovalTimeoutSeconds,
	}
	if m := spec.Model; m != nil {
		ref := &ModelRef{Provider: m.Provider, Model: m.Model, Endpoint: m.Endpoint, Namespace: m.ConfigRef.Namespace}
		if ref.Namespace == "" {
			ref.Namespace = rev.GetNamespace()
		}
		if c := m.Credential; c != nil {
			if c.SecretKeyRef != nil {
				ref.SecretName, ref.SecretKey = c.SecretKeyRef.Name, c.SecretKeyRef.Key
			}
			ref.IdentityProvider = c.IdentityProvider
		}
		d.Model = ref
	}
	d.IdentityProviders = spec.Runtime.IdentityProviders
	if id := spec.Identity; id != nil {
		d.DefaultIdentity = id.DefaultIdentity
		d.AllowedIdentities = id.AllowedIdentities
	}
	if spec.Observability != nil {
		d.ContentCapture = spec.Observability.Capture
	}
	for _, t := range spec.Tools {
		at := AgentTool{
			Name:              t.Name,
			Kind:              t.Kind,
			Target:            t.Target.Name,
			TargetNamespace:   t.Target.Namespace,
			Execution:         t.Execution,
			RemoteName:        t.RemoteName,
			Description:       t.Description,
			Input:             t.Input,
			InputSchema:       schemaObject(t.InputSchema),
			Approval:          t.Approval,
			AllowedRoles:      t.Access.AllowedRoles,
			AllowedPrincipals: t.Access.AllowedPrincipals,
			Tier:              t.Access.Tier,
			GrantedBy:         t.GrantedBy,
		}
		if t.Identity != nil {
			at.IdentityProviders = t.Identity.IdentityProviders
			at.DefaultIdentity = t.Identity.DefaultIdentity
		}
		d.Tools = append(d.Tools, at)
	}
	for _, s := range spec.Skills {
		path := s.Path
		if path == "" {
			path = SkillsDir + "/" + s.Name
		}
		d.Skills = append(d.Skills, AgentSkill{Name: s.Name, Description: s.Description, Markdown: s.Markdown, Path: path})
	}
	for _, s := range spec.SubAgents {
		d.SubAgents = append(d.SubAgents, AgentSubAgent{Name: s.Name, Description: s.Description})
	}
	return d, nil
}

func condition(conds []metav1.Condition, t string) *metav1.Condition {
	for i := range conds {
		if conds[i].Type == t {
			return &conds[i]
		}
	}
	return nil
}
