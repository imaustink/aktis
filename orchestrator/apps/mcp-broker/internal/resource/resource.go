// Package resource holds the MCPServer custom resource as the broker sees it,
// mirroring orchestrator/controllers/core-controller/api/v1alpha2/
// mcpserver_types.go. Only the fields the BROKER reads or writes are declared.
//
// MCPServer is operator-authored desired state. Its `spec.tools[]` is the
// operator's per-tool policy and default-deny allowlist (ADR 0065 §1); the
// broker writes only `status.discoveredTools` and the Ready/Degraded
// conditions (ADR 0045 §4). There is no derived MCPTool kind any more: an
// agent's revision lists MCP tools as `<server>__<tool>`, and the broker
// re-checks every call against this policy.
package resource

import (
	"encoding/json"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	Group           = "core.aktis.ai"
	Version         = "v1alpha2"
	MCPServerPlural = "mcpservers"
	MCPServerKind   = "MCPServer"
)

// MCPServerGVR is the resource for a given group/version (CRD_GROUP /
// CRD_VERSION are configurable, so this is a function).
func MCPServerGVR(group, version string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: group, Version: version, Resource: MCPServerPlural}
}

// SecretKeySelector is a Secret key reference, as on every CR that carries
// `secretEnv`.
type SecretKeySelector struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

type SecretEnvVar struct {
	Name      string            `json:"name"`
	SecretRef SecretKeySelector `json:"secretRef"`
}

// Access is who may call a tool (the shared v1alpha2 Access block).
type Access struct {
	AllowedRoles      []string `json:"allowedRoles"`
	AllowedPrincipals []string `json:"allowedPrincipals,omitempty"`
	// Tier is an operator-defined cost/trust class. Informational: as with
	// v1alpha1's MCPTool tier, no caller attribute is checked against it.
	Tier string `json:"tier,omitempty"`
}

// ToolIdentity is whose credential a call presents.
type ToolIdentity struct {
	IdentityProviders []string `json:"identityProviders,omitempty"`
	DefaultIdentity   string   `json:"defaultIdentity,omitempty"`
}

// MCPToolPolicy is one entry of spec.tools: the operator's decision to expose
// a remote tool, with optional overrides of the server's access and approval.
type MCPToolPolicy struct {
	Name     string  `json:"name"`
	Disabled bool    `json:"disabled,omitempty"`
	Access   *Access `json:"access,omitempty"`
	Approval string  `json:"approval,omitempty"`
	Hidden   bool    `json:"hidden,omitempty"`
}

type MCPServerSpec struct {
	Transport   string `json:"transport"`
	URL         string `json:"url"`
	DisplayName string `json:"displayName,omitempty"`
	// SecretEnv is the DISCOVERY (service) credential, for tools/list.
	SecretEnv []SecretEnvVar `json:"secretEnv,omitempty"`
	// Identity, when it names identityProviders, makes invocation require a
	// per-user delegated token (ADR 0045 §5).
	Identity            *ToolIdentity   `json:"identity,omitempty"`
	Access              Access          `json:"access"`
	Approval            string          `json:"approval,omitempty"`
	Tools               []MCPToolPolicy `json:"tools,omitempty"`
	ExposeUnlistedTools bool            `json:"exposeUnlistedTools,omitempty"`
	AllowedNamespaces   []string        `json:"allowedNamespaces,omitempty"`
}

// IdentityProviders is the server's invocation identity providers, if any.
func (s MCPServerSpec) IdentityProviders() []string {
	if s.Identity == nil {
		return nil
	}
	return s.Identity.IdentityProviders
}

type ObjectMeta struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace,omitempty"`
	UID             string `json:"uid,omitempty"`
	Generation      *int64 `json:"generation,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type MCPServer struct {
	APIVersion string        `json:"apiVersion,omitempty"`
	Kind       string        `json:"kind,omitempty"`
	Metadata   ObjectMeta    `json:"metadata"`
	Spec       MCPServerSpec `json:"spec"`
}

// MCPDiscoveredTool is one entry of status.discoveredTools.
type MCPDiscoveredTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	// InputSchema is the tool's JSON Schema, verbatim (a JSON object).
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

// Condition is the metav1.Condition shape, as the CRDs use it.
type Condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason"`
	Message            string `json:"message"`
	LastTransitionTime string `json:"lastTransitionTime"`
	ObservedGeneration *int64 `json:"observedGeneration,omitempty"`
}

// ServerFromUnstructured decodes an MCPServer from the dynamic client's form.
func ServerFromUnstructured(obj *unstructured.Unstructured) (*MCPServer, error) {
	raw, err := json.Marshal(obj.Object)
	if err != nil {
		return nil, err
	}
	var server MCPServer
	if err := json.Unmarshal(raw, &server); err != nil {
		return nil, err
	}
	return &server, nil
}

// ExposedTool is one remote tool as the policy exposes it: the access that
// gates a call to it and its effective approval.
type ExposedTool struct {
	Name     string
	Access   Access
	Approval string
	Hidden   bool
	// Listed is true when a spec.tools entry names the tool, false when it is
	// exposed only through exposeUnlistedTools.
	Listed bool
}

// Policy is the server's per-tool policy keyed by remote name.
type Policy struct {
	server  *MCPServer
	entries map[string]MCPToolPolicy
}

// PolicyOf builds the policy. `+listMapKey=name` on the CRD means a server
// cannot carry two entries for one tool; an entry with no name is skipped.
func PolicyOf(server *MCPServer) Policy {
	p := Policy{server: server, entries: map[string]MCPToolPolicy{}}
	for _, entry := range server.Spec.Tools {
		if entry.Name != "" {
			p.entries[entry.Name] = entry
		}
	}
	return p
}

// Lookup reports whether remote tool name is exposed and, if so, with which
// access and approval (docs/crds.md, MCPServer):
//
//   - listed in spec.tools and not disabled: exposed; the entry's access and
//     approval replace the server's when set;
//   - listed and disabled: withdrawn, even under exposeUnlistedTools;
//   - unlisted: exposed only when exposeUnlistedTools is true, with the
//     server's access and approval. Otherwise default-deny.
func (p Policy) Lookup(name string) (ExposedTool, bool) {
	spec := p.server.Spec
	entry, listed := p.entries[name]
	switch {
	case listed && entry.Disabled:
		return ExposedTool{}, false
	case listed:
		tool := ExposedTool{Name: name, Access: spec.Access, Approval: spec.Approval, Hidden: entry.Hidden, Listed: true}
		if entry.Access != nil {
			tool.Access = *entry.Access
		}
		if entry.Approval != "" {
			tool.Approval = entry.Approval
		}
		return tool, true
	case spec.ExposeUnlistedTools:
		return ExposedTool{Name: name, Access: spec.Access, Approval: spec.Approval}, true
	default:
		return ExposedTool{}, false
	}
}

// ListedEnabled returns the names of spec.tools entries that are not
// disabled, in spec order.
func (p Policy) ListedEnabled() []string {
	var out []string
	for _, entry := range p.server.Spec.Tools {
		if entry.Name != "" && !entry.Disabled {
			out = append(out, entry.Name)
		}
	}
	return out
}

// Caller is who a call is made for, as the engine resolved it: the caller's
// RBAC roles and the principals (subjects known to be one human) it may be
// matched against allowedPrincipals as (ADR 0004, 0060).
type Caller struct {
	Roles      []string `json:"roles,omitempty"`
	Principals []string `json:"principals,omitempty"`
}

// Admits reports whether c may call a tool gated by a: at least one of
// allowedRoles (fail-closed: no roles on either side admits no one) AND, when
// allowedPrincipals is set, at least one matching principal. The rule v1alpha1
// MCPTools were filtered by (the engine's access.Viewer.Admits).
func (c Caller) Admits(a Access) bool {
	if !overlaps(c.Roles, a.AllowedRoles) {
		return false
	}
	return len(a.AllowedPrincipals) == 0 || overlaps(c.Principals, a.AllowedPrincipals)
}

func overlaps(held, allowed []string) bool {
	if len(held) == 0 || len(allowed) == 0 {
		return false
	}
	set := make(map[string]struct{}, len(held))
	for _, h := range held {
		set[h] = struct{}{}
	}
	for _, a := range allowed {
		if _, ok := set[a]; ok {
			return true
		}
	}
	return false
}
