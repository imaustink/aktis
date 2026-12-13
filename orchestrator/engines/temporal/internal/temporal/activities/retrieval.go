package activities

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/aktisai/orchestrator/engines/temporal/internal/access"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/vectorstore"
)

const (
	RetrieveSkillsActivityName    = "RetrieveSkills"
	RetrieveAgentsActivityName    = "RetrieveAgents"
	RetrieveToolsActivityName     = "RetrieveTools"
	ResolveSkillToolsActivityName = "ResolveSkillTools"
	ResolveAgentActivityName      = "ResolveAgent"
	ResolveToolActivityName       = "ResolveTool"
	ResolveAgentToolsActivityName = "ResolveAgentTools"
)

// Caller is the resolved identity a retrieval runs as. Every activity fails
// closed: no subject means no results, and roles gate visibility at the
// store (Aktis ADR 0004/0008 discipline).
type Caller struct {
	Subject string   `json:"subject"`
	Roles   []string `json:"roles,omitempty"`

	// Principal is the stable per-human credential key, when established
	// (upstream ADR 0030 §6 / 0031). Subject stays what sessions and RBAC key
	// on; only durable per-user credentials move to the principal.
	Principal string `json:"principal,omitempty"`

	// PerUser asserts that Subject identifies ONE human. Set only by a
	// resolver that structurally knows — see authz.Identity for why inferring
	// it is unsound in the direction that leaks.
	PerUser bool `json:"perUser,omitempty"`

	// SenderSubject is the subject a webhook sender's account is linked
	// under, set ONLY from a verified sender assertion whose status is
	// "linked" (docs/adr/0049 §5) — never from a request body or an unsigned
	// envelope. It lets a private resource (ADR 0060) reach its owner on a
	// turn they triggered from GitHub as well as from chat. It identifies the
	// human who triggered the turn, not whose credentials it runs with; that
	// stays TurnInput.DelegatedSubject's job.
	SenderSubject string `json:"senderSubject,omitempty"`
}

// Viewer is what retrieval visibility is decided on (ADR 0060): the caller's
// roles, plus every subject that is known to be ONE particular human —
// Subject when PerUser says so, and a verified linked sender. A shared subject
// (a gateway, a bot, a trigger) contributes no principal, so private
// resources are invisible to it.
func (c Caller) Viewer() access.Viewer {
	v := access.Viewer{Roles: c.Roles}
	if c.PerUser && c.Subject != "" {
		v.Principals = append(v.Principals, c.Subject)
	}
	if c.SenderSubject != "" && c.SenderSubject != c.Subject {
		v.Principals = append(v.Principals, c.SenderSubject)
	}
	return v
}

type RetrieveInput struct {
	Caller  Caller `json:"caller"`
	Request string `json:"request"`
	TopK    int    `json:"topK,omitempty"`
}

const defaultTopK = 3

type ResolveSkillToolsInput struct {
	Caller  Caller `json:"caller"`
	SkillID string `json:"skillId"`
}

type ResolveAgentInput struct {
	Caller  Caller `json:"caller"`
	AgentID string `json:"agentId"`
}

// SkillTools is a selected skill plus its resolved, role-visible tools and
// agents — everything the planner needs for a turn.
type SkillTools struct {
	Skill  catalog.SkillDescriptor   `json:"skill"`
	Tools  []catalog.ToolDescriptor  `json:"tools,omitempty"`
	Agents []catalog.AgentDescriptor `json:"agents,omitempty"`
}

type RetrievalActivities struct {
	Collections vectorstore.Collections
	// CatalogNamespace is the namespace the engine runs ToolRuns and reads
	// Tools in. A revision tool whose target lives elsewhere is dropped by
	// ResolveAgentTools: dispatch is by name in this namespace, so it would
	// run a different object than the one its approval and access were
	// computed for.
	CatalogNamespace string
	// MCPNamespace is the namespace the mcp-broker resolves MCPServers in
	// (by name). A revision MCPServer entry whose target lives elsewhere is
	// dropped for the same reason. Empty means CatalogNamespace.
	MCPNamespace string
}

// RetrieveSkills returns the top-k role-visible skills for the request.
func (a *RetrievalActivities) RetrieveSkills(ctx context.Context, in RetrieveInput) ([]catalog.SkillDescriptor, error) {
	if in.Caller.Subject == "" {
		return nil, nil
	}
	hits, err := a.Collections.Skills.Query(ctx, in.Request, in.Caller.Viewer(), topK(in.TopK))
	if err != nil {
		return nil, err
	}
	return decodeHits[catalog.SkillDescriptor](hits)
}

// RetrieveAgents returns the top-k role-visible delegable agents.
func (a *RetrievalActivities) RetrieveAgents(ctx context.Context, in RetrieveInput) ([]catalog.AgentDescriptor, error) {
	if in.Caller.Subject == "" {
		return nil, nil
	}
	hits, err := a.Collections.Agents.Query(ctx, in.Request, in.Caller.Viewer(), topK(in.TopK))
	if err != nil {
		return nil, err
	}
	return decodeHits[catalog.AgentDescriptor](hits)
}

// ResolveSkillTools re-fetches a skill by id under the caller's current
// roles (fail closed — supports session continuity re-checks) and resolves
// its declared tool/agent refs directly, role-checked again, with no
// re-ranking (ADR 0008).
func (a *RetrievalActivities) ResolveSkillTools(ctx context.Context, in ResolveSkillToolsInput) (*SkillTools, error) {
	if in.Caller.Subject == "" || in.SkillID == "" {
		return nil, nil
	}

	skillHits, err := a.Collections.Skills.GetByIDs(ctx, []string{in.SkillID}, in.Caller.Viewer())
	if err != nil {
		return nil, err
	}
	if len(skillHits) == 0 {
		return nil, nil // not visible to this caller (or gone) — never an error
	}
	skills, err := decodeHits[catalog.SkillDescriptor](skillHits)
	if err != nil {
		return nil, err
	}
	result := &SkillTools{Skill: skills[0]}

	if len(result.Skill.ToolIDs) > 0 {
		toolHits, err := a.Collections.Tools.GetByIDs(ctx, result.Skill.ToolIDs, in.Caller.Viewer())
		if err != nil {
			return nil, err
		}
		if result.Tools, err = decodeHits[catalog.ToolDescriptor](toolHits); err != nil {
			return nil, err
		}
		// A binding's approval only tightens the tool's own (docs/adr/0065).
		for i := range result.Tools {
			if bound := result.Skill.ToolApprovals[result.Tools[i].ID]; bound != "" {
				result.Tools[i].Approval = catalog.StricterApproval(result.Tools[i].Approval, bound)
			}
		}
	}
	if len(result.Skill.AgentIDs) > 0 {
		agentHits, err := a.Collections.Agents.GetByIDs(ctx, result.Skill.AgentIDs, in.Caller.Viewer())
		if err != nil {
			return nil, err
		}
		if result.Agents, err = decodeHits[catalog.AgentDescriptor](agentHits); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// RetrieveTools returns the top-k role-visible tools for the request from the
// WHOLE catalog, unmediated by any skill.
//
// Deliberately separate from ResolveSkillTools, which resolves a skill's own
// declared refs. This one backs the two places that ask "is there any tool
// out there for this?" — the no-match fallback, and the out-of-scope guard on
// active-skill continuity. Its results are candidates, not selections: every
// caller runs them past CheckToolFit before the planner sees them.
func (a *RetrievalActivities) RetrieveTools(ctx context.Context, in RetrieveInput) ([]catalog.ToolDescriptor, error) {
	if in.Caller.Subject == "" {
		return nil, nil
	}
	hits, err := a.Collections.Tools.Query(ctx, in.Request, in.Caller.Viewer(), topK(in.TopK))
	if err != nil {
		return nil, err
	}
	return decodeHits[catalog.ToolDescriptor](hits)
}

// ResolveAgent fetches one agent by id under the caller's CURRENT roles,
// returning nil when it is gone or no longer visible — never an error.
//
// Used by EventTrigger dispatch (ADR 0048), which names an agent directly
// instead of retrieving one. The RBAC re-check is the point: a trigger is
// operator config, and config saying "dispatch to this agent" must not become
// a way around the roles that gate reaching it normally.
func (a *RetrievalActivities) ResolveAgent(ctx context.Context, in ResolveAgentInput) (*catalog.AgentDescriptor, error) {
	if in.Caller.Subject == "" || in.AgentID == "" {
		return nil, nil
	}
	hits, err := a.Collections.Agents.GetByIDs(ctx, []string{in.AgentID}, in.Caller.Viewer())
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}
	agents, err := decodeHits[catalog.AgentDescriptor](hits)
	if err != nil {
		return nil, err
	}
	return &agents[0], nil
}

type ResolveToolInput struct {
	Caller Caller `json:"caller"`
	ToolID string `json:"toolId"`
}

// ResolveTool fetches one tool by id under the caller's CURRENT roles,
// returning nil when it is gone or no longer visible — never an error.
//
// The EventTrigger toolRef counterpart of ResolveAgent (ADR 0048): a trigger
// naming a tool is operator config, not a grant, so the caller must be able
// to reach the tool exactly as they would through retrieval.
func (a *RetrievalActivities) ResolveTool(ctx context.Context, in ResolveToolInput) (*catalog.ToolDescriptor, error) {
	if in.Caller.Subject == "" || in.ToolID == "" {
		return nil, nil
	}
	hits, err := a.Collections.Tools.GetByIDs(ctx, []string{in.ToolID}, in.Caller.Viewer())
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}
	tools, err := decodeHits[catalog.ToolDescriptor](hits)
	if err != nil {
		return nil, err
	}
	return &tools[0], nil
}

// ResolveAgentToolsInput is an agent's tool manifest, from its revision
// (catalog.AgentDescriptor.Tools), and the caller the run acts for.
type ResolveAgentToolsInput struct {
	AgentID string              `json:"agentId"`
	Tools   []catalog.AgentTool `json:"tools"`
	Caller  Caller              `json:"caller"`
}

// ResolveAgentTools turns an agent's revision tool manifest into the tools
// this run may call (docs/adr/0065 §3.3): every entry the caller's access
// admits (AgentTool.Access, the target's effective access), as a dispatchable
// descriptor. The revision decides what the agent may call; the caller's
// access decides whether this caller may have it called for them. The
// workflow refuses any call outside the result.
//
// A local Tool's package is not in the revision, so it is read from the
// catalog by the Tool's name. A local Tool the catalog no longer has is
// dropped: there is nothing to run.
//
// Also dropped, because the engine has no way to run them as compiled:
//   - an agent-backed Tool (execution: agent). A ToolRun of it fails
//     ToolNotJob and the call would wait out the tool timeout.
//   - a Tool outside CatalogNamespace or an MCPServer outside MCPNamespace.
func (a *RetrievalActivities) ResolveAgentTools(ctx context.Context, in ResolveAgentToolsInput) ([]catalog.ToolDescriptor, error) {
	if len(in.Tools) == 0 {
		return nil, nil
	}
	viewer := in.Caller.Viewer()
	offered := make([]catalog.AgentTool, 0, len(in.Tools))
	for _, t := range in.Tools {
		if !a.dispatchable(t) || !viewer.Admits(t.Audience()) {
			continue
		}
		offered = append(offered, t)
	}
	var localRefs []string
	for _, t := range offered {
		if t.Execution == "local" {
			localRefs = append(localRefs, t.Target)
		}
	}
	locals := map[string]catalog.ToolDescriptor{}
	if len(localRefs) > 0 {
		hits, err := a.Collections.Tools.GetByIDsUnfiltered(ctx, localRefs)
		if err != nil {
			return nil, err
		}
		found, err := decodeHits[catalog.ToolDescriptor](hits)
		if err != nil {
			return nil, err
		}
		for _, t := range found {
			locals[t.ID] = t
		}
	}

	out := make([]catalog.ToolDescriptor, 0, len(offered))
	for _, t := range offered {
		d := t.Descriptor()
		if t.Execution == "local" {
			local, ok := locals[t.Target]
			if !ok || local.LocalExec == nil {
				continue
			}
			d.LocalExec = local.LocalExec
		}
		out = append(out, d)
	}
	return out, nil
}

// dispatchable reports whether the engine can run revision tool t as the
// revision compiled it.
func (a *RetrievalActivities) dispatchable(t catalog.AgentTool) bool {
	if t.Execution == catalog.ToolExecutionAgent {
		return false
	}
	if t.TargetNamespace == "" {
		return true
	}
	if t.Kind == catalog.ToolKindMCPServer {
		return t.TargetNamespace == a.mcpNamespace()
	}
	return t.TargetNamespace == a.CatalogNamespace
}

func (a *RetrievalActivities) mcpNamespace() string {
	if a.MCPNamespace != "" {
		return a.MCPNamespace
	}
	return a.CatalogNamespace
}

func topK(k int) int {
	if k <= 0 {
		return defaultTopK
	}
	return k
}

func decodeHits[T any](hits []vectorstore.Hit) ([]T, error) {
	out := make([]T, len(hits))
	for i, h := range hits {
		if err := json.Unmarshal(h.Descriptor, &out[i]); err != nil {
			return nil, fmt.Errorf("decode descriptor %s: %w", h.ID, err)
		}
	}
	return out, nil
}
