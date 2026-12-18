package catalog_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
)

func toolCR(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2",
		"kind":       "Tool",
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
}

func TestDecodeTool(t *testing.T) {
	tool, err := catalog.DecodeTool(toolCR("recipe-scraper", map[string]any{
		"kind":        "job",
		"description": "Scrapes recipes from URLs",
		"input":       "a recipe URL",
		"output":      "recipe markdown",
		"inputSchema": map[string]any{"type": "object"},
		"access":      map[string]any{"allowedRoles": []any{"cook", "admin"}, "tier": "standard"},
		"approval":    "auto",
		"job":         map[string]any{"image": "ghcr.io/x/recipe-scraper:latest"}, // launch field, ignored
	}))
	require.NoError(t, err)
	require.Equal(t, "recipe-scraper", tool.ID)
	require.Equal(t, []string{"cook", "admin"}, tool.AllowedRoles)
	require.Equal(t, "standard", tool.Tier)
	require.Equal(t, "auto", tool.Approval)
	require.JSONEq(t, `{"type":"object"}`, string(tool.InputSchema))
	require.Empty(t, tool.AgentRef)
	require.Nil(t, tool.LocalExec)
	require.Empty(t, tool.IdentityProviders)
	require.Contains(t, tool.EmbeddingText(), "Input: a recipe URL")
}

// A Tool can require a linked identity of its own (upstream ADR 0032 §2).
func TestDecodeToolIdentityProviders(t *testing.T) {
	tool, err := catalog.DecodeTool(toolCR("github", map[string]any{
		"kind":        "job",
		"description": "Runs a gh CLI command as the calling user",
		"access":      map[string]any{"allowedRoles": []any{"developer"}},
		"identity":    map[string]any{"identityProviders": []any{"github"}},
	}))
	require.NoError(t, err)
	require.Equal(t, []string{"github"}, tool.IdentityProviders)
}

// A kind: local Tool (the retired LocalTool, ADR 0014) decodes into the same
// descriptor, marked by LocalExec, so dispatch branches on that alone.
func TestDecodeLocalTool(t *testing.T) {
	tool, err := catalog.DecodeTool(toolCR("http-get-node", map[string]any{
		"kind":           "local",
		"description":    "fetch a URL",
		"input":          "a URL",
		"access":         map[string]any{"allowedRoles": []any{"reader"}},
		"timeoutSeconds": int64(30),
		"local": map[string]any{
			"runtime": "node", "package": "p", "version": "1.0.0", "network": false,
			"env": []any{map[string]any{"name": "FOO", "value": "bar"}},
			"secretEnv": []any{map[string]any{
				"name": "TOKEN", "secretRef": map[string]any{"name": "s", "key": "k"},
			}},
		},
	}))
	require.NoError(t, err)
	require.Equal(t, "http-get-node", tool.ID)
	require.Equal(t, []string{"reader"}, tool.AllowedRoles)
	require.NotNil(t, tool.LocalExec)
	require.Equal(t, "node", tool.LocalExec.Runtime)
	require.Equal(t, "p", tool.LocalExec.Package)
	require.Equal(t, "1.0.0", tool.LocalExec.Version)
	require.Equal(t, map[string]string{"FOO": "bar"}, tool.LocalExec.Env)
	require.Equal(t, []catalog.SecretEnvRef{{Name: "TOKEN", SecretName: "s", SecretKey: "k"}}, tool.LocalExec.SecretEnv)
	require.EqualValues(t, 30, tool.LocalExec.TimeoutSeconds)
}

func TestDecodeToolRefusesABadKind(t *testing.T) {
	_, err := catalog.DecodeTool(toolCR("x", map[string]any{"kind": "local", "description": "d"}))
	require.Error(t, err, "local without spec.local")
	_, err = catalog.DecodeTool(toolCR("x", map[string]any{"kind": "mcp", "description": "d"}))
	require.Error(t, err)
}

func mcpServerCR(spec, status map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "MCPServer",
		"metadata": map[string]any{"name": "github-mcp"},
		"spec":     spec, "status": status,
	}}
}

// An MCPServer offers its discovered tools default-deny (ADR 0065): listed in
// spec.tools and not disabled, or unlisted with exposeUnlistedTools. Each is
// a descriptor named <server>__<tool> that dispatches through the broker.
func TestDecodeMCPServer(t *testing.T) {
	discovered := map[string]any{"discoveredTools": []any{
		map[string]any{"name": "search_issues", "description": "Search GitHub issues", "inputSchema": map[string]any{"type": "object"}},
		map[string]any{"name": "delete_repo", "description": "Delete a repository"},
		map[string]any{"name": "list_prs", "description": "List pull requests"},
	}}
	spec := map[string]any{
		"access":   map[string]any{"allowedRoles": []any{"engineering"}},
		"approval": "never",
		"identity": map[string]any{"identityProviders": []any{"github"}},
		"tools": []any{
			map[string]any{"name": "search_issues", "hidden": true, "access": map[string]any{"allowedRoles": []any{"engineering", "support"}}},
			map[string]any{"name": "delete_repo", "disabled": true},
		},
	}
	tools, err := catalog.DecodeMCPServer(mcpServerCR(spec, discovered))
	require.NoError(t, err)
	require.Len(t, tools, 1, "list_prs is unlisted and delete_repo disabled")
	tool := tools[0]
	require.Equal(t, "github-mcp__search_issues", tool.ID)
	require.Equal(t, []string{"engineering", "support"}, tool.AllowedRoles, "a per-tool access block replaces the server's")
	require.Equal(t, "never", tool.Approval)
	require.True(t, tool.Hidden)
	require.Equal(t, []string{"github"}, tool.IdentityProviders)
	require.Equal(t, &catalog.MCPExecSpec{ServerRef: "github-mcp", RemoteToolName: "search_issues", InputSchema: `{"type":"object"}`}, tool.MCPExec)
	require.Equal(t, "Search GitHub issues\n\nInput: {\"type\":\"object\"}", tool.EmbeddingText())

	spec["exposeUnlistedTools"] = true
	tools, err = catalog.DecodeMCPServer(mcpServerCR(spec, discovered))
	require.NoError(t, err)
	require.Len(t, tools, 2)
	require.Equal(t, "github-mcp__list_prs", tools[0].ID)
	require.Equal(t, []string{"engineering"}, tools[0].AllowedRoles)
}

func TestMCPToolNameMatchesTheController(t *testing.T) {
	require.Equal(t, "signoz__query_traces", catalog.MCPToolName("signoz", "query_traces"))
	require.Equal(t, "my_srv__a_b", catalog.MCPToolName("my.srv", "a/b"))
	long := catalog.MCPToolName("server", string(make([]byte, 80)))
	require.Len(t, long, 64)
}

func skillCR(spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "Skill",
		"metadata": map[string]any{"name": "s"},
		"spec":     spec,
	}}
}

// A Skill's typed tools[] bindings (ADR 0065 §1): a Tool by name, an MCP
// server's named tools as <server>__<tool>, or a whole server; approvals
// tighten, requireApproval lists force "always".
func TestDecodeSkill(t *testing.T) {
	skill, err := catalog.DecodeSkill(skillCR(map[string]any{
		"description": "Refine and publish recipes",
		"markdown":    "# Recipe workflow\n...",
		"tools": []any{
			map[string]any{"toolRef": map[string]any{"kind": "Tool", "name": "recipe-scraper"}, "approval": "auto"},
			map[string]any{"toolRef": map[string]any{"kind": "MCPServer", "name": "github"}, "tools": []any{"search", "comment"}, "requireApproval": []any{"comment"}},
			map[string]any{"toolRef": map[string]any{"kind": "MCPServer", "name": "signoz"}, "approval": "always"},
		},
		"subAgents": []any{map[string]any{"agentRef": map[string]any{"name": "swe"}}},
	}), nil)
	require.NoError(t, err)
	require.Equal(t, "# Recipe workflow\n...", skill.Markdown)
	require.Equal(t, []string{"recipe-scraper", "github__search", "github__comment"}, skill.ToolIDs)
	require.Equal(t, []string{"signoz"}, skill.ToolServers)
	require.Equal(t, "auto", skill.ToolApprovals["recipe-scraper"])
	require.Equal(t, "always", skill.ToolApprovals["github__comment"])
	require.Empty(t, skill.ToolApprovals["github__search"])
	require.Equal(t, []string{"swe"}, skill.AgentIDs)
	require.False(t, skill.Unrestricted)
	require.Nil(t, skill.EffectiveRoles)

	// Expanding the whole-server binding at index time grants the server's
	// tools with the binding's approval, and their access narrows the skill.
	tools := map[string]catalog.ToolDescriptor{
		"recipe-scraper":  {ID: "recipe-scraper", AllowedRoles: []string{"cook", "eng"}},
		"github__search":  {ID: "github__search", AllowedRoles: []string{"eng"}, MCPExec: &catalog.MCPExecSpec{ServerRef: "github"}},
		"github__comment": {ID: "github__comment", AllowedRoles: []string{"eng"}, MCPExec: &catalog.MCPExecSpec{ServerRef: "github"}},
		"signoz__traces":  {ID: "signoz__traces", AllowedRoles: []string{"eng", "sre"}, MCPExec: &catalog.MCPExecSpec{ServerRef: "signoz"}},
	}
	agents := map[string]catalog.AgentDescriptor{"swe": {ID: "swe", AllowedRoles: []string{"eng"}}}
	derived := catalog.DeriveSkillAccess(skill, tools, agents)
	require.Contains(t, derived.ToolIDs, "signoz__traces")
	require.Equal(t, "always", derived.ToolApprovals["signoz__traces"])
	require.Equal(t, []string{"eng"}, derived.EffectiveRoles)
}

// requireApproval on a whole-server binding still forces "always" on the
// named tools once the server is expanded; the rest keep the binding's.
func TestDecodeSkillWholeServerRequireApproval(t *testing.T) {
	skill, err := catalog.DecodeSkill(skillCR(map[string]any{
		"description": "d",
		"tools": []any{
			map[string]any{"toolRef": map[string]any{"kind": "MCPServer", "name": "signoz"}, "requireApproval": []any{"query_traces"}},
		},
	}), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"signoz"}, skill.ToolServers)
	tools := map[string]catalog.ToolDescriptor{
		"signoz__query_traces": {ID: "signoz__query_traces", AllowedRoles: []string{"eng"}, MCPExec: &catalog.MCPExecSpec{ServerRef: "signoz"}},
		"signoz__list_alerts":  {ID: "signoz__list_alerts", AllowedRoles: []string{"eng"}, MCPExec: &catalog.MCPExecSpec{ServerRef: "signoz"}},
	}
	derived := catalog.DeriveSkillAccess(skill, tools, nil)
	require.ElementsMatch(t, []string{"signoz__query_traces", "signoz__list_alerts"}, derived.ToolIDs)
	require.Equal(t, "always", derived.ToolApprovals["signoz__query_traces"])
	require.Empty(t, derived.ToolApprovals["signoz__list_alerts"])
}

func TestDecodeSkillMarkdownFromAConfigMap(t *testing.T) {
	obj := skillCR(map[string]any{
		"description":  "d",
		"markdownFrom": map[string]any{"configMapKeyRef": map[string]any{"name": "skills", "key": "triage.md"}},
	})
	skill, err := catalog.DecodeSkill(obj, func(name, key string) (string, error) {
		require.Equal(t, "skills", name)
		require.Equal(t, "triage.md", key)
		return "# Triage", nil
	})
	require.NoError(t, err)
	require.Equal(t, "# Triage", skill.Markdown)

	_, err = catalog.DecodeSkill(obj, nil)
	require.Error(t, err, "no reader configured")
	_, err = catalog.DecodeSkill(obj, func(string, string) (string, error) { return "", errors.New("not found") })
	require.Error(t, err)
}

// A file-bundle skill is a pod runtime's: the in-engine planner never sees it.
func TestDecodeSkillBundleIsNotInEngine(t *testing.T) {
	_, err := catalog.DecodeSkill(skillCR(map[string]any{
		"description": "d",
		"source":      map[string]any{"oci": map[string]any{"image": "ghcr.io/x/skill:1"}},
	}), nil)
	require.ErrorIs(t, err, catalog.ErrSkillNotInEngine)
}

// AllowCallerTools is a *bool because nil means ALLOWED (upstream ADR 0035
// §4). Decoding an unset field to a non-nil false would silently refuse
// caller tools on every Skill that predates the feature.
func TestDecodeSkillAllowCallerTools(t *testing.T) {
	t.Run("unset stays nil", func(t *testing.T) {
		skill, err := catalog.DecodeSkill(skillCR(map[string]any{"description": "d", "markdown": "m"}), nil)
		require.NoError(t, err)
		require.Nil(t, skill.AllowCallerTools)
	})

	t.Run("explicit false is distinguishable from unset", func(t *testing.T) {
		skill, err := catalog.DecodeSkill(skillCR(map[string]any{"description": "d", "markdown": "m", "allowCallerTools": false}), nil)
		require.NoError(t, err)
		require.NotNil(t, skill.AllowCallerTools)
		require.False(t, *skill.AllowCallerTools)
	})
}

func agentCR(name, serving string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "Agent",
		"metadata": map[string]any{"name": name, "uid": "agent-uid"},
	}}
	if serving != "" {
		obj.Object["status"] = map[string]any{"servingRevision": serving}
	}
	return obj
}

func revisionCR(name, agent string, ready bool, spec map[string]any) *unstructured.Unstructured {
	status := "False"
	if ready {
		status = "True"
	}
	spec["agent"] = map[string]any{"name": agent, "uid": "agent-uid", "generation": int64(3)}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "AgentRevision",
		"metadata": map[string]any{"name": name, "namespace": "aktis"},
		"spec":     spec,
		"status": map[string]any{"conditions": []any{map[string]any{
			"type": "Ready", "status": status, "reason": "R", "lastTransitionTime": "2026-12-10T00:00:00Z",
		}}},
	}}
}

// An Agent is offered from its serving AgentRevision (ADR 0065 §2): the
// compiled prompt, model, tools (with effective approval and access), skills
// and settings all come from there.
func TestDecodeAgentRevision(t *testing.T) {
	agent := agentCR("cluster-debug", "cluster-debug-abc")
	require.Equal(t, "cluster-debug-abc", catalog.ServingRevision(agent))
	rev := revisionCR("cluster-debug-abc", "cluster-debug", true, map[string]any{
		"runtime":      map[string]any{"name": "builtin", "type": "builtin"},
		"catalog":      map[string]any{"description": "Debugs cluster problems", "orchestratorPrompt": "for k8s"},
		"systemPrompt": "You debug clusters.",
		"model": map[string]any{
			"configRef": map[string]any{"name": "gpt"}, "provider": "openai", "model": "gpt-5",
			"credential": map[string]any{"secretKeyRef": map[string]any{"name": "openai", "key": "apiKey"}},
		},
		"tools": []any{
			map[string]any{"name": "kubectl-readonly", "kind": "Tool", "target": map[string]any{"name": "kubectl-readonly"}, "execution": "job",
				"approval": "never", "access": map[string]any{"allowedRoles": []any{"sre"}}, "grantedBy": "template"},
			map[string]any{"name": "signoz__query", "kind": "MCPServer", "target": map[string]any{"name": "signoz"}, "remoteName": "query",
				"inputSchema": map[string]any{"type": "object"}, "approval": "always", "access": map[string]any{"allowedRoles": []any{"sre"}}, "grantedBy": "skill:aktis/obs"},
		},
		"skills":         []any{map[string]any{"name": "obs", "markdown": "# Obs", "path": "/etc/aktis/skills/obs"}},
		"subAgents":      []any{map[string]any{"name": "swe", "description": "writes fixes"}},
		"maxIterations":  int64(12),
		"runtimeOptions": map[string]any{"workflow": "task", "nested": map[string]any{"k": "v"}},
		"access":         map[string]any{"allowedRoles": []any{"sre"}, "allowedPrincipals": []any{"openwebui:alice"}},
	})
	d, err := catalog.DecodeAgentRevision(agent, rev)
	require.NoError(t, err)
	require.Equal(t, "cluster-debug", d.ID)
	require.Equal(t, "cluster-debug-abc", d.Revision)
	require.Equal(t, catalog.RuntimeBuiltin, d.Runtime)
	require.False(t, d.PodRuntime())
	require.Equal(t, "Debugs cluster problems", d.Description)
	require.Equal(t, "You debug clusters.", d.SystemPrompt)
	require.Equal(t, &catalog.ModelRef{Provider: "openai", Model: "gpt-5", Namespace: "aktis", SecretName: "openai", SecretKey: "apiKey"}, d.Model)
	require.Len(t, d.Tools, 2)
	require.Equal(t, "always", d.Tools[1].Approval)
	require.Equal(t, "query", d.Tools[1].RemoteName)
	require.Equal(t, []catalog.AgentSkill{{Name: "obs", Markdown: "# Obs", Path: "/etc/aktis/skills/obs"}}, d.Skills)
	require.Equal(t, []catalog.AgentSubAgent{{Name: "swe", Description: "writes fixes"}}, d.SubAgents)
	require.EqualValues(t, 12, d.MaxIterations)
	require.JSONEq(t, `{"workflow":"task","nested":{"k":"v"}}`, string(d.RuntimeOptions))
	require.Equal(t, []string{"openwebui:alice"}, d.AllowedPrincipals)
}

// A revision's identity providers are its runtime's: the compiler writes
// them to spec.runtime.identityProviders, and spec.identity holds only the
// Agent's mode. Reading them from spec.identity launched every run with no
// model credential (a claudeCode run's egress proxy then had nothing to
// inject for api.anthropic.com).
func TestDecodeAgentRevisionIdentity(t *testing.T) {
	rev := revisionCR("swe-abc", "swe", true, map[string]any{
		"runtime":  map[string]any{"name": "claude-code", "type": "claudeCode", "identityProviders": []any{"claude", "claude-remote", "github"}},
		"catalog":  map[string]any{"description": "writes code"},
		"access":   map[string]any{"allowedRoles": []any{"writer"}},
		"identity": map[string]any{"defaultIdentity": "hybrid", "allowedIdentities": []any{"agent", "hybrid"}},
	})
	d, err := catalog.DecodeAgentRevision(agentCR("swe", "swe-abc"), rev)
	require.NoError(t, err)
	require.Equal(t, []string{"claude", "claude-remote", "github"}, d.IdentityProviders)
	require.Equal(t, "hybrid", d.DefaultIdentity)
	require.Equal(t, []string{"agent", "hybrid"}, d.AllowedIdentities)

	// An Agent that sets no mode has no identity block; its runtime's
	// providers still apply.
	rev = revisionCR("swe-def", "swe", true, map[string]any{
		"runtime": map[string]any{"name": "claude-code", "type": "claudeCode", "identityProviders": []any{"claude-remote"}},
		"catalog": map[string]any{"description": "writes code"},
		"access":  map[string]any{"allowedRoles": []any{"writer"}},
	})
	d, err = catalog.DecodeAgentRevision(agentCR("swe", "swe-def"), rev)
	require.NoError(t, err)
	require.Equal(t, []string{"claude-remote"}, d.IdentityProviders)
	require.Empty(t, d.DefaultIdentity)
}

// No Ready serving revision, nothing to launch: the Agent is not offered.
func TestDecodeAgentRevisionRefusesWhatCannotLaunch(t *testing.T) {
	spec := func() map[string]any {
		return map[string]any{"runtime": map[string]any{"type": "builtin"}, "catalog": map[string]any{"description": "d"}}
	}
	_, err := catalog.DecodeAgentRevision(agentCR("a", "a-1"), revisionCR("a-1", "a", false, spec()))
	require.ErrorContains(t, err, "not Ready")
	_, err = catalog.DecodeAgentRevision(agentCR("a", "b-1"), revisionCR("b-1", "b", true, spec()))
	require.ErrorContains(t, err, "belongs to Agent")
}

func TestDecodeMissingSpec(t *testing.T) {
	_, err := catalog.DecodeTool(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "broken"},
	}})
	require.Error(t, err)
}

func TestDeriveSkillAccess(t *testing.T) {
	tools := map[string]catalog.ToolDescriptor{
		"scraper":   {ID: "scraper", AllowedRoles: []string{"cook", "admin"}},
		"publisher": {ID: "publisher", AllowedRoles: []string{"admin", "cook", "editor"}},
		"nobody":    {ID: "nobody", AllowedRoles: []string{}},
	}
	agents := map[string]catalog.AgentDescriptor{
		"swe": {ID: "swe", AllowedRoles: []string{"admin"}},
	}

	t.Run("no refs is unrestricted", func(t *testing.T) {
		s := catalog.DeriveSkillAccess(catalog.SkillDescriptor{ID: "chat"}, tools, agents)
		require.True(t, s.Unrestricted)
		require.Nil(t, s.EffectiveRoles)
	})

	t.Run("intersection of tool roles", func(t *testing.T) {
		s := catalog.DeriveSkillAccess(catalog.SkillDescriptor{
			ID: "recipes", ToolIDs: []string{"scraper", "publisher"},
		}, tools, agents)
		require.False(t, s.Unrestricted)
		require.ElementsMatch(t, []string{"cook", "admin"}, s.EffectiveRoles)
	})

	t.Run("agent ref narrows the intersection", func(t *testing.T) {
		s := catalog.DeriveSkillAccess(catalog.SkillDescriptor{
			ID: "coding", ToolIDs: []string{"scraper"}, AgentIDs: []string{"swe"},
		}, tools, agents)
		require.Equal(t, []string{"admin"}, s.EffectiveRoles)
	})

	t.Run("dangling ref fails closed", func(t *testing.T) {
		s := catalog.DeriveSkillAccess(catalog.SkillDescriptor{
			ID: "broken", ToolIDs: []string{"scraper", "missing"},
		}, tools, agents)
		require.False(t, s.Unrestricted)
		require.Empty(t, s.EffectiveRoles)
		require.NotNil(t, s.EffectiveRoles)
	})

	t.Run("disjoint roles fail closed", func(t *testing.T) {
		s := catalog.DeriveSkillAccess(catalog.SkillDescriptor{
			ID: "impossible", ToolIDs: []string{"scraper", "nobody"},
		}, tools, agents)
		require.Empty(t, s.EffectiveRoles)
	})
}

// A pre-v1alpha2 descriptor recorded its model as a bare id (Agent
// spec.model). It must still decode, so a conversation replaying such a turn
// and a legacy catalog record keep working; a v1alpha2 object round-trips.
func TestAgentDescriptorDecodesALegacyModelString(t *testing.T) {
	var legacy catalog.AgentDescriptor
	require.NoError(t, json.Unmarshal([]byte(`{"id":"swe","description":"d","allowedRoles":[],"model":"gpt-4o"}`), &legacy))
	require.Equal(t, &catalog.ModelRef{Model: "gpt-4o"}, legacy.Model)

	want := &catalog.ModelRef{Provider: "openai", Model: "gpt-5", Namespace: "aktis", SecretName: "openai", SecretKey: "apiKey"}
	raw, err := json.Marshal(catalog.AgentDescriptor{ID: "swe", Model: want})
	require.NoError(t, err)
	var current catalog.AgentDescriptor
	require.NoError(t, json.Unmarshal(raw, &current))
	require.Equal(t, want, current.Model)

	require.Error(t, json.Unmarshal([]byte(`{"model":42}`), &current))
}
