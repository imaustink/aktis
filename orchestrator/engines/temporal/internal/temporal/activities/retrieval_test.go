package activities_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/aktisai/orchestrator/engines/temporal/internal/access"
	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/temporal/activities"
	"github.com/aktisai/orchestrator/engines/temporal/internal/vectorstore"
)

// fakeStore serves canned records with the same visibility semantics as the
// Qdrant adapter (roles match-any OR unrestricted).
type fakeStore struct {
	records map[string]vectorstore.Record
}

func (f *fakeStore) Upsert(context.Context, []vectorstore.Record) error { return nil }
func (f *fakeStore) Delete(context.Context, []string) error             { return nil }

// visible applies the real store's rule, so these tests exercise private
// scoping (ADR 0060) as well as roles.
func (f *fakeStore) visible(r vectorstore.Record, viewer access.Viewer) bool {
	return viewer.Admits(access.Audience{
		Roles: r.Roles, Unrestricted: r.Unrestricted, Private: r.Private, Principals: r.Principals,
	})
}

func (f *fakeStore) Query(_ context.Context, _ string, roles access.Viewer, limit int) ([]vectorstore.Hit, error) {
	var hits []vectorstore.Hit
	for _, r := range f.records {
		if f.visible(r, roles) && len(hits) < limit {
			hits = append(hits, vectorstore.Hit{ID: r.ID, Descriptor: r.Descriptor})
		}
	}
	return hits, nil
}

func (f *fakeStore) GetByIDs(_ context.Context, ids []string, roles access.Viewer) ([]vectorstore.Hit, error) {
	var hits []vectorstore.Hit
	for _, id := range ids {
		if r, ok := f.records[id]; ok && f.visible(r, roles) {
			hits = append(hits, vectorstore.Hit{ID: r.ID, Descriptor: r.Descriptor})
		}
	}
	return hits, nil
}

// GetByIDsUnfiltered deliberately ignores roles — see the Store interface for
// the one question it answers.
func (f *fakeStore) GetByIDsUnfiltered(_ context.Context, ids []string) ([]vectorstore.Hit, error) {
	var hits []vectorstore.Hit
	for _, id := range ids {
		if r, ok := f.records[id]; ok {
			hits = append(hits, vectorstore.Hit{ID: r.ID, Descriptor: r.Descriptor})
		}
	}
	return hits, nil
}

// newFakeStore builds a store from records, keyed by id.
func newFakeStore(records ...vectorstore.Record) *fakeStore {
	byID := make(map[string]vectorstore.Record, len(records))
	for _, r := range records {
		byID[r.ID] = r
	}
	return &fakeStore{records: byID}
}

func rec(id string, roles []string, unrestricted bool, descriptor any) vectorstore.Record {
	raw, _ := json.Marshal(descriptor)
	return vectorstore.Record{ID: id, Roles: roles, Unrestricted: unrestricted, Descriptor: raw}
}

func testActivities() *activities.RetrievalActivities {
	return &activities.RetrievalActivities{Collections: vectorstore.Collections{
		Skills: &fakeStore{records: map[string]vectorstore.Record{
			"recipes": rec("recipes", []string{"cook"}, false, map[string]any{
				"id": "recipes", "markdown": "# recipes", "toolIds": []string{"scraper", "deployer"},
			}),
			"chitchat": rec("chitchat", nil, true, map[string]any{"id": "chitchat"}),
		}},
		Tools: &fakeStore{records: map[string]vectorstore.Record{
			"scraper":  rec("scraper", []string{"cook"}, false, map[string]any{"id": "scraper"}),
			"deployer": rec("deployer", []string{"admin"}, false, map[string]any{"id": "deployer"}),
		}},
		Agents: &fakeStore{records: map[string]vectorstore.Record{}},
	}}
}

func TestRetrieveSkillsFailsClosedWithoutSubject(t *testing.T) {
	skills, err := testActivities().RetrieveSkills(context.Background(), activities.RetrieveInput{
		Caller:  activities.Caller{Subject: "", Roles: []string{"cook"}},
		Request: "scrape a recipe",
	})
	require.NoError(t, err)
	require.Empty(t, skills)
}

func TestRetrieveSkillsFiltersByRole(t *testing.T) {
	skills, err := testActivities().RetrieveSkills(context.Background(), activities.RetrieveInput{
		Caller:  activities.Caller{Subject: "user:1", Roles: []string{"cook"}},
		Request: "scrape a recipe",
	})
	require.NoError(t, err)
	ids := make([]string, len(skills))
	for i, s := range skills {
		ids[i] = s.ID
	}
	require.ElementsMatch(t, []string{"recipes", "chitchat"}, ids)
}

func TestResolveSkillToolsDropsInvisibleRefs(t *testing.T) {
	result, err := testActivities().ResolveSkillTools(context.Background(), activities.ResolveSkillToolsInput{
		Caller:  activities.Caller{Subject: "user:1", Roles: []string{"cook"}},
		SkillID: "recipes",
	})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, "recipes", result.Skill.ID)
	// deployer requires admin — resolved list only carries what the caller may use
	require.Len(t, result.Tools, 1)
	require.Equal(t, "scraper", result.Tools[0].ID)
}

func TestResolveSkillToolsInvisibleSkillIsNil(t *testing.T) {
	result, err := testActivities().ResolveSkillTools(context.Background(), activities.ResolveSkillToolsInput{
		Caller:  activities.Caller{Subject: "user:1", Roles: []string{"viewer"}},
		SkillID: "recipes",
	})
	require.NoError(t, err)
	require.Nil(t, result)
}

// --- an agent's tools, from its revision's manifest (docs/adr/0065 §3.3) ---

func revTool(name string, roles ...string) catalog.AgentTool {
	return catalog.AgentTool{Name: name, Kind: catalog.ToolKindTool, Target: name, Execution: "job", AllowedRoles: roles, Approval: "never"}
}

// The revision decides what the agent may call; the caller's access decides
// whether this caller may have it called: an entry whose effective access does
// not admit the caller is not offered, and so can never be called.
func TestResolveAgentToolsNarrowsTheRevisionToTheCallersAccess(t *testing.T) {
	a := &activities.RetrievalActivities{Collections: vectorstore.Collections{Tools: newFakeStore()}}
	private := revTool("private", "eng")
	private.AllowedPrincipals = []string{"openwebui:someone-else"}
	tools, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{
		AgentID: "x",
		Tools:   []catalog.AgentTool{revTool("kubectl", "sre"), revTool("search", "eng"), private},
		Caller:  activities.Caller{Subject: "openwebui:u1", PerUser: true, Roles: []string{"eng"}},
	})
	require.NoError(t, err)
	require.Len(t, tools, 1)
	require.Equal(t, "search", tools[0].ID)
	require.Equal(t, "never", tools[0].Approval)
	require.Nil(t, tools[0].LocalExec)
	require.Nil(t, tools[0].MCPExec)
}

// An MCP entry dispatches through the broker under its revision name; its
// approval is the revision's effective one.
func TestResolveAgentToolsBuildsMCPDispatch(t *testing.T) {
	a := &activities.RetrievalActivities{Collections: vectorstore.Collections{Tools: newFakeStore()}}
	tools, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{
		AgentID: "x",
		Tools: []catalog.AgentTool{{
			Name: "signoz__query_traces", Kind: catalog.ToolKindMCPServer, Target: "signoz", RemoteName: "query_traces",
			InputSchema: json.RawMessage(`{"type":"object"}`), Approval: "always", AllowedRoles: []string{"eng"},
		}},
		Caller: activities.Caller{Subject: "u", Roles: []string{"eng"}},
	})
	require.NoError(t, err)
	require.Len(t, tools, 1)
	require.Equal(t, "signoz__query_traces", tools[0].ID)
	require.Equal(t, "always", tools[0].Approval)
	require.Equal(t, &catalog.MCPExecSpec{ServerRef: "signoz", RemoteToolName: "query_traces", InputSchema: `{"type":"object"}`}, tools[0].MCPExec)
}

// A local Tool's package is read from the catalog (unfiltered: the revision
// already decided); one the catalog no longer has is dropped.
func TestResolveAgentToolsFillsLocalPackagesFromTheCatalog(t *testing.T) {
	store := newFakeStore(rec("fmt-json", []string{"admin"}, false, catalog.ToolDescriptor{
		ID: "fmt-json", LocalExec: &catalog.LocalExecSpec{Runtime: "node", Package: "fmt-json", Version: "1.0.0"},
	}))
	a := &activities.RetrievalActivities{Collections: vectorstore.Collections{Tools: store}}
	local := revTool("fmt-json", "eng")
	local.Execution = "local"
	gone := revTool("gone", "eng")
	gone.Execution = "local"
	tools, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{
		AgentID: "x", Tools: []catalog.AgentTool{local, gone},
		Caller: activities.Caller{Subject: "u", Roles: []string{"eng"}},
	})
	require.NoError(t, err)
	require.Len(t, tools, 1)
	require.Equal(t, "node", tools[0].LocalExec.Runtime)
}

func TestResolveAgentToolsNoTools(t *testing.T) {
	a := &activities.RetrievalActivities{Collections: vectorstore.Collections{Tools: newFakeStore()}}
	declared, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{AgentID: "x"})
	require.NoError(t, err)
	require.Empty(t, declared)
}

// An agent-backed Tool has no dispatch path from a revision yet (a ToolRun of
// it fails ToolNotJob), so it is never offered.
func TestResolveAgentToolsDropsAgentBackedTools(t *testing.T) {
	a := &activities.RetrievalActivities{Collections: vectorstore.Collections{Tools: newFakeStore()}, CatalogNamespace: "aktis"}
	sub := revTool("ask-reviewer", "eng")
	sub.Execution = catalog.ToolExecutionAgent
	tools, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{
		AgentID: "x", Tools: []catalog.AgentTool{sub, revTool("search", "eng")},
		Caller: activities.Caller{Subject: "u", Roles: []string{"eng"}},
	})
	require.NoError(t, err)
	require.Len(t, tools, 1)
	require.Equal(t, "search", tools[0].ID)
}

// Dispatch is by name in the engine's namespace, so a revision entry for a
// Tool or MCPServer in another namespace is dropped, even when the engine's
// namespace has a same-named object: that one's image, identity and access
// are not what the revision's approval and access were computed for.
func TestResolveAgentToolsDropsOtherNamespaceTargets(t *testing.T) {
	store := newFakeStore(rec("deploy", []string{"eng"}, false, catalog.ToolDescriptor{
		ID: "deploy", LocalExec: &catalog.LocalExecSpec{Runtime: "node", Package: "deploy", Version: "1.0.0"},
	}))
	a := &activities.RetrievalActivities{Collections: vectorstore.Collections{Tools: store}, CatalogNamespace: "aktis"}
	foreignJob := revTool("deploy", "eng")
	foreignJob.TargetNamespace = "team-b"
	foreignLocal := revTool("deploy", "eng")
	foreignLocal.Execution = "local"
	foreignLocal.TargetNamespace = "team-b"
	foreignMCP := catalog.AgentTool{
		Name: "signoz__query_traces", Kind: catalog.ToolKindMCPServer, Target: "signoz", TargetNamespace: "team-b",
		RemoteName: "query_traces", AllowedRoles: []string{"eng"},
	}
	own := revTool("search", "eng")
	own.TargetNamespace = "aktis"
	tools, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{
		AgentID: "x", Tools: []catalog.AgentTool{foreignJob, foreignLocal, foreignMCP, own},
		Caller: activities.Caller{Subject: "u", Roles: []string{"eng"}},
	})
	require.NoError(t, err)
	require.Len(t, tools, 1)
	require.Equal(t, "search", tools[0].ID)
}

// The mcp-broker resolves MCPServers by name in its own namespace, which a
// split-namespace install sets apart from the catalog one: an MCP entry is
// compared with MCPNamespace, a Tool entry with CatalogNamespace.
func TestResolveAgentToolsComparesMCPEntriesWithTheMCPNamespace(t *testing.T) {
	a := &activities.RetrievalActivities{
		Collections:      vectorstore.Collections{Tools: newFakeStore()},
		CatalogNamespace: "aktis",
		MCPNamespace:     "mcp",
	}
	mcpTool := func(server, ns string) catalog.AgentTool {
		return catalog.AgentTool{
			Name: server + "__query_traces", Kind: catalog.ToolKindMCPServer, Target: server, TargetNamespace: ns,
			RemoteName: "query_traces", AllowedRoles: []string{"eng"},
		}
	}
	jobIn := func(ns string) catalog.AgentTool {
		j := revTool("deploy-"+ns, "eng")
		j.TargetNamespace = ns
		return j
	}
	tools, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{
		AgentID: "x",
		Tools: []catalog.AgentTool{
			mcpTool("signoz", "mcp"),    // offered: the broker's namespace
			mcpTool("grafana", "aktis"), // dropped: not where the broker looks
			mcpTool("other", "team-b"),  // dropped
			jobIn("aktis"),              // offered: the catalog namespace
			jobIn("mcp"),                // dropped: ToolRuns run in the catalog namespace
		},
		Caller: activities.Caller{Subject: "u", Roles: []string{"eng"}},
	})
	require.NoError(t, err)
	ids := make([]string, 0, len(tools))
	for _, d := range tools {
		ids = append(ids, d.ID)
	}
	require.ElementsMatch(t, []string{"signoz__query_traces", "deploy-aktis"}, ids)
}

// Unset, MCPNamespace defaults to the catalog namespace (a single-namespace
// install).
func TestResolveAgentToolsMCPNamespaceDefaultsToTheCatalog(t *testing.T) {
	a := &activities.RetrievalActivities{Collections: vectorstore.Collections{Tools: newFakeStore()}, CatalogNamespace: "aktis"}
	tools, err := a.ResolveAgentTools(context.Background(), activities.ResolveAgentToolsInput{
		AgentID: "x",
		Tools: []catalog.AgentTool{{
			Name: "signoz__query_traces", Kind: catalog.ToolKindMCPServer, Target: "signoz", TargetNamespace: "aktis",
			RemoteName: "query_traces", AllowedRoles: []string{"eng"},
		}},
		Caller: activities.Caller{Subject: "u", Roles: []string{"eng"}},
	})
	require.NoError(t, err)
	require.Len(t, tools, 1)
}
