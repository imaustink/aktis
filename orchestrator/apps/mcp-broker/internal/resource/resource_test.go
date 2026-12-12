package resource

import (
	"testing"
)

func server(unlisted bool, tools ...MCPToolPolicy) *MCPServer {
	return &MCPServer{
		Metadata: ObjectMeta{Name: "github-mcp", UID: "u-1"},
		Spec: MCPServerSpec{
			Transport: "streamable-http", URL: "https://mcp.example/",
			Access:              Access{AllowedRoles: []string{"eng"}, Tier: "standard"},
			Approval:            "never",
			Tools:               tools,
			ExposeUnlistedTools: unlisted,
		},
	}
}

func TestPolicyLookup(t *testing.T) {
	override := &Access{AllowedRoles: []string{"admin"}, AllowedPrincipals: []string{"openwebui:alice"}}
	tools := []MCPToolPolicy{
		{Name: "search_issues"},
		{Name: "delete_repo", Access: override, Approval: "always", Hidden: true},
		{Name: "withdrawn", Disabled: true},
		{Name: ""},
	}
	cases := []struct {
		name         string
		unlisted     bool
		tool         string
		wantOK       bool
		wantRole     string
		wantApproval string
		wantListed   bool
	}{
		{"listed tool inherits the server's access and approval", false, "search_issues", true, "eng", "never", true},
		{"listed tool's overrides replace the server's", false, "delete_repo", true, "admin", "always", true},
		{"disabled entry is withdrawn", false, "withdrawn", false, "", "", false},
		{"disabled entry stays withdrawn under exposeUnlistedTools", true, "withdrawn", false, "", "", false},
		{"unlisted tool is denied by default", false, "list_repos", false, "", "", false},
		{"unlisted tool is exposed with the server's policy when opted in", true, "list_repos", true, "eng", "never", false},
		{"an entry with no name exposes nothing", false, "", false, "", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := PolicyOf(server(tc.unlisted, tools...)).Lookup(tc.tool)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v", ok)
			}
			if !ok {
				return
			}
			if len(got.Access.AllowedRoles) != 1 || got.Access.AllowedRoles[0] != tc.wantRole ||
				got.Approval != tc.wantApproval || got.Listed != tc.wantListed {
				t.Fatalf("got %+v", got)
			}
		})
	}
	if got, _ := PolicyOf(server(false, tools...)).Lookup("delete_repo"); !got.Hidden {
		t.Fatal("hidden lost")
	}
}

func TestListedEnabled(t *testing.T) {
	got := PolicyOf(server(false, MCPToolPolicy{Name: "a"}, MCPToolPolicy{Name: "b", Disabled: true}, MCPToolPolicy{Name: "c"})).ListedEnabled()
	if len(got) != 2 || got[0] != "a" || got[1] != "c" {
		t.Fatalf("got %v", got)
	}
}

func TestCallerAdmits(t *testing.T) {
	public := Access{AllowedRoles: []string{"eng", "support"}}
	private := Access{AllowedRoles: []string{"eng"}, AllowedPrincipals: []string{"openwebui:alice"}}
	cases := []struct {
		name   string
		caller Caller
		access Access
		want   bool
	}{
		{"a matching role admits", Caller{Roles: []string{"support"}}, public, true},
		{"no matching role refuses", Caller{Roles: []string{"sales"}}, public, false},
		{"no roles refuses (fail closed)", Caller{}, public, false},
		{"no allowedRoles admits no one", Caller{Roles: []string{"eng"}}, Access{}, false},
		{"private needs a matching principal", Caller{Roles: []string{"eng"}, Principals: []string{"openwebui:alice"}}, private, true},
		{"private refuses another principal", Caller{Roles: []string{"eng"}, Principals: []string{"openwebui:bob"}}, private, false},
		{"private refuses a caller with no principal", Caller{Roles: []string{"eng"}}, private, false},
		{"a principal never stands in for a role", Caller{Principals: []string{"openwebui:alice"}}, private, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.caller.Admits(tc.access); got != tc.want {
				t.Fatalf("Admits = %v", got)
			}
		})
	}
}

func TestIdentityProviders(t *testing.T) {
	s := server(false)
	if s.Spec.IdentityProviders() != nil {
		t.Fatal("no identity should mean no providers")
	}
	s.Spec.Identity = &ToolIdentity{IdentityProviders: []string{"github"}}
	if got := s.Spec.IdentityProviders(); len(got) != 1 || got[0] != "github" {
		t.Fatalf("got %v", got)
	}
}
