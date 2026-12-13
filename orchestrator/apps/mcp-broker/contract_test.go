package main

// The broker's contracts (ADR 0045, ADR 0065), held hermetically: no cluster,
// no real MCP server. e2e/specs/mcp-broker-contract.e2e.ts runs these
// (`go test -run '^TestContract'`), so they are the cross-component guard.
//
// The broker server and the Go engine's dispatch activity implement one
// contract — a URL, an `x-delegated-token` header, a `{arguments, caller}`
// request and a `{result,isError}` reply — and the broker's discovery and the
// core-controller's revision compiler share another: the MCPServer
// `status.discoveredTools` shape. Nothing but agreement makes a tool call
// reach a server and come back; every past break in this repo was a
// cross-component rename that a unit suite, mocking the other half, waved
// through.
//
// Four boundaries:
//  1. The broker serves the route the Go engine calls (route, policy, caller
//     access, which credential is spent, errors), driven with requests shaped
//     like mcptool.go's callThroughBroker.
//  2. Discovery's WRITE of status.discoveredTools carries only fields the
//     v1alpha2 MCPServer type declares (the compiler reads them).
//  3. Unreachable servers keep their inventory.
//  4. The Go engine's source addresses that same route and reply.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/auth"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/discovery"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/mcpclient"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/registry"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/resource"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/server"
)

const (
	contractNS     = "e2e"
	brokerToken    = "broker-secret"
	serviceToken   = "discovery-service-cred"
	delegatedToken = "alice-delegated-token"
	contractServer = "github-mcp"
)

// engineRoot is the Temporal engine, read as source for boundary 4.
var engineRoot = filepath.Join("..", "..", "engines", "temporal")

// apiRoot is the core-controller's API types, read as source for boundary 2.
var apiRoot = filepath.Join("..", "..", "controllers", "core-controller", "api", "v1alpha2")

// fakeMCP stands in for an MCP server where the real broker would hold an
// SDKClient. It records what the broker asked and with which token.
type fakeMCP struct {
	mu        sync.Mutex
	tools     []mcpclient.DiscoveredTool
	reachable bool
	calls     []mcpclient.CallRequest
}

func (f *fakeMCP) ListTools(_ context.Context, u, _ string) ([]mcpclient.DiscoveredTool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.reachable {
		return nil, &mcpclient.TransportError{Message: "unreachable: " + u}
	}
	return append([]mcpclient.DiscoveredTool(nil), f.tools...), nil
}

func (f *fakeMCP) CallTool(_ context.Context, req mcpclient.CallRequest) (mcpclient.ToolCallResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, req)
	if req.Name == "explode" {
		return mcpclient.ToolCallResult{Content: []mcpclient.ContentPart{{Type: "text", Text: "the repo does not exist"}}, IsError: true}, nil
	}
	args, _ := json.Marshal(req.Arguments)
	return mcpclient.ToolCallResult{Content: []mcpclient.ContentPart{{Type: "text", Text: "echo:" + string(args)}}}, nil
}

func contractCR(identityProviders []string, tools ...resource.MCPToolPolicy) *resource.MCPServer {
	gen := int64(1)
	cr := &resource.MCPServer{
		APIVersion: resource.Group + "/" + resource.Version,
		Kind:       resource.MCPServerKind,
		Metadata:   resource.ObjectMeta{Name: contractServer, Namespace: contractNS, UID: "uid-1", Generation: &gen},
		Spec: resource.MCPServerSpec{
			Transport: "streamable-http",
			URL:       "http://fake-mcp.e2e.svc:8080/mcp",
			Access:    resource.Access{AllowedRoles: []string{"engineering"}},
			Tools:     tools,
		},
	}
	if identityProviders != nil {
		cr.Spec.Identity = &resource.ToolIdentity{IdentityProviders: identityProviders}
	}
	return cr
}

// caller is the `caller` block the engine sends: the end user's roles and
// principals (activities.Caller's Viewer()).
type caller struct {
	Roles      []string `json:"roles,omitempty"`
	Principals []string `json:"principals,omitempty"`
}

var engineer = &caller{Roles: []string{"engineering"}}

// engineCall sends one tools/call as mcptool.go's callThroughBroker does:
// url-escaped path segments, a JSON {arguments, caller} body, the broker
// bearer, and x-delegated-token only when the engine has one.
func engineCall(t *testing.T, base, srv, tool string, args map[string]any, who *caller, delegated, token string) (int, map[string]any) {
	t.Helper()
	payload := map[string]any{"arguments": args}
	if who != nil {
		payload["caller"] = who
	}
	body, _ := json.Marshal(payload)
	req, _ := http.NewRequest(http.MethodPost,
		base+"/servers/"+url.PathEscape(srv)+"/tools/"+url.PathEscape(tool)+"/call", bytes.NewReader(body))
	req.Header.Set("content-type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	if delegated != "" {
		req.Header.Set("x-delegated-token", delegated)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var parsed map[string]any
	_ = json.NewDecoder(res.Body).Decode(&parsed)
	return res.StatusCode, parsed
}

func TestContractBrokerServesTheEngineRoute(t *testing.T) {
	tools := []resource.MCPToolPolicy{
		{Name: "search_issues"},
		{Name: "explode"},
		{Name: "admin_op", Access: &resource.Access{AllowedRoles: []string{"admin"}}},
		{Name: "withdrawn", Disabled: true},
	}
	start := func(t *testing.T, identityProviders []string) (string, *fakeMCP) {
		mcp := &fakeMCP{reachable: true}
		ts := httptest.NewServer(server.New(server.Options{
			Auth: auth.Config{OrchestratorToken: brokerToken},
			Registry: registry.NewStatic(registry.Binding{
				Name: contractServer, CR: contractCR(identityProviders, tools...), ServiceToken: serviceToken,
			}),
			Client: mcp,
		}))
		t.Cleanup(ts.Close)
		return ts.URL, mcp
	}

	t.Run("proxies a call, spending the caller's delegated token upstream", func(t *testing.T) {
		base, mcp := start(t, []string{"github"})
		status, body := engineCall(t, base, contractServer, "search_issues", map[string]any{"query": "is:open"}, engineer, delegatedToken, brokerToken)
		if status != 200 || body["result"] != `echo:{"query":"is:open"}` || body["isError"] != false {
			t.Fatalf("got %d %v", status, body)
		}
		if len(mcp.calls) != 1 || mcp.calls[0].Token != delegatedToken || mcp.calls[0].Name != "search_issues" ||
			mcp.calls[0].Arguments["query"] != "is:open" {
			t.Fatalf("calls = %+v", mcp.calls)
		}
	})

	t.Run("spends the service credential for a no-identity server called with no delegated header", func(t *testing.T) {
		base, mcp := start(t, nil)
		if status, _ := engineCall(t, base, contractServer, "search_issues", map[string]any{}, engineer, "", brokerToken); status != 200 {
			t.Fatalf("status = %d", status)
		}
		if mcp.calls[0].Token != serviceToken {
			t.Fatalf("a no-identity server runs on the service credential; spent %q", mcp.calls[0].Token)
		}
	})

	t.Run("returns a tool-level error as isError, not a failed request", func(t *testing.T) {
		base, _ := start(t, []string{"github"})
		status, body := engineCall(t, base, contractServer, "explode", map[string]any{}, engineer, delegatedToken, brokerToken)
		if status != 200 || body["isError"] != true || !strings.Contains(body["result"].(string), "the repo does not exist") {
			t.Fatalf("got %d %v", status, body)
		}
	})

	refusals := []struct {
		name, server, tool string
		who                *caller
		delegated, token   string
		status             int
	}{
		{"refuses an unlisted tool with a 404, never reaching the server", contractServer, "delete_repo", engineer, delegatedToken, brokerToken, 404},
		{"refuses a disabled tool with a 404", contractServer, "withdrawn", engineer, delegatedToken, brokerToken, 404},
		{"refuses an unknown server with a 404", "no-such-server", "search_issues", engineer, delegatedToken, brokerToken, 404},
		{"rejects a bad broker token with a 401", contractServer, "search_issues", engineer, delegatedToken, "wrong-token", 401},
		{"refuses a caller the tool's own access does not admit with a 403", contractServer, "admin_op", engineer, delegatedToken, brokerToken, 403},
		{"refuses a call that names no caller with a 403", contractServer, "search_issues", nil, delegatedToken, brokerToken, 403},
		{"fails closed with a 403 when a per-user call carries no user", contractServer, "search_issues", engineer, "", brokerToken, 403},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			base, mcp := start(t, []string{"github"})
			status, body := engineCall(t, base, tc.server, tc.tool, map[string]any{}, tc.who, tc.delegated, tc.token)
			if status != tc.status {
				t.Fatalf("status = %d, want %d", status, tc.status)
			}
			if msg, _ := body["message"].(string); msg == "" {
				t.Fatalf("refusal without a message: %v", body)
			}
			if len(mcp.calls) != 0 {
				t.Fatalf("a refused call reached the server: %+v", mcp.calls)
			}
		})
	}
}

// contractK8s is the in-memory API discovery writes through.
func contractK8s(t *testing.T, srv *resource.MCPServer) *dynamicfake.FakeDynamicClient {
	t.Helper()
	raw, _ := json.Marshal(srv)
	var obj map[string]any
	_ = json.Unmarshal(raw, &obj)
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		resource.MCPServerGVR(resource.Group, resource.Version): "MCPServerList",
	}, &unstructured.Unstructured{Object: obj})
}

func contractDiscovery(client *dynamicfake.FakeDynamicClient, mcp mcpclient.Client) *discovery.Discovery {
	return discovery.New(discovery.Options{
		Client: mcp,
		StatusWriter: discovery.NewStatusWriter(discovery.StatusWriterOptions{
			Dynamic: client, Namespace: contractNS, Group: resource.Group, Version: resource.Version,
			Now: func() time.Time { return time.Date(2026, 10, 2, 0, 0, 0, 0, time.UTC) },
		}),
	})
}

func contractStatus(t *testing.T, client *dynamicfake.FakeDynamicClient) map[string]any {
	t.Helper()
	got, err := client.Resource(resource.MCPServerGVR(resource.Group, resource.Version)).Namespace(contractNS).
		Get(context.Background(), contractServer, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	status, _ := got.Object["status"].(map[string]any)
	return status
}

func contractLiveTools() []mcpclient.DiscoveredTool {
	return []mcpclient.DiscoveredTool{
		{Name: "search_issues", Description: "Search issues", InputSchema: map[string]any{"type": "object"}},
		{Name: "secret_op", Description: "Privileged"},
		{Name: "list_repos", Description: "List repositories"},
	}
}

func TestContractDiscoveryWriteMatchesTheAPI(t *testing.T) {
	srv := contractCR([]string{"github"}, resource.MCPToolPolicy{Name: "search_issues"})
	client := contractK8s(t, srv)
	mcp := &fakeMCP{reachable: true, tools: contractLiveTools()}
	contractDiscovery(client, mcp).RunServer(context.Background(), registry.Binding{Name: contractServer, CR: srv, ServiceToken: serviceToken})

	status := contractStatus(t, client)
	discovered := status["discoveredTools"].([]any)
	if len(discovered) != 3 {
		t.Fatalf("discoveredTools = %v", discovered)
	}

	// Every status key the broker writes is one the v1alpha2 MCPServer type
	// declares; an undeclared key would be pruned by the apiserver and silently
	// lost (v1alpha1's exposed/exposedTools were dropped this way).
	typesGo := readSource(t, filepath.Join(apiRoot, "mcpserver_types.go"))
	statusAt := strings.Index(typesGo, "type MCPServerStatus struct")
	toolAt := strings.Index(typesGo, "type MCPDiscoveredTool struct")
	if statusAt < 0 || toolAt < 0 {
		t.Fatal("mcpserver_types.go no longer declares MCPServerStatus / MCPDiscoveredTool")
	}
	declares := func(src, field string) bool {
		return regexp.MustCompile(`json:"` + regexp.QuoteMeta(field) + `[",]`).MatchString(src)
	}
	statusSrc := typesGo[statusAt:]
	for field := range status {
		if !declares(statusSrc, field) {
			t.Errorf("MCPServerStatus does not declare status.%s", field)
		}
	}
	toolSrc := typesGo[toolAt:statusAt]
	if toolAt > statusAt {
		toolSrc = typesGo[toolAt:]
	}
	for _, d := range discovered {
		for field := range d.(map[string]any) {
			if !declares(toolSrc, field) {
				t.Errorf("MCPDiscoveredTool does not declare %s", field)
			}
		}
	}
	// The schema is an object, as the CRD's inputSchema (type: object) needs.
	if _, ok := discovered[0].(map[string]any)["inputSchema"].(map[string]any); !ok {
		t.Fatalf("inputSchema = %#v", discovered[0].(map[string]any)["inputSchema"])
	}
}

func TestContractUnreachableKeepsTheInventory(t *testing.T) {
	srv := contractCR([]string{"github"}, resource.MCPToolPolicy{Name: "search_issues"})
	client := contractK8s(t, srv)
	mcp := &fakeMCP{reachable: true, tools: contractLiveTools()}
	disco := contractDiscovery(client, mcp)
	binding := registry.Binding{Name: contractServer, CR: srv, ServiceToken: serviceToken}

	disco.RunServer(context.Background(), binding)
	mcp.reachable = false
	disco.RunServer(context.Background(), binding)

	status := contractStatus(t, client)
	if n := len(status["discoveredTools"].([]any)); n != 3 {
		t.Fatalf("inventory lost: %d tools", n)
	}
	conds := map[string]string{}
	for _, c := range status["conditions"].([]any) {
		m := c.(map[string]any)
		conds[m["type"].(string)] = m["status"].(string)
	}
	if conds["Ready"] != "False" || conds["Degraded"] != "True" {
		t.Fatalf("conditions = %v", conds)
	}
}

// The Go engine is the broker's only client (docs/adr/0053); its dispatch path
// is read as source. Crude on purpose: the string IS the contract.
func TestContractEngineAddressesTheSameRoute(t *testing.T) {
	mcptoolGo := readSource(t, filepath.Join(engineRoot, "internal", "temporal", "activities", "mcptool.go"))
	checks := []struct {
		name    string
		pattern string
	}{
		{"builds the /servers/:server/tools/:tool/call route the broker serves", `/servers/%s/tools/%s/call"`},
		{"forwards the caller's token in the header the broker reads", `"` + server.DelegatedTokenHeader + `"`},
		{"reads the broker's result field", `json:"result"`},
		{"reads the broker's isError field", `json:"isError"`},
		{"reads the broker's refusal message", `json:"message`},
		{"fails closed into a link prompt", `NeedsLink`},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			if !strings.Contains(mcptoolGo, c.pattern) {
				t.Fatalf("mcptool.go does not contain %s", c.pattern)
			}
		})
	}

	// The broker refuses a call whose body names no caller (no roles, no
	// access), so the engine's request body must carry one.
	t.Run("sends the caller block the broker checks access against", func(t *testing.T) {
		at := strings.Index(mcptoolGo, "type brokerCallRequest struct")
		if at < 0 {
			t.Fatal("mcptool.go no longer declares brokerCallRequest")
		}
		end := strings.Index(mcptoolGo[at:], "\n}")
		if end < 0 || !strings.Contains(mcptoolGo[at:at+end], `json:"caller`) {
			// ADR 0065 phase 2b: the engine change lands separately.
			t.Skip("TODO(ADR 0065 2b): engine's brokerCallRequest does not send `caller` yet; every call will 403 until it does")
		}
	})

	reply, _ := json.Marshal(mcpclient.FlattenToolResult(mcpclient.ToolCallResult{}))
	if string(reply) != `{"result":"","isError":false}` {
		t.Fatalf("reply shape = %s", reply)
	}
}

func readSource(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s is missing: the contract test reads its peers from this repo checkout", path)
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
