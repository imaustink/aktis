package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/mcpclient"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/registry"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/resource"
)

const (
	testNS      = "ns"
	testGroup   = resource.Group
	testVersion = resource.Version
)

func ptr[T any](v T) *T { return &v }

// fakeK8s is the in-memory API the status writer goes through, with the
// MCPServers seeded so their status subresource can be patched.
type fakeK8s struct {
	t      *testing.T
	client *dynamicfake.FakeDynamicClient
}

func toUnstructured(v any) (*unstructured.Unstructured, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	// Decoded as the API client does, so integers (metadata.generation)
	// stay int64 rather than float64.
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON(raw); err != nil {
		return nil, err
	}
	return u, nil
}

func newFakeK8s(t *testing.T, servers ...*resource.MCPServer) *fakeK8s {
	t.Helper()
	var objs []runtime.Object
	for _, s := range servers {
		u, err := toUnstructured(s)
		if err != nil {
			t.Fatal(err)
		}
		u.SetNamespace(testNS)
		objs = append(objs, u)
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		resource.MCPServerGVR(testGroup, testVersion): "MCPServerList",
	}, objs...)
	return &fakeK8s{t: t, client: client}
}

// seedConditions writes conditions onto a server's status as another writer
// (core-controller) would.
func (f *fakeK8s) seedConditions(server string, conds ...resource.Condition) {
	f.t.Helper()
	body, _ := json.Marshal(map[string]any{"status": map[string]any{"conditions": conds}})
	if _, err := f.client.Resource(resource.MCPServerGVR(testGroup, testVersion)).Namespace(testNS).
		Patch(context.Background(), server, "application/merge-patch+json", body, metav1.PatchOptions{}, "status"); err != nil {
		f.t.Fatal(err)
	}
}

type testStatus struct {
	DiscoveredTools []struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"inputSchema"`
	} `json:"discoveredTools"`
	ObservedGeneration *int64               `json:"observedGeneration"`
	Conditions         []resource.Condition `json:"conditions"`
}

func (s testStatus) condition(kind string) resource.Condition {
	for _, c := range s.Conditions {
		if c.Type == kind {
			return c
		}
	}
	return resource.Condition{}
}

func (f *fakeK8s) status(server string) (testStatus, map[string]any) {
	f.t.Helper()
	u, err := f.client.Resource(resource.MCPServerGVR(testGroup, testVersion)).Namespace(testNS).Get(context.Background(), server, metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	raw, _ := json.Marshal(u.Object["status"])
	var s testStatus
	_ = json.Unmarshal(raw, &s)
	rawMap, _ := u.Object["status"].(map[string]any)
	return s, rawMap
}

// fakeClient returns a fixed inventory, or fails to simulate unreachable.
type fakeClient struct {
	tools func(url string) ([]mcpclient.DiscoveredTool, error)
}

func (c fakeClient) ListTools(_ context.Context, url, _ string) ([]mcpclient.DiscoveredTool, error) {
	return c.tools(url)
}

func (fakeClient) CallTool(context.Context, mcpclient.CallRequest) (mcpclient.ToolCallResult, error) {
	return mcpclient.ToolCallResult{}, errors.New("not used in discovery tests")
}

func listing(tools []mcpclient.DiscoveredTool) fakeClient {
	return fakeClient{func(string) ([]mcpclient.DiscoveredTool, error) { return tools, nil }}
}

func unreachable(message string) fakeClient {
	return fakeClient{func(string) ([]mcpclient.DiscoveredTool, error) {
		return nil, &mcpclient.TransportError{Message: message}
	}}
}

func makeServer(tools ...resource.MCPToolPolicy) *resource.MCPServer {
	return &resource.MCPServer{
		APIVersion: "core.aktis.ai/v1alpha2",
		Kind:       "MCPServer",
		Metadata:   resource.ObjectMeta{Name: "github-mcp", UID: "srv-uid", Generation: ptr(int64(3))},
		Spec: resource.MCPServerSpec{
			Transport: "streamable-http",
			URL:       "https://mcp.example/",
			Access:    resource.Access{AllowedRoles: []string{"eng"}},
			Tools:     tools,
		},
	}
}

func discoveryWith(k *fakeK8s, client mcpclient.Client, now time.Time) *Discovery {
	return New(Options{
		Client: client,
		StatusWriter: NewStatusWriter(StatusWriterOptions{
			Dynamic: k.client, Namespace: testNS, Group: testGroup, Version: testVersion,
			Now: func() time.Time { return now },
		}),
	})
}

func bind(cr *resource.MCPServer) registry.Binding {
	return registry.Binding{Name: cr.Metadata.Name, CR: cr, ServiceToken: "svc"}
}

var liveTools = []mcpclient.DiscoveredTool{
	{
		Name:        "search_issues",
		Description: "Search issues",
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"q": map[string]any{"type": "string"}}},
	},
	{Name: "get_pull_request", Description: "Get a PR"},
}

var (
	ctx = context.Background()
	t0  = time.Date(2026, 10, 2, 0, 0, 0, 0, time.UTC)
	t1  = t0.Add(time.Hour)
)

func TestDiscoveryWritesTheInventory(t *testing.T) {
	server := makeServer(resource.MCPToolPolicy{Name: "search_issues"})
	k := newFakeK8s(t, server)
	discoveryWith(k, listing(liveTools), t0).RunServer(ctx, bind(server))

	status, raw := k.status("github-mcp")
	var names []string
	for _, d := range status.DiscoveredTools {
		names = append(names, d.Name)
	}
	// The full inventory, in server order, exposed or not: a report.
	if strings.Join(names, ",") != "search_issues,get_pull_request" {
		t.Fatalf("names = %v", names)
	}
	if status.DiscoveredTools[0].Description != "Search issues" ||
		string(status.DiscoveredTools[0].InputSchema) != `{"properties":{"q":{"type":"string"}},"type":"object"}` {
		t.Fatalf("discovered[0] = %+v", status.DiscoveredTools[0])
	}
	if status.DiscoveredTools[1].InputSchema != nil {
		t.Fatalf("a tool with no schema got %s", status.DiscoveredTools[1].InputSchema)
	}
	// The schema is stored as an object, as the v1alpha2 CRD requires.
	first := raw["discoveredTools"].([]any)[0].(map[string]any)
	if _, ok := first["inputSchema"].(map[string]any); !ok {
		t.Fatalf("inputSchema stored as %T", first["inputSchema"])
	}
	// No v1alpha1 leftovers the v1alpha2 schema would prune.
	if _, ok := raw["exposedTools"]; ok {
		t.Fatal("exposedTools written")
	}
	if _, ok := first["exposed"]; ok {
		t.Fatal("exposed written")
	}
	if status.ObservedGeneration == nil || *status.ObservedGeneration != 3 {
		t.Fatalf("observedGeneration = %v", status.ObservedGeneration)
	}
	wantReady := resource.Condition{
		Type: "Ready", Status: "True", Reason: "DiscoverySucceeded", Message: "Listed 2 tools from the server; 1 exposed",
		LastTransitionTime: "2026-10-02T00:00:00.000Z", ObservedGeneration: ptr(int64(3)),
	}
	wantDegraded := resource.Condition{
		Type: "Degraded", Status: "False", Reason: "AllListedToolsDiscovered", Message: "Every tool listed in spec.tools is advertised",
		LastTransitionTime: "2026-10-02T00:00:00.000Z", ObservedGeneration: ptr(int64(3)),
	}
	if !reflect.DeepEqual(status.Conditions, []resource.Condition{wantReady, wantDegraded}) {
		t.Fatalf("conditions = %+v", status.Conditions)
	}
}

func TestDiscoveryCountsExposure(t *testing.T) {
	cases := []struct {
		name    string
		server  *resource.MCPServer
		message string
	}{
		{"default-deny exposes nothing unlisted", makeServer(), "Listed 2 tools from the server; 0 exposed"},
		{"a disabled entry is not exposed", makeServer(resource.MCPToolPolicy{Name: "search_issues", Disabled: true}),
			"Listed 2 tools from the server; 0 exposed"},
		{"exposeUnlistedTools exposes the rest", func() *resource.MCPServer {
			s := makeServer(resource.MCPToolPolicy{Name: "search_issues", Disabled: true})
			s.Spec.ExposeUnlistedTools = true
			return s
		}(), "Listed 2 tools from the server; 1 exposed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			k := newFakeK8s(t, tc.server)
			discoveryWith(k, listing(liveTools), t0).RunServer(ctx, bind(tc.server))
			status, _ := k.status("github-mcp")
			if got := status.condition("Ready").Message; got != tc.message {
				t.Fatalf("message = %q", got)
			}
			if len(status.DiscoveredTools) != 2 {
				t.Fatalf("discoveredTools = %+v", status.DiscoveredTools)
			}
		})
	}
}

func TestDiscoveryDegradedWhenAListedToolIsMissing(t *testing.T) {
	server := makeServer(
		resource.MCPToolPolicy{Name: "search_issues"},
		resource.MCPToolPolicy{Name: "no_such_tool"},
		resource.MCPToolPolicy{Name: "also_gone", Disabled: true},
	)
	k := newFakeK8s(t, server)
	discoveryWith(k, listing(liveTools), t0).RunServer(ctx, bind(server))
	status, _ := k.status("github-mcp")
	if c := status.condition("Ready"); c.Status != "True" {
		t.Fatalf("Ready = %+v", c)
	}
	// A disabled entry that is missing is not a problem; an enabled one is.
	c := status.condition("Degraded")
	if c.Status != "True" || c.Reason != "ListedToolsMissing" ||
		c.Message != "Listed in spec.tools but not advertised by the server: no_such_tool" {
		t.Fatalf("Degraded = %+v", c)
	}
}

func TestDiscoveryKeepsOtherWritersConditions(t *testing.T) {
	server := makeServer(resource.MCPToolPolicy{Name: "search_issues"})
	k := newFakeK8s(t, server)
	accepted := resource.Condition{Type: "Accepted", Status: "True", Reason: "Valid", Message: "ok",
		LastTransitionTime: "2026-01-01T00:00:00.000Z", ObservedGeneration: ptr(int64(3))}
	k.seedConditions("github-mcp", accepted)

	discoveryWith(k, listing(liveTools), t0).RunServer(ctx, bind(server))
	status, _ := k.status("github-mcp")
	if got := status.condition("Accepted"); !reflect.DeepEqual(got, accepted) {
		t.Fatalf("Accepted = %+v", got)
	}
	if len(status.Conditions) != 3 {
		t.Fatalf("conditions = %+v", status.Conditions)
	}

	// A second pass with the same outcome keeps lastTransitionTime; a changed
	// outcome moves it.
	discoveryWith(k, listing(liveTools), t1).RunServer(ctx, bind(server))
	status, _ = k.status("github-mcp")
	if got := status.condition("Ready").LastTransitionTime; got != "2026-10-02T00:00:00.000Z" {
		t.Fatalf("unchanged Ready moved to %s", got)
	}
	discoveryWith(k, unreachable("down"), t1).RunServer(ctx, bind(server))
	status, _ = k.status("github-mcp")
	if got := status.condition("Ready"); got.Status != "False" || got.LastTransitionTime != "2026-10-02T01:00:00.000Z" {
		t.Fatalf("Ready = %+v", got)
	}
	if got := status.condition("Accepted"); !reflect.DeepEqual(got, accepted) {
		t.Fatalf("Accepted after failure = %+v", got)
	}
}

func TestDiscoveryUnreachable(t *testing.T) {
	t.Run("records Ready=False, Degraded=True and keeps the last inventory", func(t *testing.T) {
		server := makeServer(resource.MCPToolPolicy{Name: "search_issues"})
		k := newFakeK8s(t, server)
		discoveryWith(k, listing(liveTools), t0).RunServer(ctx, bind(server))

		var reported []string
		d := discoveryWith(k, unreachable("connection refused"), t0)
		d.opts.OnError = func(s string, _ error) { reported = append(reported, s) }
		d.RunServer(ctx, bind(server))

		status, _ := k.status("github-mcp")
		c := status.condition("Ready")
		if c.Status != "False" || c.Reason != "DiscoveryFailed" || c.Message != "connection refused" {
			t.Fatalf("Ready = %+v", c)
		}
		if c := status.condition("Degraded"); c.Status != "True" || c.Reason != "DiscoveryFailed" {
			t.Fatalf("Degraded = %+v", c)
		}
		if len(status.DiscoveredTools) != 2 {
			t.Fatalf("discoveredTools = %+v", status.DiscoveredTools)
		}
		if !reflect.DeepEqual(reported, []string{"github-mcp"}) {
			t.Fatalf("reported = %v", reported)
		}
	})

	t.Run("prefixes a non-transport failure", func(t *testing.T) {
		server := makeServer()
		k := newFakeK8s(t, server)
		client := fakeClient{func(string) ([]mcpclient.DiscoveredTool, error) { return nil, errors.New("weird") }}
		discoveryWith(k, client, t0).RunServer(ctx, bind(server))
		status, _ := k.status("github-mcp")
		if got := status.condition("Ready").Message; got != "discovery failed: weird" {
			t.Fatalf("message = %q", got)
		}
	})

	t.Run("RunAll continues past a failing server", func(t *testing.T) {
		good := makeServer()
		bad := makeServer()
		bad.Metadata.Name = "bad-mcp"
		bad.Spec.URL = "https://bad.example/"
		k := newFakeK8s(t, good, bad)
		client := fakeClient{func(url string) ([]mcpclient.DiscoveredTool, error) {
			if url == "https://bad.example/" {
				return nil, &mcpclient.TransportError{Message: "down"}
			}
			return liveTools, nil
		}}
		discoveryWith(k, client, t0).RunAll(ctx, []registry.Binding{bind(bad), bind(good)})
		if s, _ := k.status("bad-mcp"); s.condition("Ready").Status != "False" {
			t.Fatalf("bad = %+v", s.Conditions)
		}
		if s, _ := k.status("github-mcp"); s.condition("Ready").Status != "True" {
			t.Fatalf("good = %+v", s.Conditions)
		}
	})
}

func TestDiscoverySkipsDuplicateAndNamelessTools(t *testing.T) {
	server := makeServer()
	k := newFakeK8s(t, server)
	tools := []mcpclient.DiscoveredTool{{Name: "a"}, {Name: ""}, {Name: "a", Description: "dup"}}
	discoveryWith(k, listing(tools), t0).RunServer(ctx, bind(server))
	status, _ := k.status("github-mcp")
	if len(status.DiscoveredTools) != 1 || status.DiscoveredTools[0].Description != "" {
		t.Fatalf("discoveredTools = %+v", status.DiscoveredTools)
	}
}

// A pass from an older snapshot (the periodic sweep, started before an edit)
// leaves the newer generation's status alone; a pass for the live generation
// writes it.
func TestDiscoveryDoesNotOverwriteANewerGeneration(t *testing.T) {
	live := makeServer(resource.MCPToolPolicy{Name: "search_issues"})
	live.Metadata.Generation = ptr(int64(4))
	k := newFakeK8s(t, live)

	stale := makeServer(resource.MCPToolPolicy{Name: "missing"})
	discoveryWith(k, listing(liveTools), t0).RunServer(ctx, bind(stale))
	if status, _ := k.status("github-mcp"); status.ObservedGeneration != nil || len(status.Conditions) != 0 || len(status.DiscoveredTools) != 0 {
		t.Fatalf("a generation-3 pass wrote over generation 4: %+v", status)
	}

	discoveryWith(k, listing(liveTools), t0).RunServer(ctx, bind(live))
	status, _ := k.status("github-mcp")
	if status.ObservedGeneration == nil || *status.ObservedGeneration != 4 {
		t.Fatalf("observedGeneration = %v", status.ObservedGeneration)
	}
}

func TestStatusWriteFailureIsReported(t *testing.T) {
	k := newFakeK8s(t)
	var failed []string
	w := NewStatusWriter(StatusWriterOptions{
		Dynamic: k.client, Namespace: testNS, Group: testGroup, Version: testVersion,
		OnError: func(s string, _ error) { failed = append(failed, s) },
	})
	ghost := makeServer()
	ghost.Metadata.Name = "ghost"
	w.RecordFailed(ctx, ghost, "x")
	if !reflect.DeepEqual(failed, []string{"ghost"}) {
		t.Fatalf("failed = %v", failed)
	}
}

func TestSerializeSchema(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want string
	}{
		{"nil stays absent", nil, ""},
		{"object", map[string]any{"type": "object"}, `{"type":"object"}`},
		{"does not HTML-escape", map[string]any{"description": "a<b & c>d"}, `{"description":"a<b & c>d"}`},
		{"unserializable is dropped", map[string]any{"bad": func() {}}, ""},
		{"a non-object is dropped", []any{1}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := string(serializeSchema(tc.in)); got != tc.want {
				t.Fatalf("serializeSchema = %q, want %q", got, tc.want)
			}
		})
	}
}
