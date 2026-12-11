package catalog

import (
	"context"
	"encoding/base64"
	"fmt"
	"log"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

// agentSink is where assembled agent descriptors go (the Indexer).
type agentSink interface {
	UpsertAgent(ctx context.Context, agent AgentDescriptor) error
	DeleteAgent(ctx context.Context, id string) error
}

// agentAssembler joins Agents with their serving AgentRevisions (docs/adr/0065
// §2). An Agent is indexed from status.servingRevision, and only while that
// revision exists, belongs to it and is Ready: an Agent with nothing to serve
// is neither offered nor launchable. Either object changing re-assembles it.
type agentAssembler struct {
	sink agentSink

	mu        sync.Mutex
	agents    map[string]*unstructured.Unstructured
	revisions map[string]*unstructured.Unstructured
	// indexed is the revision each indexed agent was read from.
	indexed map[string]string
}

func newAgentAssembler(sink agentSink) *agentAssembler {
	return &agentAssembler{
		sink:      sink,
		agents:    map[string]*unstructured.Unstructured{},
		revisions: map[string]*unstructured.Unstructured{},
		indexed:   map[string]string{},
	}
}

func (a *agentAssembler) upsertAgent(ctx context.Context, obj *unstructured.Unstructured) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.agents[obj.GetName()] = obj
	return a.sync(ctx, obj.GetName())
}

func (a *agentAssembler) deleteAgent(ctx context.Context, name string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.agents, name)
	delete(a.indexed, name)
	return a.sink.DeleteAgent(ctx, name)
}

func (a *agentAssembler) upsertRevision(ctx context.Context, obj *unstructured.Unstructured) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.revisions[obj.GetName()] = obj
	owner, _, _ := unstructured.NestedString(obj.Object, "spec", "agent", "name")
	if agent := a.agents[owner]; agent != nil && ServingRevision(agent) == obj.GetName() {
		return a.sync(ctx, owner)
	}
	return nil
}

func (a *agentAssembler) deleteRevision(ctx context.Context, name string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.revisions, name)
	var errs []error
	for agentName, agent := range a.agents {
		if ServingRevision(agent) == name {
			if err := a.sync(ctx, agentName); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// sync indexes or withdraws one agent. Called with mu held.
func (a *agentAssembler) sync(ctx context.Context, name string) error {
	agent := a.agents[name]
	serving := ""
	if agent != nil {
		serving = ServingRevision(agent)
	}
	rev := a.revisions[serving]
	if agent == nil || serving == "" || rev == nil {
		return a.withdraw(ctx, name, "no serving revision")
	}
	d, err := DecodeAgentRevision(agent, rev)
	if err != nil {
		if werr := a.withdraw(ctx, name, err.Error()); werr != nil {
			return werr
		}
		return permanent(err)
	}
	if err := a.sink.UpsertAgent(ctx, d); err != nil {
		return err
	}
	a.indexed[name] = serving
	return nil
}

// withdraw deletes the agent's record even when this process never indexed
// it: a record left by an earlier process (before a restart, or before the
// revision stopped being Ready) must not stay offered. Delete is idempotent.
func (a *agentAssembler) withdraw(ctx context.Context, name, why string) error {
	if _, ok := a.indexed[name]; ok {
		log.Printf("agent %s withdrawn from the catalog: %s", name, why)
	}
	delete(a.indexed, name)
	return a.sink.DeleteAgent(ctx, name)
}

// toolSink is where an MCPServer's tool descriptors go (the Indexer).
type toolSink interface {
	UpsertTool(ctx context.Context, tool ToolDescriptor) error
	DeleteTool(ctx context.Context, id string) error
}

// mcpServerIndex keeps each MCPServer's exposed tools in the catalog, one
// descriptor per tool (MCPTool is gone, docs/adr/0065), and withdraws a tool
// the server stops exposing.
type mcpServerIndex struct {
	sink toolSink

	mu       sync.Mutex
	byServer map[string][]string
}

func newMCPServerIndex(sink toolSink) *mcpServerIndex {
	return &mcpServerIndex{sink: sink, byServer: map[string][]string{}}
}

func (m *mcpServerIndex) upsert(ctx context.Context, obj *unstructured.Unstructured) error {
	tools, err := DecodeMCPServer(obj)
	if err != nil {
		return permanent(err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	keep := map[string]bool{}
	for _, t := range tools {
		if err := m.sink.UpsertTool(ctx, t); err != nil {
			return err
		}
		keep[t.ID] = true
	}
	for _, id := range m.byServer[obj.GetName()] {
		if !keep[id] {
			if err := m.sink.DeleteTool(ctx, id); err != nil {
				return err
			}
		}
	}
	ids := make([]string, 0, len(tools))
	for _, t := range tools {
		ids = append(ids, t.ID)
	}
	m.byServer[obj.GetName()] = ids
	return nil
}

func (m *mcpServerIndex) delete(ctx context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range m.byServer[name] {
		if err := m.sink.DeleteTool(ctx, id); err != nil {
			return err
		}
	}
	delete(m.byServer, name)
	return nil
}

var configMapGVR = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

// configMapReader reads a Skill's markdownFrom key with a get per Skill
// event: rare, and a get always sees the current value.
func configMapReader(ctx context.Context, client dynamic.Interface, namespace string) ConfigMapReader {
	return func(name, key string) (string, error) {
		cm, err := client.Resource(configMapGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return "", err
		}
		if v, ok, _ := unstructured.NestedString(cm.Object, "data", key); ok {
			return v, nil
		}
		if v, ok, _ := unstructured.NestedString(cm.Object, "binaryData", key); ok {
			raw, err := base64.StdEncoding.DecodeString(v)
			if err != nil {
				return "", err
			}
			return string(raw), nil
		}
		return "", fmt.Errorf("ConfigMap %s has no key %q", name, key)
	}
}
