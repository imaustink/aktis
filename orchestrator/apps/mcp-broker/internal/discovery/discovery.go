// Package discovery is the controller half of the broker (ADR 0045 §3, §4,
// ADR 0065).
//
// For each MCPServer — on load, on change, and on a periodic resync — it opens
// an MCP client under the server's DISCOVERY credential, lists the server's
// tools, and writes the inventory to `status.discoveredTools` with Ready and
// Degraded conditions. That is all it writes: the inventory is a REPORT, not a
// grant. What may be called is the operator's `spec.tools[]` policy, which the
// agent controller reads (with this inventory) when it compiles a revision,
// and which the broker re-checks on every call (package server).
//
// One bad server must never stop the others: every per-server failure is
// caught, recorded as Ready=False / Degraded=True, and left behind. A server
// the broker could not reach keeps its last known inventory: unreachable is
// "we do not know", not "nothing exists".
package discovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/mcpclient"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/registry"
	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/resource"
)

// Options configures a Discovery.
type Options struct {
	Client       mcpclient.Client
	StatusWriter *StatusWriter
	OnError      func(server string, err error)
}

// Discovery runs discovery passes. Passes for one server are serialized (a
// watch event and the periodic resync can otherwise race on the same status);
// passes for different servers are independent.
type Discovery struct {
	opts  Options
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func New(opts Options) *Discovery {
	return &Discovery{opts: opts, locks: map[string]*sync.Mutex{}}
}

// RunAll runs discovery for every bound server, never failing for any one of
// them.
func (d *Discovery) RunAll(ctx context.Context, bindings []registry.Binding) {
	for _, binding := range bindings {
		if ctx.Err() != nil {
			return
		}
		d.RunServer(ctx, binding)
	}
}

// RunServer runs one discovery pass for one server.
func (d *Discovery) RunServer(ctx context.Context, binding registry.Binding) {
	lock := d.lockFor(binding.Name)
	lock.Lock()
	defer lock.Unlock()

	server := binding.CR
	name := server.Metadata.Name

	tools, err := d.opts.Client.ListTools(ctx, server.Spec.URL, binding.ServiceToken)
	if err != nil {
		message := "discovery failed: " + err.Error()
		var transport *mcpclient.TransportError
		if errors.As(err, &transport) {
			message = transport.Message
		}
		d.opts.StatusWriter.RecordFailed(ctx, server, message)
		d.report(name, err)
		return
	}

	policy := resource.PolicyOf(server)
	discovered := make([]resource.MCPDiscoveredTool, 0, len(tools))
	advertised := map[string]bool{}
	exposed := 0
	for _, tool := range tools {
		if tool.Name == "" || advertised[tool.Name] {
			// status.discoveredTools is a map keyed by name: a duplicate would
			// make the whole status write invalid.
			continue
		}
		advertised[tool.Name] = true
		item := resource.MCPDiscoveredTool{
			Name:        tool.Name,
			Description: tool.Description,
			InputSchema: serializeSchema(tool.InputSchema),
		}
		discovered = append(discovered, item)
		if _, ok := policy.Lookup(tool.Name); ok {
			exposed++
		}
	}

	// A listed (enabled) tool the server does not advertise can't be bound or
	// called; the server still works, so it is Degraded, not un-Ready.
	var missing []string
	for _, listed := range policy.ListedEnabled() {
		if !advertised[listed] {
			missing = append(missing, listed)
		}
	}
	summary := fmt.Sprintf("Listed %d tools from the server; %d exposed", len(discovered), exposed)
	d.opts.StatusWriter.RecordDiscovered(ctx, server, discovered, summary, missing)
}

// serializeSchema returns a tool's input schema as the raw JSON object the CRD
// stores (verbatim, so an operator sees what the server advertised).
//
// nil stays nil (the field is optional), and so does anything that is not a
// JSON object or cannot be serialized: a broken schema must not fail the whole
// server's discovery, and a non-object would fail the status write.
func serializeSchema(schema any) json.RawMessage {
	if schema == nil {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(schema); err != nil {
		return nil
	}
	out := bytes.TrimRight(buf.Bytes(), "\n")
	if !strings.HasPrefix(string(out), "{") {
		return nil
	}
	return json.RawMessage(out)
}

func (d *Discovery) lockFor(name string) *sync.Mutex {
	d.mu.Lock()
	defer d.mu.Unlock()
	lock, ok := d.locks[name]
	if !ok {
		lock = &sync.Mutex{}
		d.locks[name] = lock
	}
	return lock
}

func (d *Discovery) report(server string, err error) {
	if d.opts.OnError != nil {
		d.opts.OnError(server, err)
	}
}
