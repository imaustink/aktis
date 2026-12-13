package discovery

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/aktisai/orchestrator/apps/mcp-broker/internal/resource"
)

// Condition types the broker owns on an MCPServer. Accepted belongs to
// core-controller and is never touched here.
const (
	ConditionReady    = "Ready"
	ConditionDegraded = "Degraded"
)

// conflictRetries bounds how often a status write re-reads and retries when
// another writer (core-controller's Accepted) changed the status meanwhile.
const conflictRetries = 3

// StatusWriterOptions configures a StatusWriter.
type StatusWriterOptions struct {
	Dynamic   dynamic.Interface
	Namespace string
	Group     string
	Version   string
	// Now defaults to time.Now.
	Now     func() time.Time
	OnError func(server string, err error)
}

// StatusWriter publishes discovery results back onto an MCPServer's status
// (ADR 0045 §4, ADR 0065).
//
// `discoveredTools` is the full inventory the server advertised: a REPORT,
// not a grant. A successful pass sets Ready=True, and Degraded=True only when
// a tool listed in spec.tools is not advertised. A server the broker could not
// reach or list gets Ready=False and Degraded=True with the reason, and NO
// change to discoveredTools, so the last known inventory survives a blip.
//
// The status has two writers (core-controller sets Accepted), so the
// conditions are MERGED by type rather than replaced: each write reads the
// current status, replaces only Ready and Degraded (keeping
// lastTransitionTime when a condition's status did not change), and patches
// with the read resourceVersion so a concurrent write conflicts and is
// retried instead of being clobbered.
//
// A failure to write status is REPORTED, never fatal.
type StatusWriter struct {
	opts StatusWriterOptions
}

func NewStatusWriter(opts StatusWriterOptions) *StatusWriter { return &StatusWriter{opts: opts} }

// RecordDiscovered records a successful discovery. missing lists tools named
// in spec.tools that the server did not advertise.
func (w *StatusWriter) RecordDiscovered(ctx context.Context, server *resource.MCPServer, discovered []resource.MCPDiscoveredTool, summary string, missing []string) {
	if discovered == nil {
		discovered = []resource.MCPDiscoveredTool{}
	}
	degraded := w.condition(server, ConditionDegraded, "False", "AllListedToolsDiscovered", "Every tool listed in spec.tools is advertised")
	if len(missing) > 0 {
		degraded = w.condition(server, ConditionDegraded, "True", "ListedToolsMissing",
			"Listed in spec.tools but not advertised by the server: "+strings.Join(missing, ", "))
	}
	w.write(ctx, server, &discovered, []resource.Condition{
		w.condition(server, ConditionReady, "True", "DiscoverySucceeded", summary),
		degraded,
	})
}

// RecordFailed records a server the broker could not reach or list.
func (w *StatusWriter) RecordFailed(ctx context.Context, server *resource.MCPServer, message string) {
	w.write(ctx, server, nil, []resource.Condition{
		w.condition(server, ConditionReady, "False", "DiscoveryFailed", message),
		w.condition(server, ConditionDegraded, "True", "DiscoveryFailed", message),
	})
}

func (w *StatusWriter) condition(server *resource.MCPServer, kind, status, reason, message string) resource.Condition {
	now := time.Now
	if w.opts.Now != nil {
		now = w.opts.Now
	}
	return resource.Condition{
		Type:               kind,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: FormatTime(now()),
		ObservedGeneration: server.Metadata.Generation,
	}
}

// FormatTime renders t as an RFC 3339 UTC timestamp with milliseconds.
func FormatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

func (w *StatusWriter) client() dynamic.ResourceInterface {
	return w.opts.Dynamic.Resource(resource.MCPServerGVR(w.opts.Group, w.opts.Version)).Namespace(w.opts.Namespace)
}

// write merges conds into the live status (and replaces discoveredTools when
// discovered is non-nil), retrying on a resourceVersion conflict.
func (w *StatusWriter) write(ctx context.Context, server *resource.MCPServer, discovered *[]resource.MCPDiscoveredTool, conds []resource.Condition) {
	var err error
	for attempt := 0; attempt < conflictRetries; attempt++ {
		err = w.writeOnce(ctx, server, discovered, conds)
		if err == nil || !apierrors.IsConflict(err) {
			break
		}
	}
	if err != nil && w.opts.OnError != nil {
		w.opts.OnError(server.Metadata.Name, err)
	}
}

func (w *StatusWriter) writeOnce(ctx context.Context, server *resource.MCPServer, discovered *[]resource.MCPDiscoveredTool, conds []resource.Condition) error {
	live, err := w.client().Get(ctx, server.Metadata.Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	// A pass from an older snapshot (the periodic sweep, say, started before
	// an edit) must not overwrite the status of the newer spec: the pass for
	// that generation owns it. The resourceVersion precondition below can't
	// tell, because it is read from the live object.
	if gen := server.Metadata.Generation; gen != nil && live.GetGeneration() > *gen {
		return nil
	}
	merged, err := mergeConditions(live, conds)
	if err != nil {
		return err
	}
	status := map[string]any{"conditions": merged}
	if gen := server.Metadata.Generation; gen != nil {
		status["observedGeneration"] = *gen
	}
	if discovered != nil {
		status["discoveredTools"] = *discovered
	}
	metadata := map[string]any{}
	if rv := live.GetResourceVersion(); rv != "" {
		metadata["resourceVersion"] = rv
	}
	body, err := json.Marshal(map[string]any{"metadata": metadata, "status": status})
	if err != nil {
		return err
	}
	_, err = w.client().Patch(ctx, server.Metadata.Name, types.MergePatchType, body, metav1.PatchOptions{}, "status")
	return err
}

// mergeConditions returns the live conditions with each of updates replacing
// the one of its type (appended when absent). A condition whose status is
// unchanged keeps its lastTransitionTime, as metav1 conditions require.
// Conditions of other types (Accepted) pass through untouched.
func mergeConditions(live *unstructured.Unstructured, updates []resource.Condition) ([]resource.Condition, error) {
	raw, _, err := unstructured.NestedSlice(live.Object, "status", "conditions")
	if err != nil {
		return nil, fmt.Errorf("read status.conditions: %w", err)
	}
	var existing []resource.Condition
	if len(raw) > 0 {
		buf, err := json.Marshal(raw)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(buf, &existing); err != nil {
			return nil, fmt.Errorf("decode status.conditions: %w", err)
		}
	}
	out := make([]resource.Condition, 0, len(existing)+len(updates))
	replaced := map[string]bool{}
	for _, c := range existing {
		next := c
		for _, u := range updates {
			if u.Type != c.Type {
				continue
			}
			if u.Status == c.Status && c.LastTransitionTime != "" {
				u.LastTransitionTime = c.LastTransitionTime
			}
			next = u
			replaced[u.Type] = true
		}
		out = append(out, next)
	}
	for _, u := range updates {
		if !replaced[u.Type] {
			out = append(out, u)
		}
	}
	return out, nil
}
