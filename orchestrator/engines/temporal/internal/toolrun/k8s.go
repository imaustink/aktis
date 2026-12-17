package toolrun

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/aktisai/orchestrator/engines/temporal/internal/catalog"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
)

var ToolRunGVR = schema.GroupVersionResource{
	Group:    catalog.Group,
	Version:  catalog.Version,
	Resource: "toolruns",
}

type K8sLauncher struct {
	client    dynamic.Interface
	namespace string
	// masterKey is the gateway's callback master key (AGENT_CALLBACK_SECRET).
	// Only the key derived from it for each run is written anywhere, unless
	// IssueMasterKey is set.
	masterKey string
	// IssueMasterKey writes the master key itself into each run's Secret,
	// for the first rollout of an upgrade from before per-run keys, while
	// old gateway pods may still serve /callback (messaging.IssueRunKey).
	IssueMasterKey bool
}

// NewK8sLauncher launches ToolRuns in namespace. Each run's pod signs its
// callbacks with a key derived from masterKey for that run alone, written
// into the run's own callback Secret (EnsureCallbackSecret).
func NewK8sLauncher(client dynamic.Interface, namespace, masterKey string) *K8sLauncher {
	return &K8sLauncher{client: client, namespace: namespace, masterKey: masterKey}
}

func (l *K8sLauncher) Launch(ctx context.Context, spec LaunchSpec) error {
	if spec.Name == "" || spec.ToolRef == "" || spec.CallbackURL == "" || spec.WorkflowID == "" {
		return fmt.Errorf("launch spec requires name, toolRef, workflowID, and callbackURL")
	}
	key := messaging.IssueRunKey(l.masterKey, l.IssueMasterKey, messaging.ToolRunKey, spec.WorkflowID, spec.Name)
	if key == "" {
		return fmt.Errorf("launch %s: no callback master key configured", spec.Name)
	}

	crSpec := map[string]any{
		"toolRef": spec.ToolRef,
		"callback": map[string]any{
			"url": spec.CallbackURL,
			"secretRef": map[string]any{
				"name": NewCallbackSecretName(spec.Name),
				"key":  CallbackSecretKey,
			},
		},
	}
	if len(spec.Args) > 0 {
		args := make([]any, len(spec.Args))
		for i, a := range spec.Args {
			args[i] = a
		}
		crSpec["args"] = args
	}
	if spec.TimeoutSeconds > 0 {
		crSpec["timeoutSeconds"] = int64(spec.TimeoutSeconds)
	}
	if spec.ReadOnly {
		crSpec["readOnly"] = true
	}
	if len(spec.SecretEnv) > 0 {
		entries := make([]any, len(spec.SecretEnv))
		for i, e := range spec.SecretEnv {
			if e.Name == "" || e.SecretRef.Name == "" || e.SecretRef.Key == "" {
				return fmt.Errorf("launch %s: secretEnv[%d] requires name and secretRef.name/key", spec.Name, i)
			}
			entries[i] = map[string]any{
				"name": e.Name,
				"secretRef": map[string]any{
					"name": e.SecretRef.Name,
					"key":  e.SecretRef.Key,
				},
			}
		}
		crSpec["secretEnv"] = entries
	}

	toolRun := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": catalog.Group + "/" + catalog.Version,
		"kind":       "ToolRun",
		"metadata": map[string]any{
			"name":      spec.Name,
			"namespace": l.namespace,
			"labels": map[string]any{
				"app.kubernetes.io/managed-by": "durable-agents",
			},
		},
		"spec": crSpec,
	}}

	runs := l.client.Resource(ToolRunGVR).Namespace(l.namespace)
	created, err := runs.Create(ctx, toolRun, metav1.CreateOptions{})
	fresh := err == nil
	if errors.IsAlreadyExists(err) {
		// An activity retry after a successful create. The earlier attempt
		// may have failed before writing the callback Secret.
		created, err = runs.Get(ctx, spec.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("read ToolRun %s for its callback secret: %w", spec.Name, err)
		}
	} else if err != nil {
		return fmt.Errorf("create ToolRun %s (tool %s): %w", spec.Name, spec.ToolRef, err)
	}
	return EnsureCallbackSecretOrDiscard(ctx, l.client, ToolRunGVR, created, key, fresh)
}

func (l *K8sLauncher) GetStatus(ctx context.Context, name string) (Status, error) {
	obj, err := l.client.Resource(ToolRunGVR).Namespace(l.namespace).Get(ctx, name, metav1.GetOptions{})
	if errors.IsNotFound(err) {
		return Status{Phase: "", Message: "ToolRun not found"}, nil
	}
	if err != nil {
		return Status{}, fmt.Errorf("get ToolRun %s: %w", name, err)
	}

	phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
	message, _, _ := unstructured.NestedString(obj.Object, "status", "message")
	jobName, _, _ := unstructured.NestedString(obj.Object, "status", "jobName")
	return Status{Phase: phase, Message: message, JobName: jobName}, nil
}
