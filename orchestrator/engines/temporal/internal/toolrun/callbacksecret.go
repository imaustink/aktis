package toolrun

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
)

// A run's pod signs its callbacks with a key valid for that run only
// (messaging.DeriveRunKey). The launcher writes it into a Secret of the run's
// own, named in spec.callback.secretRef, which the core-controller hands the
// pod as AKTIS_CALLBACK_SECRET. The master key the gateway derives from never
// leaves the engine.
const (
	// CallbackSecretKey is the key the run key is stored under.
	CallbackSecretKey = "AKTIS_CALLBACK_SECRET"
	// CallbackSecretLabel marks a run's callback Secret.
	CallbackSecretLabel = "core.aktis.ai/callback-key"
)

// CallbackSecretName names the callback Secret of the run called runName.
func CallbackSecretName(runName string) string { return runName + "-callback" }

// SecretGVR is where launchers write Secrets.
var SecretGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

// EnsureCallbackSecret writes key into the callback Secret of run (an
// AgentRun or ToolRun just created or found), owned by run so the garbage
// collector deletes it with the run.
//
// The run exists first, so the owner reference can be set in the same
// create: no Secret outlives a launch that never produced a run. The pod
// may be scheduled a moment before the Secret exists; the kubelet retries
// a missing secretKeyRef until it appears.
//
// Idempotent: an activity retry finds the Secret and re-applies the same
// value and owner. A same-named Secret without the callback label is left
// alone and the launch fails.
func EnsureCallbackSecret(ctx context.Context, client dynamic.Interface, run *unstructured.Unstructured, key string) error {
	if key == "" {
		return fmt.Errorf("no callback key for %s %s", run.GetKind(), run.GetName())
	}
	name := CallbackSecretName(run.GetName())
	value := base64.StdEncoding.EncodeToString([]byte(key))

	meta := map[string]any{
		"name":      name,
		"namespace": run.GetNamespace(),
		"labels": map[string]any{
			"app.kubernetes.io/managed-by": "durable-agents",
			CallbackSecretLabel:            "true",
		},
	}
	// No uid, no reference: the API server rejects an ownerReference without
	// one (the fake client in tests leaves uids empty).
	if uid := run.GetUID(); uid != "" {
		meta["ownerReferences"] = []any{map[string]any{
			"apiVersion": run.GetAPIVersion(),
			"kind":       run.GetKind(),
			"name":       run.GetName(),
			"uid":        string(uid),
		}}
	}

	secrets := client.Resource(SecretGVR).Namespace(run.GetNamespace())
	secret := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   meta,
		"type":       "Opaque",
		"data":       map[string]any{CallbackSecretKey: value},
	}}
	_, err := secrets.Create(ctx, secret, metav1.CreateOptions{})
	if err == nil {
		return nil
	}
	if !errors.IsAlreadyExists(err) {
		return fmt.Errorf("create callback secret %s: %w", name, err)
	}

	// Only a callback Secret is taken over: the worker can patch any Secret
	// in the namespace, and taking one over makes the garbage collector
	// delete it with the run.
	existing, err := secrets.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read callback secret %s: %w", name, err)
	}
	if existing.GetLabels()[CallbackSecretLabel] != "true" {
		return fmt.Errorf("secret %s/%s exists and is not a callback Secret (no %s=true label); refusing to overwrite it", run.GetNamespace(), name, CallbackSecretLabel)
	}

	// A JSON merge patch: it replaces ownerReferences outright, which is
	// right for a Secret only this run should own (a same-named leftover
	// from an earlier run is taken over, not shared).
	patchMeta := map[string]any{"labels": meta["labels"]}
	if refs, ok := meta["ownerReferences"]; ok {
		patchMeta["ownerReferences"] = refs
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": patchMeta,
		"data":     map[string]any{CallbackSecretKey: value},
	})
	if err != nil {
		return fmt.Errorf("build callback secret patch %s: %w", name, err)
	}
	if _, err := secrets.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("update callback secret %s: %w", name, err)
	}
	return nil
}
