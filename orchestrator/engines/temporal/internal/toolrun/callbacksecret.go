package toolrun

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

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

// NewCallbackSecretName names the callback Secret of a run called runName
// that is about to be created: <run>-callback-<random>. The launcher puts it
// in the new run's spec.callback.secretRef, so each run object has a Secret
// name of its own. A run created again under the same name (an activity
// retry after a discard) never meets the Secret of the run it replaces,
// which the garbage collector deletes with that run.
func NewCallbackSecretName(runName string) string {
	b := make([]byte, 5)
	_, _ = rand.Read(b) // never fails (crypto/rand, Go 1.24+)
	return runName + "-callback-" + hex.EncodeToString(b)
}

// CallbackSecretNameOf is the callback Secret name run's spec names.
func CallbackSecretNameOf(run *unstructured.Unstructured) string {
	name, _, _ := unstructured.NestedString(run.Object, "spec", "callback", "secretRef", "name")
	return name
}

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
// The Secret is the one run's spec.callback.secretRef names
// (NewCallbackSecretName), so a run created afresh writes a Secret of its
// own and nothing is ever deleted here.
//
// Idempotent: an activity retry finds the Secret and re-applies the same
// value and owner. A same-named Secret without the callback label, or one
// owned by another run, is left alone and the launch fails.
//
// A found run whose secretRef names no Secret of its own (a run a worker
// from before per-run keys created, whose secretRef is the shared master
// Secret) is left as it is: nothing is written and the launch succeeds. Its
// pod signs with the master key, which the gateway accepts while its master
// key fallback is on. Writing would fail on the unlabelled master Secret,
// and every retry of the found run would fail the same way.
func EnsureCallbackSecret(ctx context.Context, client dynamic.Interface, run *unstructured.Unstructured, key string) error {
	if key == "" {
		return fmt.Errorf("no callback key for %s %s", run.GetKind(), run.GetName())
	}
	name := CallbackSecretNameOf(run)
	if name == "" {
		return fmt.Errorf("%s %s/%s names no callback Secret (spec.callback.secretRef.name)", run.GetKind(), run.GetNamespace(), run.GetName())
	}
	if !isRunCallbackSecretName(run.GetName(), name) {
		return nil
	}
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

	// Never adopted: taking over a Secret another run owns would hand this
	// run a Secret the garbage collector may already be deleting. Names are
	// unique per run object, so this is only reached for a run created before
	// they were (<run>-callback), and its retry succeeds once the GC is done.
	if ownedByAnotherRun(existing, run) {
		return fmt.Errorf("callback secret %s/%s is still owned by an earlier %s of the same name; retry once it is garbage-collected", run.GetNamespace(), name, run.GetKind())
	}

	// A JSON merge patch: it replaces ownerReferences outright. Reached only
	// for a Secret this run already owns (an activity retry) or one owned by
	// no run.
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

// isRunCallbackSecretName reports whether name is a callback Secret name of
// the run called runName: <run>-callback-<random> (NewCallbackSecretName),
// or <run>-callback from before names were unique per run object.
func isRunCallbackSecretName(runName, name string) bool {
	prefix := runName + "-callback"
	return name == prefix || strings.HasPrefix(name, prefix+"-")
}

// ownedByAnotherRun reports whether secret has an owner of run's kind and
// name with a uid other than run's: an earlier run of the same name.
func ownedByAnotherRun(secret, run *unstructured.Unstructured) bool {
	uid := run.GetUID()
	if uid == "" {
		return false
	}
	for _, ref := range secret.GetOwnerReferences() {
		if ref.Kind == run.GetKind() && ref.Name == run.GetName() && ref.UID != uid {
			return true
		}
	}
	return false
}

// EnsureCallbackSecretOrDiscard is EnsureCallbackSecret for a launcher that
// has just created or found run. When the Secret cannot be written and this
// attempt created run (created is true), it deletes run (best effort) before
// returning the error. Otherwise the controller would still start a pod that
// either waits on the missing Secret or signs with a key the gateway rejects,
// holding the run's credentials until its deadline with no workflow watching
// it. An activity retry creates the run afresh.
//
// A run this attempt only found (an activity retry after a create whose
// completion was lost) may already be running fine, so it is never deleted:
// the error is returned as is and the retry repeats the idempotent write.
// Deleting it would kill a live pod mid-task over one failed patch.
//
// The delete is preconditioned on run's uid, so it never removes a run of the
// same name created since. A run that is already being deleted (an earlier
// attempt's discard still in progress) is refused, so the retry waits for it
// to go rather than adopting it.
func EnsureCallbackSecretOrDiscard(ctx context.Context, client dynamic.Interface, gvr schema.GroupVersionResource, run *unstructured.Unstructured, key string, created bool) error {
	if run.GetDeletionTimestamp() != nil {
		return fmt.Errorf("%s %s/%s is being deleted; retry once it is gone", run.GetKind(), run.GetNamespace(), run.GetName())
	}
	err := EnsureCallbackSecret(ctx, client, run, key)
	if err == nil || !created {
		return err
	}
	return DiscardRun(ctx, client, gvr, run, err)
}

// DiscardRun deletes run, preconditioned on its uid so a run of the same
// name created since is never removed, and returns err (annotated when the
// delete itself fails). It is for a launcher whose required post-create work
// failed: the activity's retry creates the run afresh.
func DiscardRun(ctx context.Context, client dynamic.Interface, gvr schema.GroupVersionResource, run *unstructured.Unstructured, err error) error {
	background := metav1.DeletePropagationBackground
	opts := metav1.DeleteOptions{PropagationPolicy: &background}
	if uid := run.GetUID(); uid != "" {
		opts.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	if derr := client.Resource(gvr).Namespace(run.GetNamespace()).Delete(ctx, run.GetName(), opts); derr != nil && !errors.IsNotFound(derr) {
		return fmt.Errorf("%w (and deleting %s %s failed: %v)", err, run.GetKind(), run.GetName(), derr)
	}
	return err
}
