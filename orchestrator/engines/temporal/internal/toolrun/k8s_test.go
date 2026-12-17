package toolrun_test

import (
	"context"
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
	"github.com/aktisai/orchestrator/engines/temporal/internal/toolrun"
)

func newFakeDynamic() *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{
			toolrun.ToolRunGVR: "ToolRunList",
		},
	)
}

func TestLaunchCreatesToolRunCR(t *testing.T) {
	client := newFakeDynamic()
	launcher := toolrun.NewK8sLauncher(client, "controller-agent", testMaster)

	spec := toolrun.LaunchSpec{
		Name:           "run-abc123",
		WorkflowID:     "wf-1",
		ToolRef:        "recipe-scraper",
		Args:           []string{"https://example.com/pasta"},
		CallbackURL:    "http://gateway:8081/callback/wf-1/run-abc123",
		TimeoutSeconds: 600,
	}
	require.NoError(t, launcher.Launch(context.Background(), spec))

	obj, err := client.Resource(toolrun.ToolRunGVR).Namespace("controller-agent").Get(context.Background(), "run-abc123", metav1.GetOptions{})
	require.NoError(t, err)

	toolRef, _, _ := unstructured.NestedString(obj.Object, "spec", "toolRef")
	require.Equal(t, "recipe-scraper", toolRef)
	url, _, _ := unstructured.NestedString(obj.Object, "spec", "callback", "url")
	require.Equal(t, spec.CallbackURL, url)
	secretName, _, _ := unstructured.NestedString(obj.Object, "spec", "callback", "secretRef", "name")
	require.Equal(t, "run-abc123-callback", secretName)
	secretKey, _, _ := unstructured.NestedString(obj.Object, "spec", "callback", "secretRef", "key")
	require.Equal(t, toolrun.CallbackSecretKey, secretKey)
	args, _, _ := unstructured.NestedStringSlice(obj.Object, "spec", "args")
	require.Equal(t, spec.Args, args)
	timeout, _, _ := unstructured.NestedInt64(obj.Object, "spec", "timeoutSeconds")
	require.EqualValues(t, 600, timeout)

	_, found, _ := unstructured.NestedBool(obj.Object, "spec", "readOnly")
	require.False(t, found, "an ordinary run carries no readOnly field")

	t.Run("relaunch with same name is idempotent", func(t *testing.T) {
		require.NoError(t, launcher.Launch(context.Background(), spec))
		require.Equal(t, messaging.DeriveRunKey(testMaster, messaging.ToolRunKey, "wf-1", "run-abc123"),
			callbackKey(t, client, "controller-agent", "run-abc123-callback"))
	})
}

const testMaster = "master-key"

// callbackKey reads a run's callback key back out of its Secret.
func callbackKey(t *testing.T, client *dynamicfake.FakeDynamicClient, ns, name string) string {
	t.Helper()
	secret, err := client.Resource(toolrun.SecretGVR).Namespace(ns).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	encoded, _, _ := unstructured.NestedString(secret.Object, "data", toolrun.CallbackSecretKey)
	raw, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	return string(raw)
}

// The pod gets a key for its own run only -- derived from the master for
// (toolrun, workflow, run) -- in a Secret the ToolRun owns, never the master.
func TestLaunchWritesARunScopedCallbackSecret(t *testing.T) {
	client := newFakeDynamic()
	client.PrependReactor("create", "toolruns", func(action k8stesting.Action) (bool, runtime.Object, error) {
		action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured).SetUID("run-uid")
		return false, nil, nil
	})
	launcher := toolrun.NewK8sLauncher(client, "ns", testMaster)
	for _, name := range []string{"run-a", "run-b"} {
		require.NoError(t, launcher.Launch(context.Background(), toolrun.LaunchSpec{
			Name: name, ToolRef: "t", WorkflowID: "wf-1", CallbackURL: "http://gw/callback/wf-1/" + name,
		}))
	}

	keyA := callbackKey(t, client, "ns", "run-a-callback")
	require.Equal(t, messaging.DeriveRunKey(testMaster, messaging.ToolRunKey, "wf-1", "run-a"), keyA)
	require.NotEqual(t, testMaster, keyA, "the master key never reaches a pod")
	require.NotEqual(t, keyA, callbackKey(t, client, "ns", "run-b-callback"))

	secret, err := client.Resource(toolrun.SecretGVR).Namespace("ns").Get(context.Background(), "run-a-callback", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "true", secret.GetLabels()[toolrun.CallbackSecretLabel])
	require.Equal(t, []metav1.OwnerReference{{
		APIVersion: "core.aktis.ai/v1alpha2", Kind: "ToolRun", Name: "run-a", UID: "run-uid",
	}}, secret.GetOwnerReferences())
}

// A retry after the ToolRun was created but before its Secret was written
// writes the Secret; a stale value under the same name is replaced.
func TestLaunchRetryWritesTheCallbackSecret(t *testing.T) {
	client := newFakeDynamic()
	ctx := context.Background()
	_, err := client.Resource(toolrun.ToolRunGVR).Namespace("ns").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "ToolRun",
		"metadata": map[string]any{"name": "run-r", "namespace": "ns"},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = client.Resource(toolrun.SecretGVR).Namespace("ns").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Secret",
		"metadata": map[string]any{"name": "run-r-callback", "namespace": "ns", "labels": map[string]any{toolrun.CallbackSecretLabel: "true"}},
		"data":     map[string]any{toolrun.CallbackSecretKey: base64.StdEncoding.EncodeToString([]byte("stale"))},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)

	launcher := toolrun.NewK8sLauncher(client, "ns", testMaster)
	require.NoError(t, launcher.Launch(ctx, toolrun.LaunchSpec{
		Name: "run-r", ToolRef: "t", WorkflowID: "wf-9", CallbackURL: "http://gw/callback/wf-9/run-r",
	}))
	require.Equal(t, messaging.DeriveRunKey(testMaster, messaging.ToolRunKey, "wf-9", "run-r"),
		callbackKey(t, client, "ns", "run-r-callback"))
}

// A same-named Secret that isn't a callback Secret is not taken over (that
// would hand it to the run, and the garbage collector would delete it with
// the run): it is left exactly as it was and the launch fails.
func TestLaunchLeavesAnUnlabelledSameNamedSecretAlone(t *testing.T) {
	client := newFakeDynamic()
	ctx := context.Background()
	original := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Secret",
		"metadata": map[string]any{"name": "run-x-callback", "namespace": "ns", "labels": map[string]any{"app": "other"}},
		"data":     map[string]any{"password": base64.StdEncoding.EncodeToString([]byte("keep-me"))},
	}}
	_, err := client.Resource(toolrun.SecretGVR).Namespace("ns").Create(ctx, original, metav1.CreateOptions{})
	require.NoError(t, err)

	launcher := toolrun.NewK8sLauncher(client, "ns", testMaster)
	err = launcher.Launch(ctx, toolrun.LaunchSpec{
		Name: "run-x", ToolRef: "t", WorkflowID: "wf-1", CallbackURL: "http://gw/callback/wf-1/run-x",
	})
	require.ErrorContains(t, err, "not a callback Secret")
	_, err = client.Resource(toolrun.ToolRunGVR).Namespace("ns").Get(ctx, "run-x", metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err), "the ToolRun was left behind: %v", err)

	got, err := client.Resource(toolrun.SecretGVR).Namespace("ns").Get(ctx, "run-x-callback", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, original.Object["data"], got.Object["data"])
	require.Equal(t, map[string]string{"app": "other"}, got.GetLabels())
	require.Empty(t, got.GetOwnerReferences())
}

// A retry that finds the ToolRun already created (it may be running) keeps
// it when the Secret write fails, and returns the error for the next retry.
func TestLaunchRetryFailureKeepsTheExistingRun(t *testing.T) {
	client := newFakeDynamic()
	ctx := context.Background()
	_, err := client.Resource(toolrun.ToolRunGVR).Namespace("ns").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "ToolRun",
		"metadata": map[string]any{"name": "run-k", "namespace": "ns"},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)
	client.PrependReactor("create", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("blip")
	})

	err = toolrun.NewK8sLauncher(client, "ns", testMaster).Launch(ctx, toolrun.LaunchSpec{
		Name: "run-k", ToolRef: "t", WorkflowID: "wf-1", CallbackURL: "http://gw/callback/wf-1/run-k",
	})
	require.ErrorContains(t, err, "blip")
	_, err = client.Resource(toolrun.ToolRunGVR).Namespace("ns").Get(ctx, "run-k", metav1.GetOptions{})
	require.NoError(t, err, "a run an earlier attempt created is kept")
}

// A retry that finds the run still being deleted (an earlier attempt
// discarded it) waits for it to go instead of writing a Secret it owns.
func TestLaunchRetryRefusesATerminatingRun(t *testing.T) {
	client := newFakeDynamic()
	ctx := context.Background()
	_, err := client.Resource(toolrun.ToolRunGVR).Namespace("ns").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.aktis.ai/v1alpha2", "kind": "ToolRun",
		"metadata": map[string]any{"name": "run-t", "namespace": "ns", "deletionTimestamp": "2026-01-01T00:00:00Z"},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)

	err = toolrun.NewK8sLauncher(client, "ns", testMaster).Launch(ctx, toolrun.LaunchSpec{
		Name: "run-t", ToolRef: "t", WorkflowID: "wf-1", CallbackURL: "http://gw/callback/wf-1/run-t",
	})
	require.ErrorContains(t, err, "being deleted")
	_, err = client.Resource(toolrun.SecretGVR).Namespace("ns").Get(ctx, "run-t-callback", metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err))
}

func TestLaunchRequiresAMasterKeyAndWorkflow(t *testing.T) {
	spec := toolrun.LaunchSpec{Name: "x", ToolRef: "y", WorkflowID: "wf", CallbackURL: "http://gw/callback/wf/x"}
	require.ErrorContains(t, toolrun.NewK8sLauncher(newFakeDynamic(), "ns", "").Launch(context.Background(), spec), "master key")
	spec.WorkflowID = ""
	require.Error(t, toolrun.NewK8sLauncher(newFakeDynamic(), "ns", testMaster).Launch(context.Background(), spec))
}

// ToolRun.spec.readOnly (ADR 0048) is the structured write-gate a Job reads
// as TOOL_READ_ONLY.
func TestLaunchCarriesReadOnly(t *testing.T) {
	client := newFakeDynamic()
	launcher := toolrun.NewK8sLauncher(client, "ns", testMaster)
	require.NoError(t, launcher.Launch(context.Background(), toolrun.LaunchSpec{
		Name: "run-ro", ToolRef: "t", WorkflowID: "wf-1", CallbackURL: "http://gw/cb", ReadOnly: true,
	}))
	obj, err := client.Resource(toolrun.ToolRunGVR).Namespace("ns").Get(context.Background(), "run-ro", metav1.GetOptions{})
	require.NoError(t, err)
	readOnly, found, _ := unstructured.NestedBool(obj.Object, "spec", "readOnly")
	require.True(t, found)
	require.True(t, readOnly)
}

func TestLaunchValidatesSpec(t *testing.T) {
	launcher := toolrun.NewK8sLauncher(newFakeDynamic(), "ns", testMaster)
	require.Error(t, launcher.Launch(context.Background(), toolrun.LaunchSpec{Name: "x", ToolRef: "y"})) // no callback URL
}

// Per-invocation credentials ride the ToolRun as secretEnv (upstream ADR
// 0032 §1), merged over the Tool's static secretEnv by the reconciler.
func TestLaunchWritesSecretEnv(t *testing.T) {
	client := newFakeDynamic()
	launcher := toolrun.NewK8sLauncher(client, "ns", testMaster)

	require.NoError(t, launcher.Launch(context.Background(), toolrun.LaunchSpec{
		Name:        "run-gh",
		WorkflowID:  "wf-1",
		ToolRef:     "github",
		CallbackURL: "http://gateway/callback/wf-1/run-gh",
		SecretEnv: []toolrun.SecretEnvVar{{
			Name:      "GITHUB_TOKEN",
			SecretRef: toolrun.SecretKeySelector{Name: "run-gh-identity", Key: "GITHUB_TOKEN"},
		}},
	}))

	obj, err := client.Resource(toolrun.ToolRunGVR).Namespace("ns").Get(context.Background(), "run-gh", metav1.GetOptions{})
	require.NoError(t, err)

	entries, found, err := unstructured.NestedSlice(obj.Object, "spec", "secretEnv")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []any{map[string]any{
		"name":      "GITHUB_TOKEN",
		"secretRef": map[string]any{"name": "run-gh-identity", "key": "GITHUB_TOKEN"},
	}}, entries)

	t.Run("omitted entirely when there are no credentials", func(t *testing.T) {
		require.NoError(t, launcher.Launch(context.Background(), toolrun.LaunchSpec{
			Name: "run-plain", WorkflowID: "wf-1", ToolRef: "web-fetch", CallbackURL: "http://gateway/callback/wf-1/run-plain",
		}))
		plain, err := client.Resource(toolrun.ToolRunGVR).Namespace("ns").Get(context.Background(), "run-plain", metav1.GetOptions{})
		require.NoError(t, err)
		_, found, err := unstructured.NestedSlice(plain.Object, "spec", "secretEnv")
		require.NoError(t, err)
		require.False(t, found)
	})

	// A half-built entry would render a ToolRun the reconciler rejects at
	// Job-build time, surfacing as an opaque launch failure minutes later.
	t.Run("rejects an incomplete secret reference", func(t *testing.T) {
		err := launcher.Launch(context.Background(), toolrun.LaunchSpec{
			Name: "run-bad", WorkflowID: "wf-1", ToolRef: "github", CallbackURL: "http://gateway/callback/wf-1/run-bad",
			SecretEnv: []toolrun.SecretEnvVar{{Name: "GITHUB_TOKEN"}},
		})
		require.ErrorContains(t, err, "secretEnv[0]")
	})
}

func TestGetStatus(t *testing.T) {
	client := newFakeDynamic()
	launcher := toolrun.NewK8sLauncher(client, "ns", testMaster)

	t.Run("missing CR reports not found without error", func(t *testing.T) {
		status, err := launcher.GetStatus(context.Background(), "nope")
		require.NoError(t, err)
		require.Empty(t, status.Phase)
		require.Contains(t, status.Message, "not found")
	})

	t.Run("mirrors status fields", func(t *testing.T) {
		_, err := client.Resource(toolrun.ToolRunGVR).Namespace("ns").Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "core.aktis.ai/v1alpha2",
			"kind":       "ToolRun",
			"metadata":   map[string]any{"name": "done", "namespace": "ns"},
			"status":     map[string]any{"phase": "Failed", "message": "Job deadline exceeded", "jobName": "toolrun-done"},
		}}, metav1.CreateOptions{})
		require.NoError(t, err)

		status, err := launcher.GetStatus(context.Background(), "done")
		require.NoError(t, err)
		require.Equal(t, toolrun.PhaseFailed, status.Phase)
		require.Equal(t, "Job deadline exceeded", status.Message)
		require.Equal(t, "toolrun-done", status.JobName)
	})
}

// A callback Secret left by an earlier run of the same name (discarded, its
// garbage collection still pending) is deleted and created again, not
// adopted: the garbage collector's delete of the old one carries only a uid
// precondition, which the new Secret's uid can't match.
func TestLaunchReplacesACallbackSecretOwnedByAnEarlierRun(t *testing.T) {
	client := newFakeDynamic()
	ctx := context.Background()
	client.PrependReactor("create", "toolruns", func(action k8stesting.Action) (bool, runtime.Object, error) {
		action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured).SetUID("uid-2")
		return false, nil, nil
	})
	_, err := client.Resource(toolrun.SecretGVR).Namespace("ns").Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Secret",
		"metadata": map[string]any{
			"name": "run-o-callback", "namespace": "ns", "uid": "secret-uid-1",
			"labels": map[string]any{toolrun.CallbackSecretLabel: "true"},
			"ownerReferences": []any{map[string]any{
				"apiVersion": "core.aktis.ai/v1alpha2", "kind": "ToolRun", "name": "run-o", "uid": "uid-1",
			}},
		},
		"data": map[string]any{toolrun.CallbackSecretKey: base64.StdEncoding.EncodeToString([]byte("stale"))},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)

	var deleted *metav1.DeleteOptions
	client.PrependReactor("delete", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		opts := action.(k8stesting.DeleteAction).GetDeleteOptions()
		deleted = &opts
		return false, nil, nil
	})
	var patched bool
	client.PrependReactor("patch", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		patched = true
		return false, nil, nil
	})

	require.NoError(t, toolrun.NewK8sLauncher(client, "ns", testMaster).Launch(ctx, toolrun.LaunchSpec{
		Name: "run-o", ToolRef: "t", WorkflowID: "wf-1", CallbackURL: "http://gw/callback/wf-1/run-o",
	}))
	require.False(t, patched, "the earlier run's Secret was adopted, not replaced")
	require.NotNil(t, deleted, "the earlier run's Secret was not deleted")
	require.NotNil(t, deleted.Preconditions)
	require.Equal(t, "secret-uid-1", string(*deleted.Preconditions.UID))

	secret, err := client.Resource(toolrun.SecretGVR).Namespace("ns").Get(ctx, "run-o-callback", metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []metav1.OwnerReference{{
		APIVersion: "core.aktis.ai/v1alpha2", Kind: "ToolRun", Name: "run-o", UID: "uid-2",
	}}, secret.GetOwnerReferences())
	require.Equal(t, messaging.DeriveRunKey(testMaster, messaging.ToolRunKey, "wf-1", "run-o"),
		callbackKey(t, client, "ns", "run-o-callback"))
}
