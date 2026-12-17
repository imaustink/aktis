package agentrun_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/aktisai/orchestrator/engines/temporal/internal/agentrun"
	"github.com/aktisai/orchestrator/engines/temporal/internal/audit"
	"github.com/aktisai/orchestrator/engines/temporal/internal/messaging"
	"github.com/aktisai/orchestrator/engines/temporal/internal/toolrun"
)

// readOnly and params are structured CR fields (ADR 0048) — what the SWE
// agents read their write-gate from, instead of a sentinel in the goal. A run
// that is not read-only carries neither, byte-identical to before.
func TestLaunchCarriesReadOnlyAndParams(t *testing.T) {
	for _, tc := range []struct {
		name     string
		readOnly bool
		params   map[string]string
	}{
		{"read-only with params", true, map[string]string{"repo": "acme/widgets", "number": "42"}},
		{"ordinary", false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{agentrun.GVR: "AgentRunList"})
			launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
			require.NoError(t, launcher.Launch(context.Background(), agentrun.LaunchSpec{
				Name: "agentrun-swe-1", AgentRef: "swe", RevisionRef: "swe-1", Goal: "Review acme/widgets#42",
				WorkflowID: "w", CallbackURL: "http://gw/callback/w/agentrun-swe-1",
				ReadOnly: tc.readOnly, Params: tc.params,
			}))

			obj, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
			require.NoError(t, err)
			readOnly, found, _ := unstructured.NestedBool(obj.Object, "spec", "readOnly")
			require.Equal(t, tc.readOnly, found, "readOnly is written only when true")
			require.Equal(t, tc.readOnly, readOnly)
			params, found, _ := unstructured.NestedStringMap(obj.Object, "spec", "params")
			require.Equal(t, tc.params != nil, found)
			if tc.params != nil {
				require.Equal(t, tc.params, params)
			}
		})
	}
}

// docs/adr/0055: spec.outcome is written only when set.
func TestLaunchCarriesOutcome(t *testing.T) {
	for _, outcome := range []string{"coordination", ""} {
		client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{agentrun.GVR: "AgentRunList"})
		launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
		require.NoError(t, launcher.Launch(context.Background(), agentrun.LaunchSpec{
			Name: "agentrun-swe-1", AgentRef: "swe", RevisionRef: "swe-1", Goal: "Coordinate acme/widgets#5",
			WorkflowID: "w", CallbackURL: "http://gw/callback/w/agentrun-swe-1",
			ReadOnly: true, Outcome: outcome,
		}))
		obj, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
		require.NoError(t, err)
		got, found, _ := unstructured.NestedString(obj.Object, "spec", "outcome")
		require.Equal(t, outcome != "", found)
		require.Equal(t, outcome, got)
	}
}

// The pre-flight's decision becomes spec.identityMode (AGENT_IDENTITY_MODE)
// and the immutable spec.launch record (docs/adr/0049). A launch no decision
// covered writes neither, byte-identical to before.
func TestLaunchCarriesIdentityModeAndLaunchRecord(t *testing.T) {
	for _, withLaunch := range []bool{true, false} {
		client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{agentrun.GVR: "AgentRunList"})
		launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
		spec := agentrun.LaunchSpec{
			Name: "agentrun-swe-1", AgentRef: "swe", RevisionRef: "swe-1", Goal: "fix the bug",
			WorkflowID: "w", CallbackURL: "http://gw/callback/w/agentrun-swe-1",
		}
		if withLaunch {
			spec.Launch = audit.Launch{
				DecisionID: "run-1/7", EntryPoint: audit.EntryWebhook, LaunchedBy: "oidc:integration-gateway",
				Sender: &audit.Sender{Provider: "github", Login: "alice"}, Trigger: "ai-triage",
				RequestedIdentityMode: "hybrid", IdentityMode: "agent", IdentityModeSource: "inferred",
				Credentials:      []audit.Credential{{Provider: "github", Read: "agent", Write: "agent"}},
				TargetRepository: "acme/widgets",
			}
		}
		require.NoError(t, launcher.Launch(context.Background(), spec))

		obj, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
		require.NoError(t, err)
		mode, found, _ := unstructured.NestedString(obj.Object, "spec", "identityMode")
		launch, launchFound, _ := unstructured.NestedMap(obj.Object, "spec", "launch")
		if !withLaunch {
			require.False(t, found)
			require.False(t, launchFound)
			continue
		}
		require.Equal(t, "agent", mode)
		require.Equal(t, map[string]any{
			"decisionId": "run-1/7", "entryPoint": "webhook", "launchedBy": "oidc:integration-gateway",
			"sender": map[string]any{"provider": "github", "login": "alice"}, "trigger": "ai-triage",
			"requestedIdentityMode": "hybrid", "identityModeSource": "inferred",
			"credentials":      []any{map[string]any{"provider": "github", "read": "agent", "write": "agent"}},
			"targetRepository": "acme/widgets",
		}, launch)
	}
}

// docs/adr/0050 §3c: a run's telemetry target and content decision ride the
// CR; absent, it writes neither.
func TestLaunchCarriesTelemetryTargetAndContentCapture(t *testing.T) {
	for _, on := range []bool{true, false} {
		client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{agentrun.GVR: "AgentRunList"})
		launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
		spec := agentrun.LaunchSpec{Name: "agentrun-swe-1", AgentRef: "swe", RevisionRef: "swe-1", Goal: "g", WorkflowID: "w", CallbackURL: "http://gw/cb"}
		if on {
			spec.OTLPEndpoint = "http://t-otel-collector:4318"
			spec.ContentCapture = "metadata"
		}
		require.NoError(t, launcher.Launch(context.Background(), spec))
		obj, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
		require.NoError(t, err)
		endpoint, found, _ := unstructured.NestedString(obj.Object, "spec", "telemetry", "otlpEndpoint")
		capture, captureFound, _ := unstructured.NestedString(obj.Object, "spec", "contentCapture")
		require.Equal(t, on, found)
		require.Equal(t, on, captureFound)
		if on {
			require.Equal(t, "http://t-otel-collector:4318", endpoint)
			require.Equal(t, "metadata", capture)
		}
	}
}

// ownerFixture is a fake cluster holding the given Secrets. The dynamic fake
// cannot apply a strategic merge patch to an unstructured object, so a
// reactor applies it against corev1.Secret's patch metadata, as the API
// server does (ownerReferences merge by uid).
func ownerFixture(t *testing.T, secrets ...*unstructured.Unstructured) *dynamicfake.FakeDynamicClient {
	t.Helper()
	objs := make([]runtime.Object, len(secrets))
	for i, s := range secrets {
		objs[i] = s
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{agentrun.GVR: "AgentRunList"}, objs...)
	client.PrependReactor("patch", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		patch := action.(k8stesting.PatchAction)
		if patch.GetPatchType() != types.StrategicMergePatchType {
			return false, nil, nil // the callback Secret's merge patch: the fake applies it
		}
		current, err := client.Tracker().Get(secretsGVR, patch.GetNamespace(), patch.GetName())
		if err != nil {
			return true, nil, err
		}
		original, err := json.Marshal(current)
		require.NoError(t, err)
		merged, err := strategicpatch.StrategicMergePatch(original, patch.GetPatch(), corev1.Secret{})
		require.NoError(t, err)
		updated := &unstructured.Unstructured{}
		require.NoError(t, json.Unmarshal(merged, &updated.Object))
		require.NoError(t, client.Tracker().Update(secretsGVR, updated, patch.GetNamespace()))
		return true, updated, nil
	})
	return client
}

func grantSecret(name string, owners ...metav1.OwnerReference) *unstructured.Unstructured {
	s := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata":   map[string]any{"name": name, "namespace": "ns"},
		"stringData": map[string]any{"token": "t"},
	}}
	s.SetOwnerReferences(owners)
	return s
}

var secretsGVR = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

func ownersOf(t *testing.T, client *dynamicfake.FakeDynamicClient, name string) []metav1.OwnerReference {
	t.Helper()
	obj, err := client.Resource(secretsGVR).Namespace("ns").Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	return obj.GetOwnerReferences()
}

// setUID gives every created AgentRun a uid, as the API server does; the fake
// tracker leaves it empty.
func setUID(client *dynamicfake.FakeDynamicClient, uid types.UID) {
	client.PrependReactor("create", "agentruns", func(action k8stesting.Action) (bool, runtime.Object, error) {
		obj := action.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		obj.SetUID(uid)
		return false, nil, nil
	})
}

func ownedSpec(names ...string) agentrun.LaunchSpec {
	return agentrun.LaunchSpec{
		Name: "agentrun-swe-1", AgentRef: "swe", RevisionRef: "swe-1", Goal: "g",
		WorkflowID: "w", CallbackURL: "http://gw/callback/w/agentrun-swe-1", OwnedSecretNames: names,
	}
}

// issue #396: the write-back grant is owned by its AgentRun (not as
// controller), so Kubernetes collects it with the run. Other owners stay.
func TestLaunchAdoptsOwnedSecrets(t *testing.T) {
	other := metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "other-uid"}
	client := ownerFixture(t, grantSecret("claude-writeback-grant-a"), grantSecret("claude-writeback-grant-b", other))
	setUID(client, "run-uid")
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)

	require.NoError(t, launcher.Launch(context.Background(),
		ownedSpec("claude-writeback-grant-a", "claude-writeback-grant-b", "claude-writeback-grant-a")))

	want := metav1.OwnerReference{APIVersion: "core.aktis.ai/v1alpha2", Kind: "AgentRun", Name: "agentrun-swe-1", UID: "run-uid"}
	require.Equal(t, []metav1.OwnerReference{want}, ownersOf(t, client, "claude-writeback-grant-a"))
	require.ElementsMatch(t, []metav1.OwnerReference{other, want}, ownersOf(t, client, "claude-writeback-grant-b"))
	owner := ownersOf(t, client, "claude-writeback-grant-a")[0]
	require.Nil(t, owner.Controller, "the run owns the grant but does not control it")
	require.Nil(t, owner.BlockOwnerDeletion)
}

// A retried activity finds the AgentRun already created; the earlier attempt
// may have died before adopting, so the retry adopts, and adopting twice
// leaves one reference.
func TestLaunchRetryAdoptsOwnedSecrets(t *testing.T) {
	client := ownerFixture(t, grantSecret("grant"))
	setUID(client, "run-uid")
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)

	require.NoError(t, launcher.Launch(context.Background(), ownedSpec()))
	require.Empty(t, ownersOf(t, client, "grant"))

	require.NoError(t, launcher.Launch(context.Background(), ownedSpec("grant")))
	require.NoError(t, launcher.Launch(context.Background(), ownedSpec("grant")))
	owners := ownersOf(t, client, "grant")
	require.Len(t, owners, 1)
	require.Equal(t, types.UID("run-uid"), owners[0].UID)
}

// A grant that is not there (already swept by the gateway) is skipped and
// the rest are adopted. A refused patch fails the launch and discards the
// run: an unadopted grant would expire partway through the run, so the
// activity's retry creates the run afresh instead.
func TestLaunchAdoptionFailureDiscardsRun(t *testing.T) {
	client := ownerFixture(t, grantSecret("refused"), grantSecret("ok"))
	setUID(client, "run-uid")
	refuse := true
	client.PrependReactor("patch", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if refuse && action.(k8stesting.PatchAction).GetName() == "refused" {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "refused", nil)
		}
		return false, nil, nil
	})
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)

	err := launcher.Launch(context.Background(), ownedSpec("missing", "ok", "refused"))
	require.ErrorContains(t, err, "adopt secret refused")
	_, err = client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err), "the run whose grant was not adopted is discarded")
	require.Empty(t, ownersOf(t, client, "ok"), "a grant adopted before the failure is released, not collected with the run")

	refuse = false
	require.NoError(t, launcher.Launch(context.Background(), ownedSpec("missing", "ok", "refused")))
	require.Len(t, ownersOf(t, client, "refused"), 1)
	require.Len(t, ownersOf(t, client, "ok"), 1)
}

// A retry that finds the run already created (an earlier attempt's
// completion was lost) must not delete it over a failed patch: the run may
// be running fine. The error is returned, the run and its pod stay, and the
// next retry repeats the idempotent adoption and Secret write.
func TestLaunchRetryFailureKeepsTheExistingRun(t *testing.T) {
	client := ownerFixture(t, grantSecret("grant"))
	setUID(client, "run-uid")
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
	require.NoError(t, launcher.Launch(context.Background(), ownedSpec()))

	refuse := true
	client.PrependReactor("patch", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if refuse {
			return true, nil, apierrors.NewServiceUnavailable("blip")
		}
		return false, nil, nil
	})
	require.ErrorContains(t, launcher.Launch(context.Background(), ownedSpec("grant")), "blip")
	run, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
	require.NoError(t, err, "a run an earlier attempt created is kept")
	require.Equal(t, types.UID("run-uid"), run.GetUID())

	refuse = false
	require.NoError(t, launcher.Launch(context.Background(), ownedSpec("grant")))
	require.Len(t, ownersOf(t, client, "grant"), 1)
}

// No uid, no reference: an ownerReference without one is rejected by the API
// server, and one with a wrong uid would have the grant collected at once.
func TestLaunchWithoutUIDAdoptsNothing(t *testing.T) {
	client := ownerFixture(t, grantSecret("grant"))
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
	require.NoError(t, launcher.Launch(context.Background(), ownedSpec("grant")))
	require.Empty(t, ownersOf(t, client, "grant"))
}

const testMaster = "master-key"

// The pod's AKTIS_CALLBACK_SECRET comes from a Secret of the run's own,
// holding the key derived for (agentrun, workflow, run) -- never the master,
// which would let the pod sign for every other run. The run owns the Secret.
func TestLaunchWritesARunScopedCallbackSecret(t *testing.T) {
	client := ownerFixture(t)
	setUID(client, "run-uid")
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
	require.NoError(t, launcher.Launch(context.Background(), ownedSpec()))

	run, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
	require.NoError(t, err)
	ref, _, _ := unstructured.NestedStringMap(run.Object, "spec", "callback", "secretRef")
	require.Regexp(t, `^agentrun-swe-1-callback-[0-9a-f]{10}$`, ref["name"])
	require.Equal(t, toolrun.CallbackSecretKey, ref["key"])
	secretName := ref["name"]

	secret, err := client.Resource(secretsGVR).Namespace("ns").Get(context.Background(), secretName, metav1.GetOptions{})
	require.NoError(t, err)
	encoded, _, _ := unstructured.NestedString(secret.Object, "data", toolrun.CallbackSecretKey)
	key, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	require.Equal(t, messaging.DeriveRunKey(testMaster, messaging.AgentRunKey, "w", "agentrun-swe-1"), string(key))
	require.NotEqual(t, testMaster, string(key))
	require.Equal(t, []metav1.OwnerReference{{
		APIVersion: "core.aktis.ai/v1alpha2", Kind: "AgentRun", Name: "agentrun-swe-1", UID: "run-uid",
	}}, secret.GetOwnerReferences())

	// A retried activity writes the same key again.
	require.NoError(t, launcher.Launch(context.Background(), ownedSpec()))
	again, err := client.Resource(secretsGVR).Namespace("ns").Get(context.Background(), secretName, metav1.GetOptions{})
	require.NoError(t, err)
	encodedAgain, _, _ := unstructured.NestedString(again.Object, "data", toolrun.CallbackSecretKey)
	require.Equal(t, encoded, encodedAgain)
}

// Without its key the pod cannot reach its workflow, so a Secret that
// cannot be written fails the launch (and the activity retries it), and the
// AgentRun just created is deleted rather than left to start a pod nobody
// can hear from.
func TestLaunchFailsWhenTheCallbackSecretCannotBeWritten(t *testing.T) {
	client := ownerFixture(t)
	client.PrependReactor("create", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "x", nil)
	})
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
	require.ErrorContains(t, launcher.Launch(context.Background(), ownedSpec()), "callback secret")
	_, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err), "the AgentRun was left behind: %v", err)

	spec := ownedSpec()
	spec.WorkflowID = ""
	require.Error(t, agentrun.NewK8sLauncher(ownerFixture(t), "ns", testMaster).Launch(context.Background(), spec))
	require.ErrorContains(t, agentrun.NewK8sLauncher(ownerFixture(t), "ns", "").Launch(context.Background(), ownedSpec()), "master key")
}

// docs/adr/0065 §2: a run starts on the revision the engine offered
// (spec.revisionRef), and a launch without one is refused.
func TestLaunchPinsTheRevision(t *testing.T) {
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{agentrun.GVR: "AgentRunList"})
	launcher := agentrun.NewK8sLauncher(client, "ns", testMaster)
	spec := agentrun.LaunchSpec{Name: "agentrun-swe-1", AgentRef: "swe", RevisionRef: "swe-7f3a", Goal: "g", WorkflowID: "w", CallbackURL: "http://gw/cb"}
	require.NoError(t, launcher.Launch(context.Background(), spec))
	obj, err := client.Resource(agentrun.GVR).Namespace("ns").Get(context.Background(), "agentrun-swe-1", metav1.GetOptions{})
	require.NoError(t, err)
	got, _, _ := unstructured.NestedString(obj.Object, "spec", "revisionRef")
	require.Equal(t, "swe-7f3a", got)
	url, _, _ := unstructured.NestedString(obj.Object, "spec", "callback", "url")
	require.Equal(t, "http://gw/cb", url)
	require.Equal(t, "core.aktis.ai/v1alpha2", obj.GetAPIVersion())

	spec.Name, spec.RevisionRef = "agentrun-swe-2", ""
	require.Error(t, launcher.Launch(context.Background(), spec))
}
