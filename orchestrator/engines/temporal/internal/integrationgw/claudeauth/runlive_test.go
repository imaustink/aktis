package claudeauth

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/aktisai/orchestrator/engines/temporal/internal/integrationgw/credstore/credstoretest"
)

func runOwner(name, uid string) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: "core.aktis.ai/v1alpha2", Kind: "AgentRun", Name: name, UID: types.UID(uid)}
}

// adopt gives the grant Secret name the owners the launcher would.
func adopt(t *testing.T, f *credstoretest.Secrets, name string, owners ...metav1.OwnerReference) {
	t.Helper()
	sec := f.Get(ns, name).DeepCopy()
	sec.OwnerReferences = owners
	_, err := f.Client().Secrets(ns).Update(context.Background(), sec, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func TestK8sStoreGrantLastsAsLongAsItsRun(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	setup := func(t *testing.T, live func(context.Context, metav1.OwnerReference) (bool, error)) (*K8sSecretStore, *credstoretest.Secrets) {
		f := credstoretest.New()
		s, err := NewK8sSecretStore(newKey(t), K8sStoreOptions{Client: f.Client(), Namespace: ns, Now: func() time.Time { return now }, RunLive: live, Logf: (&logSink{}).logf})
		require.NoError(t, err)
		return s, f
	}
	expired := func(t *testing.T, s *K8sSecretStore, f *credstoretest.Secrets, owners ...metav1.OwnerReference) string {
		token, name, err := s.CreateWritebackToken(ctx, "user-wb", -time.Second)
		require.NoError(t, err)
		if len(owners) > 0 {
			adopt(t, f, name, owners...)
		}
		return token
	}

	t.Run("an expired grant whose run is live still resolves", func(t *testing.T) {
		var asked metav1.OwnerReference
		s, f := setup(t, func(_ context.Context, o metav1.OwnerReference) (bool, error) { asked = o; return true, nil })
		token := expired(t, s, f, runOwner("run-a", "uid-a"))
		subject, _ := s.ResolveWritebackToken(ctx, token)
		assert.Equal(t, "user-wb", subject)
		assert.Equal(t, "run-a", asked.Name)
	})

	t.Run("an expired grant whose run is over does not", func(t *testing.T) {
		s, f := setup(t, func(context.Context, metav1.OwnerReference) (bool, error) { return false, nil })
		subject, _ := s.ResolveWritebackToken(ctx, expired(t, s, f, runOwner("run-a", "uid-a")))
		assert.Empty(t, subject)
	})

	t.Run("a run that cannot be read does not extend the grant", func(t *testing.T) {
		s, f := setup(t, func(context.Context, metav1.OwnerReference) (bool, error) { return true, errors.New("forbidden") })
		subject, _ := s.ResolveWritebackToken(ctx, expired(t, s, f, runOwner("run-a", "uid-a")))
		assert.Empty(t, subject)
	})

	t.Run("an expired grant no run adopted does not", func(t *testing.T) {
		called := false
		s, f := setup(t, func(context.Context, metav1.OwnerReference) (bool, error) { called = true; return true, nil })
		subject, _ := s.ResolveWritebackToken(ctx, expired(t, s, f, metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "u"}))
		assert.Empty(t, subject)
		assert.False(t, called)
	})

	t.Run("an unexpired grant never asks", func(t *testing.T) {
		called := false
		s, f := setup(t, func(context.Context, metav1.OwnerReference) (bool, error) { called = true; return false, nil })
		token, name, _ := s.CreateWritebackToken(ctx, "user-wb", time.Hour)
		adopt(t, f, name, runOwner("run-a", "uid-a"))
		subject, _ := s.ResolveWritebackToken(ctx, token)
		assert.Equal(t, "user-wb", subject)
		assert.False(t, called)
	})

	t.Run("the sweep keeps an expired grant only while its run is live", func(t *testing.T) {
		state := map[string]struct {
			live bool
			err  error
		}{
			"run-live":       {live: true},
			"run-over":       {live: false},
			"run-unreadable": {live: true, err: errors.New("forbidden")},
		}
		s, f := setup(t, func(_ context.Context, o metav1.OwnerReference) (bool, error) {
			st := state[o.Name]
			return st.live, st.err
		})
		live := expired(t, s, f, runOwner("run-live", "uid-1"))
		over := expired(t, s, f, runOwner("run-over", "uid-2"))
		unreadable := expired(t, s, f, runOwner("run-unreadable", "uid-3"))
		orphan := expired(t, s, f)
		deleted, err := s.SweepExpiredWritebackTokens(ctx, now.Add(2*time.Hour), time.Hour)
		require.NoError(t, err)
		assert.Equal(t, 2, deleted, "the finished run's grant and the orphan are swept")
		for token, want := range map[string]bool{live: true, unreadable: true, over: false, orphan: false} {
			rec, err := s.grants.GetRecord(ctx, hashToken(token))
			require.NoError(t, err)
			assert.Equal(t, want, rec != nil)
		}
	})
}

func TestAgentRunLiveness(t *testing.T) {
	ctx := context.Background()
	gvr := schema.GroupVersionResource{Group: "core.aktis.ai", Version: "v1alpha2", Resource: "agentruns"}
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	run := func(name, uid, phase string, age ...time.Duration) *unstructured.Unstructured {
		created := now.Add(-time.Minute)
		if len(age) > 0 {
			created = now.Add(-age[0])
		}
		u := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "core.aktis.ai/v1alpha2", "kind": "AgentRun",
			"metadata": map[string]any{"name": name, "namespace": ns, "uid": uid, "creationTimestamp": created.Format(time.RFC3339)},
		}}
		if phase != "" {
			u.Object["status"] = map[string]any{"phase": phase}
		}
		return u
	}
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "AgentRunList"},
		run("starting", "u1", ""), run("running", "u2", "Running"), run("done", "u3", "Succeeded"), run("failed", "u4", "Failed"),
		run("pending", "u5", "Pending"), run("stuck", "u6", "Pending", 2*time.Hour), run("never-seen", "u7", "", 2*time.Hour),
		run("long-running", "u8", "Running", 10*time.Hour))
	live := AgentRunLiveness(client, ns, "core.aktis.ai", func() time.Time { return now })

	for _, tc := range []struct {
		name  string
		owner metav1.OwnerReference
		want  bool
	}{
		{"no phase yet", runOwner("starting", "u1"), true},
		{"running", runOwner("running", "u2"), true},
		{"pending", runOwner("pending", "u5"), true},
		// A run that never starts must not keep its grant alive forever.
		{"stuck in Pending", runOwner("stuck", "u6"), false},
		{"never given a phase", runOwner("never-seen", "u7"), false},
		// Running is bounded by the Job's activeDeadlineSeconds instead.
		{"running for hours", runOwner("long-running", "u8"), true},
		{"succeeded", runOwner("done", "u3"), false},
		{"failed", runOwner("failed", "u4"), false},
		{"a later run of the same name", runOwner("running", "other"), false},
		{"gone", runOwner("gone", "u9"), false},
		{"another group", metav1.OwnerReference{APIVersion: "other.example/v1", Kind: "AgentRun", Name: "running", UID: "u2"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := live(ctx, tc.owner)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
