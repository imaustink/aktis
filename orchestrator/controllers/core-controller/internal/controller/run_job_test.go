/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// TestSessionIDAnnotations is a plain (non-envtest) unit test of the helper
// that copies just the session-id annotation off a ToolRun/AgentRun CR.
func TestSessionIDAnnotations(t *testing.T) {
	t.Run("copies the session-id annotation when present", func(t *testing.T) {
		got := sessionIDAnnotations(map[string]string{SessionIDAnnotation: "chat-42"})
		want := map[string]string{SessionIDAnnotation: "chat-42"}
		if len(got) != len(want) || got[SessionIDAnnotation] != want[SessionIDAnnotation] {
			t.Errorf("got %+v, want %+v", got, want)
		}
	})

	t.Run("ignores other annotations on the CR", func(t *testing.T) {
		got := sessionIDAnnotations(map[string]string{"kubectl.kubernetes.io/last-applied-configuration": "{}"})
		if got != nil {
			t.Errorf("expected nil, got %+v", got)
		}
	})

	t.Run("nil map -> nil", func(t *testing.T) {
		if got := sessionIDAnnotations(nil); got != nil {
			t.Errorf("expected nil, got %+v", got)
		}
	})
}

// TestBuildRunJobAnnotations is a plain (non-envtest) unit test confirming
// buildRunJob copies annotations onto both the Job and its PodTemplateSpec.
func TestBuildRunJobAnnotations(t *testing.T) {
	job, err := buildRunJob(runJobParams{
		jobName:     "toolrun-abc",
		namespace:   "default",
		annotations: map[string]string{SessionIDAnnotation: "chat-42"},
		image:       "example/tool:latest",
		callbackURL: testCallbackURL, callbackSecret: testCallbackSecret,
	})
	if err != nil {
		t.Fatalf("buildRunJob: %v", err)
	}
	if job.Annotations[SessionIDAnnotation] != "chat-42" {
		t.Errorf("Job.Annotations[%s] = %q, want %q", SessionIDAnnotation, job.Annotations[SessionIDAnnotation], "chat-42")
	}
	if job.Spec.Template.Annotations[SessionIDAnnotation] != "chat-42" {
		t.Errorf("PodTemplateSpec.Annotations[%s] = %q, want %q", SessionIDAnnotation, job.Spec.Template.Annotations[SessionIDAnnotation], "chat-42")
	}
}

// TestBuildRunJobSkills covers skill mounts (docs/adr/0065 §3.5): one
// read-only volume per skill (a subset of the revision's skills ConfigMap,
// or an OCI image volume), mounted into the run container only, and none of
// it when no skills are configured. No AKTIS_SKILLS_DIR: the agent learns
// the paths from its `config`.
func TestBuildRunJobSkills(t *testing.T) {
	base := runJobParams{
		jobName:        "agentrun-abc",
		namespace:      "default",
		image:          "example/agent:latest",
		callbackURL:    testCallbackURL,
		callbackSecret: testCallbackSecret,
		initContainers: []aktisv1alpha2.InitContainer{
			{Name: "seed", Image: "example/agent:latest"},
		},
	}
	hasSkillsEnv := func(job *batchv1.Job) bool {
		for _, e := range job.Spec.Template.Spec.Containers[0].Env {
			if e.Name == "AKTIS_SKILLS_DIR" {
				return true
			}
		}
		return false
	}

	t.Run("no skills leaves the pod as before", func(t *testing.T) {
		job, err := buildRunJob(base)
		if err != nil {
			t.Fatalf("buildRunJob: %v", err)
		}
		pod := job.Spec.Template.Spec
		if len(pod.Volumes) != 1 || len(pod.Containers[0].VolumeMounts) != 1 {
			t.Errorf("volumes = %+v, mounts = %+v; want only tmp", pod.Volumes, pod.Containers[0].VolumeMounts)
		}
		if hasSkillsEnv(job) {
			t.Error("AKTIS_SKILLS_DIR set without any skills")
		}
	})

	t.Run("mounts each skill read-only", func(t *testing.T) {
		p := base
		p.skills = []skillMount{
			{name: "tdd", configMap: "rev-skills", items: []corev1.KeyToPath{
				{Key: "s0-f0", Path: "SKILL.md"},
				{Key: "s0-f1", Path: "agents/openai.yaml"},
			}},
			{name: "implement", ociRef: "ghcr.io/x/implement@sha256:" + strings.Repeat("a", 64)},
		}
		job, err := buildRunJob(p)
		if err != nil {
			t.Fatalf("buildRunJob: %v", err)
		}
		pod := job.Spec.Template.Spec
		if len(pod.Volumes) != 3 {
			t.Fatalf("got %d volumes, want tmp + 2 skills", len(pod.Volumes))
		}
		tdd := pod.Volumes[1].ConfigMap
		if tdd == nil || tdd.Name != "rev-skills" || len(tdd.Items) != 2 || tdd.Items[1].Path != "agents/openai.yaml" {
			t.Errorf("tdd volume = %+v", pod.Volumes[1])
		}
		if img := pod.Volumes[2].Image; img == nil || img.Reference != p.skills[1].ociRef {
			t.Errorf("implement volume = %+v", pod.Volumes[2])
		}
		mounts := pod.Containers[0].VolumeMounts
		if len(mounts) != 3 {
			t.Fatalf("run mounts = %+v", mounts)
		}
		if m := mounts[1]; m.Name != pod.Volumes[1].Name || m.MountPath != "/etc/aktis/skills/tdd" || !m.ReadOnly {
			t.Errorf("tdd mount = %+v", m)
		}
		if m := mounts[2]; m.MountPath != "/etc/aktis/skills/implement" || !m.ReadOnly {
			t.Errorf("implement mount = %+v", m)
		}
		if got := pod.InitContainers[0].VolumeMounts; len(got) != 1 {
			t.Errorf("init container mounts = %+v, want only tmp", got)
		}
		if hasSkillsEnv(job) {
			t.Error("AKTIS_SKILLS_DIR set; the agent's config carries skill paths now")
		}
	})

	for name, skills := range map[string][]skillMount{
		"duplicate name":     {{name: "tdd", configMap: "a"}, {name: "tdd", configMap: "b"}},
		"path-like name":     {{name: "../x", configMap: "a"}},
		"nothing to mount":   {{name: "tdd"}},
		"absolute file path": {{name: "tdd", configMap: "a", items: []corev1.KeyToPath{{Key: "k", Path: "/etc/passwd"}}}},
		"parent dir segment": {{name: "tdd", configMap: "a", items: []corev1.KeyToPath{{Key: "k", Path: "refs/../../x"}}}},
		"empty path segment": {{name: "tdd", configMap: "a", items: []corev1.KeyToPath{{Key: "k", Path: "refs//x"}}}},
		"empty file key":     {{name: "tdd", configMap: "a", items: []corev1.KeyToPath{{Path: "x"}}}},
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			p := base
			p.skills = skills
			if _, err := buildRunJob(p); err == nil {
				t.Error("buildRunJob accepted invalid skills")
			}
		})
	}
}

// TestMergeSecretEnv is a plain (non-envtest) unit test of the pure
// AgentRun-over-Agent secretEnv merge helper — no cluster needed.
func TestMergeSecretEnv(t *testing.T) {
	secretRef := func(name, key string) aktisv1alpha2.SecretKeySelector {
		return aktisv1alpha2.SecretKeySelector{Name: name, Key: key}
	}

	t.Run("only agent-level secretEnv passes through unchanged", func(t *testing.T) {
		base := []aktisv1alpha2.SecretEnvVar{
			{Name: "OPENAI_API_KEY", SecretRef: secretRef("agent-secrets", "openai")},
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("agent-secrets", "github")},
		}

		got := mergeSecretEnv(base, nil)

		if len(got) != len(base) {
			t.Fatalf("expected %d entries, got %d: %+v", len(base), len(got), got)
		}
		for i, want := range base {
			if got[i] != want {
				t.Errorf("entry %d: got %+v, want %+v", i, got[i], want)
			}
		}
	})

	t.Run("agentrun-level entry with matching name wins", func(t *testing.T) {
		base := []aktisv1alpha2.SecretEnvVar{
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("agent-secrets", "github")},
		}
		overrides := []aktisv1alpha2.SecretEnvVar{
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("user-tokens", "alice-github")},
		}

		got := mergeSecretEnv(base, overrides)

		if len(got) != 1 {
			t.Fatalf("expected 1 entry, got %d: %+v", len(got), got)
		}
		if got[0] != overrides[0] {
			t.Errorf("got %+v, want override %+v to win", got[0], overrides[0])
		}
	})

	t.Run("entries unique to each side are both present", func(t *testing.T) {
		base := []aktisv1alpha2.SecretEnvVar{
			{Name: "OPENAI_API_KEY", SecretRef: secretRef("agent-secrets", "openai")},
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("agent-secrets", "github")},
		}
		overrides := []aktisv1alpha2.SecretEnvVar{
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("user-tokens", "alice-github")},
			{Name: "NPM_TOKEN", SecretRef: secretRef("user-tokens", "alice-npm")},
		}

		got := mergeSecretEnv(base, overrides)

		byName := make(map[string]aktisv1alpha2.SecretEnvVar, len(got))
		for _, e := range got {
			byName[e.Name] = e
		}

		if len(got) != 3 {
			t.Fatalf("expected 3 entries, got %d: %+v", len(got), got)
		}
		if byName["OPENAI_API_KEY"] != base[0] {
			t.Errorf("expected base-only entry OPENAI_API_KEY unchanged, got %+v", byName["OPENAI_API_KEY"])
		}
		if byName["GITHUB_TOKEN"] != overrides[0] {
			t.Errorf("expected override to win for GITHUB_TOKEN, got %+v", byName["GITHUB_TOKEN"])
		}
		if byName["NPM_TOKEN"] != overrides[1] {
			t.Errorf("expected override-only entry NPM_TOKEN present, got %+v", byName["NPM_TOKEN"])
		}
	})
}

// A valid HTTP callback for buildRunJob unit tests.
const testCallbackURL = "http://callback.test:8080/callback/wf/run"

var testCallbackSecret = aktisv1alpha2.SecretKeySelector{Name: "callback-secret", Key: "secret"}

// TestBuildRunJobCallbackEnv: the HTTP callback reaches every container as
// AKTIS_CALLBACK_URL and a secretKeyRef AKTIS_CALLBACK_SECRET; a tool's also
// gets AKTIS_TRANSPORT, a pod agent's the runtime contract's AKTIS_RUN_ID and
// AKTIS_REVISION (docs/adr/0064, docs/adr/0065 §3). The retired RECIPE_*
// names are set on neither.
func TestBuildRunJobCallbackEnv(t *testing.T) {
	envOf := func(p runJobParams) map[string]corev1.EnvVar {
		job, err := buildRunJob(p)
		if err != nil {
			t.Fatalf("buildRunJob: %v", err)
		}
		env := map[string]corev1.EnvVar{}
		for _, e := range job.Spec.Template.Spec.Containers[0].Env {
			env[e.Name] = e
		}
		return env
	}
	secretOK := func(v corev1.EnvVar) bool {
		sec := v.ValueFrom
		return sec != nil && sec.SecretKeyRef != nil && sec.SecretKeyRef.Name == "callback-secret" && sec.SecretKeyRef.Key == "secret"
	}

	t.Run("tool", func(t *testing.T) {
		env := envOf(runJobParams{jobName: "toolrun-abc", namespace: "default", image: "example/tool:latest", callbackURL: testCallbackURL, callbackSecret: testCallbackSecret})
		if got := env["AKTIS_TRANSPORT"].Value; got != "callback" {
			t.Errorf("AKTIS_TRANSPORT = %q, want callback", got)
		}
		if got := env["AKTIS_CALLBACK_URL"].Value; got != testCallbackURL {
			t.Errorf("AKTIS_CALLBACK_URL = %q, want %q", got, testCallbackURL)
		}
		if !secretOK(env["AKTIS_CALLBACK_SECRET"]) {
			t.Errorf("AKTIS_CALLBACK_SECRET = %+v, want secretKeyRef callback-secret/secret", env["AKTIS_CALLBACK_SECRET"])
		}
		for _, name := range []string{"AKTIS_RUN_ID", "AKTIS_REVISION", "RECIPE_TRANSPORT", "RECIPE_CALLBACK_URL", "RECIPE_CALLBACK_SECRET"} {
			if _, ok := env[name]; ok {
				t.Errorf("%s set on a tool", name)
			}
		}
	})

	t.Run("agent", func(t *testing.T) {
		env := envOf(runJobParams{jobName: "agentrun-abc", namespace: "default", image: "example/agent:latest",
			callbackURL: testCallbackURL, callbackSecret: testCallbackSecret, agentRunID: "agentrun-abc", revision: "agent-0123456789"})
		if got := env["AKTIS_CALLBACK_URL"].Value; got != testCallbackURL {
			t.Errorf("AKTIS_CALLBACK_URL = %q, want %q", got, testCallbackURL)
		}
		if !secretOK(env["AKTIS_CALLBACK_SECRET"]) {
			t.Errorf("AKTIS_CALLBACK_SECRET = %+v, want secretKeyRef callback-secret/secret", env["AKTIS_CALLBACK_SECRET"])
		}
		if got := env["AKTIS_RUN_ID"].Value; got != "agentrun-abc" {
			t.Errorf("AKTIS_RUN_ID = %q, want agentrun-abc", got)
		}
		if got := env["AKTIS_REVISION"].Value; got != "agent-0123456789" {
			t.Errorf("AKTIS_REVISION = %q, want agent-0123456789", got)
		}
		for _, name := range []string{"AKTIS_TRANSPORT", "RECIPE_TRANSPORT", "RECIPE_CALLBACK_URL", "RECIPE_CALLBACK_SECRET"} {
			if _, ok := env[name]; ok {
				t.Errorf("%s set on an agent", name)
			}
		}
	})
}

// TestBuildRunJobRequiresURL: an empty callback url is an invalid run.
func TestBuildRunJobRequiresURL(t *testing.T) {
	if _, err := buildRunJob(runJobParams{jobName: "toolrun-abc", namespace: "default", image: "example/tool:latest"}); err == nil {
		t.Fatal("buildRunJob accepted a callback with no url")
	}
}
