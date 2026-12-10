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
	"errors"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	toolv1alpha1 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha1"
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
		callback:    testHTTPCallback,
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

// TestBuildRunJobSkills covers AgentSpec.Skills (docs/adr/0051): one
// read-only ConfigMap volume per skill, mounted into the run container only,
// and none of it when no skills are configured. No AKTIS_SKILLS_DIR: the
// agent learns the paths from its `config` (docs/adr/0065 §3).
func TestBuildRunJobSkills(t *testing.T) {
	base := runJobParams{
		jobName:   "agentrun-abc",
		namespace: "default",
		image:     "example/agent:latest",
		callback:  testHTTPCallback,
		initContainers: []toolv1alpha1.InitContainer{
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

	t.Run("mounts each skill read-only with its file mappings", func(t *testing.T) {
		p := base
		p.skills = []toolv1alpha1.AgentSkill{
			{Name: "tdd", ConfigMapName: "skill-tdd", Files: []toolv1alpha1.SkillFile{
				{Key: "SKILL.md", Path: "SKILL.md"},
				{Key: "agents__openai.yaml", Path: "agents/openai.yaml"},
			}},
			{Name: "implement", ConfigMapName: "skill-implement"},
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
		if tdd == nil || tdd.Name != "skill-tdd" || len(tdd.Items) != 2 || tdd.Items[1].Path != "agents/openai.yaml" {
			t.Errorf("tdd volume = %+v", pod.Volumes[1])
		}
		if impl := pod.Volumes[2].ConfigMap; impl == nil || impl.Name != "skill-implement" || impl.Items != nil {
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

	for name, skills := range map[string][]toolv1alpha1.AgentSkill{
		"duplicate name":     {{Name: "tdd", ConfigMapName: "a"}, {Name: "tdd", ConfigMapName: "b"}},
		"path-like name":     {{Name: "../x", ConfigMapName: "a"}},
		"missing configmap":  {{Name: "tdd"}},
		"absolute file path": {{Name: "tdd", ConfigMapName: "a", Files: []toolv1alpha1.SkillFile{{Key: "k", Path: "/etc/passwd"}}}},
		"parent dir segment": {{Name: "tdd", ConfigMapName: "a", Files: []toolv1alpha1.SkillFile{{Key: "k", Path: "refs/../../x"}}}},
		"empty path segment": {{Name: "tdd", ConfigMapName: "a", Files: []toolv1alpha1.SkillFile{{Key: "k", Path: "refs//x"}}}},
		"empty file key":     {{Name: "tdd", ConfigMapName: "a", Files: []toolv1alpha1.SkillFile{{Path: "x"}}}},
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
	secretRef := func(name, key string) toolv1alpha1.SecretKeySelector {
		return toolv1alpha1.SecretKeySelector{Name: name, Key: key}
	}

	t.Run("only agent-level secretEnv passes through unchanged", func(t *testing.T) {
		base := []toolv1alpha1.SecretEnvVar{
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
		base := []toolv1alpha1.SecretEnvVar{
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("agent-secrets", "github")},
		}
		overrides := []toolv1alpha1.SecretEnvVar{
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
		base := []toolv1alpha1.SecretEnvVar{
			{Name: "OPENAI_API_KEY", SecretRef: secretRef("agent-secrets", "openai")},
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("agent-secrets", "github")},
		}
		overrides := []toolv1alpha1.SecretEnvVar{
			{Name: "GITHUB_TOKEN", SecretRef: secretRef("user-tokens", "alice-github")},
			{Name: "NPM_TOKEN", SecretRef: secretRef("user-tokens", "alice-npm")},
		}

		got := mergeSecretEnv(base, overrides)

		byName := make(map[string]toolv1alpha1.SecretEnvVar, len(got))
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

// testHTTPCallback is a valid HTTP callback for buildRunJob unit tests.
var testHTTPCallback = toolv1alpha1.ToolRunCallback{
	URL:       "http://callback.test:8080/callback/wf/run",
	SecretRef: toolv1alpha1.SecretKeySelector{Name: "callback-secret", Key: "secret"},
}

// TestBuildRunJobCallbackEnv: the HTTP callback reaches a tool's container as
// RECIPE_TRANSPORT, RECIPE_CALLBACK_URL and a secretKeyRef
// RECIPE_CALLBACK_SECRET, and a pod agent's under the runtime contract's
// bootstrap names AKTIS_CALLBACK_URL, AKTIS_CALLBACK_SECRET and AKTIS_RUN_ID
// (docs/adr/0064, docs/adr/0065 §3) -- never both.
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
		env := envOf(runJobParams{jobName: "toolrun-abc", namespace: "default", image: "example/tool:latest", callback: testHTTPCallback})
		if got := env["RECIPE_TRANSPORT"].Value; got != "callback" {
			t.Errorf("RECIPE_TRANSPORT = %q, want callback", got)
		}
		if got := env["RECIPE_CALLBACK_URL"].Value; got != testHTTPCallback.URL {
			t.Errorf("RECIPE_CALLBACK_URL = %q, want %q", got, testHTTPCallback.URL)
		}
		if !secretOK(env["RECIPE_CALLBACK_SECRET"]) {
			t.Errorf("RECIPE_CALLBACK_SECRET = %+v, want secretKeyRef callback-secret/secret", env["RECIPE_CALLBACK_SECRET"])
		}
		for _, name := range []string{"AKTIS_CALLBACK_URL", "AKTIS_CALLBACK_SECRET", "AKTIS_RUN_ID"} {
			if _, ok := env[name]; ok {
				t.Errorf("%s set on a tool", name)
			}
		}
	})

	t.Run("agent", func(t *testing.T) {
		env := envOf(runJobParams{jobName: "agentrun-abc", namespace: "default", image: "example/agent:latest",
			callback: testHTTPCallback, agentRunID: "agentrun-abc"})
		if got := env["AKTIS_CALLBACK_URL"].Value; got != testHTTPCallback.URL {
			t.Errorf("AKTIS_CALLBACK_URL = %q, want %q", got, testHTTPCallback.URL)
		}
		if !secretOK(env["AKTIS_CALLBACK_SECRET"]) {
			t.Errorf("AKTIS_CALLBACK_SECRET = %+v, want secretKeyRef callback-secret/secret", env["AKTIS_CALLBACK_SECRET"])
		}
		if got := env["AKTIS_RUN_ID"].Value; got != "agentrun-abc" {
			t.Errorf("AKTIS_RUN_ID = %q, want agentrun-abc", got)
		}
		for _, name := range []string{"RECIPE_TRANSPORT", "RECIPE_CALLBACK_URL", "RECIPE_CALLBACK_SECRET"} {
			if _, ok := env[name]; ok {
				t.Errorf("%s set on an agent", name)
			}
		}
	})
}

// TestBuildRunJobRejectsNATS: a run that still sets the deprecated NATS
// callback fields is rejected with errNATSTransportRemoved rather than
// silently falling back to HTTP (docs/adr/0064).
func TestBuildRunJobRejectsNATS(t *testing.T) {
	cases := map[string]toolv1alpha1.ToolRunCallback{
		"natsSubject only":      {NatsSubject: "callbacks.abc"},                                                                   //nolint:staticcheck // deprecated on purpose
		"natsUrl only":          {NatsUrl: "nats://nats:4222"},                                                                    //nolint:staticcheck // deprecated on purpose
		"nats alongside an url": {URL: testHTTPCallback.URL, SecretRef: testHTTPCallback.SecretRef, NatsSubject: "callbacks.abc"}, //nolint:staticcheck // deprecated on purpose
		"both nats fields":      {NatsSubject: "callbacks.abc", NatsUrl: "nats://nats:4222"},                                      //nolint:staticcheck // deprecated on purpose
	}
	for name, cb := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := buildRunJob(runJobParams{jobName: "toolrun-abc", namespace: "default", image: "example/tool:latest", callback: cb})
			if !errors.Is(err, errNATSTransportRemoved) {
				t.Fatalf("err = %v, want errNATSTransportRemoved", err)
			}
			if got := invalidRunReason(err, "InvalidToolRun"); got != natsTransportRemovedReason {
				t.Errorf("invalidRunReason = %q, want %q", got, natsTransportRemovedReason)
			}
		})
	}
}

// TestBuildRunJobRequiresURL: with NATS gone, an empty callback.url is an
// invalid run under the generic reason.
func TestBuildRunJobRequiresURL(t *testing.T) {
	_, err := buildRunJob(runJobParams{jobName: "toolrun-abc", namespace: "default", image: "example/tool:latest"})
	if err == nil {
		t.Fatal("buildRunJob accepted a callback with no url")
	}
	if errors.Is(err, errNATSTransportRemoved) {
		t.Errorf("err = %v, should not be errNATSTransportRemoved", err)
	}
	if got := invalidRunReason(err, "InvalidToolRun"); got != "InvalidToolRun" {
		t.Errorf("invalidRunReason = %q, want InvalidToolRun", got)
	}
}
