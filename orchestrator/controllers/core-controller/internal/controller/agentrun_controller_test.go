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
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

var _ = Describe("AgentRun Controller", func() {
	ctx := context.Background()
	const agentName = "run-agent"

	// run creates an AgentRun of revision rev and reconciles it once.
	run := func(name, rev string, mutate func(*aktisv1alpha2.AgentRun)) *aktisv1alpha2.AgentRun {
		GinkgoHelper()
		r := &aktisv1alpha2.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: aktisv1alpha2.AgentRunSpec{
				AgentRef:    agentName,
				RevisionRef: rev,
				Goal:        "do the thing",
				Callback:    testAgentCallback(),
			},
		}
		if mutate != nil {
			mutate(r)
		}
		Expect(k8sClient.Create(ctx, r)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, r) })
		rec := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(r)})
		Expect(err).NotTo(HaveOccurred())
		var got aktisv1alpha2.AgentRun
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(r), &got)).To(Succeed())
		return &got
	}
	jobOf := func(r *aktisv1alpha2.AgentRun) *batchv1.Job {
		GinkgoHelper()
		Expect(r.Status.JobName).NotTo(BeEmpty())
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: r.Status.JobName, Namespace: "default"}, &job)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground))
		})
		return &job
	}
	markReady := func(rev *aktisv1alpha2.AgentRevision) {
		GinkgoHelper()
		meta.SetStatusCondition(&rev.Status.Conditions, metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready"})
		Expect(k8sClient.Status().Update(ctx, rev)).To(Succeed())
	}

	It("builds the Job from the revision's runtime workload, with bootstrap-only env", func() {
		rev := createReadyRevision(ctx, "run-agent-aaaaaaaaaa", agentName, &aktisv1alpha2.Workload{
			Image:              "example.com/claude-code@sha256:a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2",
			Command:            []string{"/entrypoint"},
			Args:               []string{"--serve"},
			ServiceAccountName: "claude-code",
			Env:                []aktisv1alpha2.EnvVar{{Name: "STATIC", Value: "kept"}},
			Resources:          aktisv1alpha2.ResourceRequirements{Limits: map[string]string{"memory": "2Gi"}},
			InitContainers:     []aktisv1alpha2.InitContainer{{Name: "seed", Image: "example.com/seed:1"}},
		})
		got := run("run-basic", rev.Name, nil)
		Expect(got.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhasePending))

		job := jobOf(got)
		Expect(job.OwnerReferences).To(HaveLen(1))
		Expect(job.Labels).To(HaveKeyWithValue(aktisv1alpha2.AgentRevisionLabel, rev.Name))
		pod := job.Spec.Template.Spec
		Expect(pod.ServiceAccountName).To(Equal("claude-code"))
		// Without egress the pod keeps the cluster's default token mount.
		Expect(pod.AutomountServiceAccountToken).To(BeNil())
		Expect(pod.InitContainers).To(HaveLen(1))
		c := pod.Containers[0]
		Expect(c.Image).To(Equal(rev.Spec.Runtime.Workload.Image))
		Expect(c.Command).To(Equal([]string{"/entrypoint"}))
		Expect(c.Args).To(Equal([]string{"--serve"}))
		Expect(c.Resources.Limits.Memory().String()).To(Equal("2Gi"))
		env := map[string]corev1.EnvVar{}
		for _, e := range c.Env {
			env[e.Name] = e
		}
		Expect(env["STATIC"].Value).To(Equal("kept"))
		Expect(env["AKTIS_RUN_ID"].Value).To(Equal("run-basic"))
		Expect(env["AKTIS_REVISION"].Value).To(Equal(rev.Name))
		Expect(env["AKTIS_CALLBACK_URL"].Value).To(Equal(testCallbackURL))
		Expect(env["AKTIS_CALLBACK_SECRET"].ValueFrom.SecretKeyRef.Name).To(Equal(testCallbackSecret.Name))
		for _, name := range []string{"AGENT_GOAL", "AKTIS_TRANSPORT", "RECIPE_TRANSPORT", "RECIPE_CALLBACK_URL"} {
			Expect(env).NotTo(HaveKey(name))
		}
		Expect(*c.SecurityContext.ReadOnlyRootFilesystem).To(BeTrue())
		Expect(*c.SecurityContext.AllowPrivilegeEscalation).To(BeFalse())
	})

	It("merges the run's secretEnv over the workload's by name", func() {
		rev := createReadyRevision(ctx, "run-agent-bbbbbbbbbb", agentName, &aktisv1alpha2.Workload{
			Image: "example.com/agent:1", ServiceAccountName: "agent",
			SecretEnv: []aktisv1alpha2.SecretEnvVar{
				{Name: "GITHUB_TOKEN", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "static", Key: "gh"}},
				{Name: "ANTHROPIC_API_KEY", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "static", Key: "anthropic"}},
			},
		})
		got := run("run-secretenv", rev.Name, func(r *aktisv1alpha2.AgentRun) {
			r.Spec.SecretEnv = []aktisv1alpha2.SecretEnvVar{{Name: "GITHUB_TOKEN", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "per-run", Key: "gh"}}}
		})
		refs := map[string]string{}
		for _, e := range jobOf(got).Spec.Template.Spec.Containers[0].Env {
			if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
				refs[e.Name] = e.ValueFrom.SecretKeyRef.Name
			}
		}
		Expect(refs).To(HaveKeyWithValue("GITHUB_TOKEN", "per-run"))
		Expect(refs).To(HaveKeyWithValue("ANTHROPIC_API_KEY", "static"))
	})

	It("mounts the revision's skills from its skills ConfigMap", func() {
		rev := &aktisv1alpha2.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: "run-agent-dddddddddd", Namespace: "default"},
			Spec: aktisv1alpha2.AgentRevisionSpec{
				Agent:   aktisv1alpha2.RevisionAgent{Name: agentName, UID: "u", Generation: 1},
				Runtime: aktisv1alpha2.RevisionRuntime{Name: "rt", Type: aktisv1alpha2.RuntimeTypeClaudeCode, Workload: &aktisv1alpha2.Workload{Image: "i", ServiceAccountName: "sa"}},
				Catalog: aktisv1alpha2.Catalog{Description: "d"},
				Access:  testAccess(),
				Skills: []aktisv1alpha2.RevisionSkill{
					{Name: "tdd", SkillRef: aktisv1alpha2.ObjectReference{Name: "tdd", Namespace: "default"}, Markdown: "# TDD", Path: "/etc/aktis/skills/tdd"},
					{Name: "bundle", SkillRef: aktisv1alpha2.ObjectReference{Name: "bundle", Namespace: "default"}, Files: []string{"SKILL.md", "refs/api.md"}, Path: "/etc/aktis/skills/bundle"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, rev)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, rev) })
		rev.Status.SkillsConfigMap = rev.Name + "-skills"
		markReady(rev)

		pod := jobOf(run("run-skills", rev.Name, nil)).Spec.Template.Spec
		Expect(pod.Volumes).To(HaveLen(3))
		Expect(pod.Volumes[1].ConfigMap.Name).To(Equal("run-agent-dddddddddd-skills"))
		Expect(pod.Volumes[1].ConfigMap.Items).To(Equal([]corev1.KeyToPath{{Key: "s0-f0", Path: "SKILL.md"}}))
		Expect(pod.Volumes[2].ConfigMap.Items).To(Equal([]corev1.KeyToPath{{Key: "s1-f0", Path: "SKILL.md"}, {Key: "s1-f1", Path: "refs/api.md"}}))
		Expect(pod.Containers[0].VolumeMounts).To(ContainElement(corev1.VolumeMount{Name: pod.Volumes[2].Name, MountPath: "/etc/aktis/skills/bundle", ReadOnly: true}))
	})

	It("fails a run whose revision is missing, of another agent, or for the builtin runtime", func() {
		got := run("run-norev", "no-such-revision", nil)
		Expect(got.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		Expect(got.Status.Conditions[0].Reason).To(Equal("RevisionNotFound"))

		other := createReadyRevision(ctx, "other-agent-eeeeeeeeee", "other-agent", nil)
		got = run("run-mismatch", other.Name, nil)
		Expect(got.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		Expect(got.Status.Conditions[0].Reason).To(Equal("RevisionAgentMismatch"))

		builtin := &aktisv1alpha2.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: "run-agent-ffffffffff", Namespace: "default"},
			Spec: aktisv1alpha2.AgentRevisionSpec{
				Agent:   aktisv1alpha2.RevisionAgent{Name: agentName, UID: "u", Generation: 1},
				Runtime: aktisv1alpha2.RevisionRuntime{Name: "builtin", Type: aktisv1alpha2.RuntimeTypeBuiltin},
				Catalog: aktisv1alpha2.Catalog{Description: "d"},
				Access:  testAccess(),
			},
		}
		Expect(k8sClient.Create(ctx, builtin)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, builtin) })
		markReady(builtin)
		got = run("run-builtin", builtin.Name, nil)
		Expect(got.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		Expect(got.Status.Conditions[0].Reason).To(Equal("NoPodRuntime"))
	})

	It("waits, without failing, for a revision that is not Ready yet", func() {
		rev := &aktisv1alpha2.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: "run-agent-0000000000", Namespace: "default"},
			Spec: aktisv1alpha2.AgentRevisionSpec{
				Agent:   aktisv1alpha2.RevisionAgent{Name: agentName, UID: "u", Generation: 1},
				Runtime: aktisv1alpha2.RevisionRuntime{Name: "rt", Type: aktisv1alpha2.RuntimeTypeOpencode, Workload: &aktisv1alpha2.Workload{Image: "i", ServiceAccountName: "sa"}},
				Catalog: aktisv1alpha2.Catalog{Description: "d"},
				Access:  testAccess(),
			},
		}
		Expect(k8sClient.Create(ctx, rev)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, rev) })
		got := run("run-waiting", rev.Name, nil)
		Expect(got.Status.Phase).To(BeEmpty())
		Expect(got.Status.JobName).To(BeEmpty())
	})

	It("fails a run whose revision's skills ConfigMap was refused", func() {
		rev := &aktisv1alpha2.AgentRevision{
			ObjectMeta: metav1.ObjectMeta{Name: "run-agent-2222222222", Namespace: "default"},
			Spec: aktisv1alpha2.AgentRevisionSpec{
				Agent:   aktisv1alpha2.RevisionAgent{Name: agentName, UID: "u", Generation: 1},
				Runtime: aktisv1alpha2.RevisionRuntime{Name: "rt", Type: aktisv1alpha2.RuntimeTypeOpencode, Workload: &aktisv1alpha2.Workload{Image: "i", ServiceAccountName: "sa"}},
				Catalog: aktisv1alpha2.Catalog{Description: "d"},
				Access:  testAccess(),
			},
		}
		Expect(k8sClient.Create(ctx, rev)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, rev) })
		meta.SetStatusCondition(&rev.Status.Conditions, metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionFalse, Reason: reasonSkillsConfigMapFailed, Message: "too large"})
		Expect(k8sClient.Status().Update(ctx, rev)).To(Succeed())
		got := run("run-badskills", rev.Name, nil)
		Expect(got.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		Expect(got.Status.Conditions[0].Reason).To(Equal("RevisionNotReady"))
		Expect(got.Status.JobName).To(BeEmpty())
	})

	It("refuses to change revisionRef or a revision's spec", func() {
		rev := createReadyRevision(ctx, "run-agent-1111111111", agentName, nil)
		got := run("run-immutable", rev.Name, nil)
		got.Spec.RevisionRef = "something-else"
		err := k8sClient.Update(ctx, got)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("revisionRef is immutable"))

		rev.Spec.SystemPrompt = "changed"
		err = k8sClient.Update(ctx, rev)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("immutable"))
	})
})

// Regression: a run whose Job has vanished must actually REACH a terminal
// phase. markFailed once omitted LastTransitionTime, which the schema
// requires, so every status update was rejected and the run stayed Running
// forever. Needs a real API server: only schema validation catches it.
var _ = Describe("AgentRun Controller reaching a terminal phase when its Job is gone", func() {
	const runName = "orphaned-run"
	ctx := context.Background()
	key := types.NamespacedName{Name: runName, Namespace: "default"}

	BeforeEach(func() {
		rev := createReadyRevision(ctx, "orphan-agent-2222222222", "orphan-agent", nil)
		run := &aktisv1alpha2.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: "default"},
			Spec: aktisv1alpha2.AgentRunSpec{
				AgentRef: "orphan-agent", RevisionRef: rev.Name, Goal: "do the thing", Callback: testAgentCallback(),
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, run) })
		// The wedged state: mid-flight, pointing at a Job that does not exist.
		run.Status.Phase = aktisv1alpha2.AgentRunPhaseRunning
		run.Status.JobName = "agentrun-" + runName
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())
	})

	It("marks the run Failed and persists the condition, instead of erroring forever", func() {
		reconciler := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())

		var updated aktisv1alpha2.AgentRun
		Expect(k8sClient.Get(ctx, key, &updated)).To(Succeed())
		Expect(updated.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		Expect(updated.Status.Message).To(ContainSubstring("no longer exists"))
		Expect(updated.Status.Conditions).To(HaveLen(1))
		Expect(updated.Status.Conditions[0].Reason).To(Equal("JobMissing"))
		Expect(updated.Status.Conditions[0].LastTransitionTime.IsZero()).To(BeFalse())
	})

	It("does not accumulate duplicate conditions when marked failed more than once", func() {
		reconciler := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())

		var again aktisv1alpha2.AgentRun
		Expect(k8sClient.Get(ctx, key, &again)).To(Succeed())
		again.Status.Phase = aktisv1alpha2.AgentRunPhaseRunning
		Expect(k8sClient.Status().Update(ctx, &again)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())

		var final aktisv1alpha2.AgentRun
		Expect(k8sClient.Get(ctx, key, &final)).To(Succeed())
		Expect(final.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		Expect(final.Status.Conditions).To(HaveLen(1))
	})
})
