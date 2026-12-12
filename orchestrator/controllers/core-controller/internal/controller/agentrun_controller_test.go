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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	toolv1alpha1 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha1"
)

var _ = Describe("AgentRun Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: "default", // TODO(user):Modify as needed
		}
		agentrun := &toolv1alpha1.AgentRun{}
		agentName := fmt.Sprintf("%s-agent", resourceName)

		BeforeEach(func() {
			By("creating the referenced Agent")
			agent := &toolv1alpha1.Agent{
				ObjectMeta: metav1.ObjectMeta{Name: agentName, Namespace: "default"},
				Spec: toolv1alpha1.AgentSpec{
					Description:        "test agent",
					Input:              "a natural-language goal",
					Output:             "a final response payload",
					AllowedRoles:       []string{"reader"},
					Image:              "example.com/agent-loop:latest",
					ServiceAccountName: "agent-loop",
				},
			}
			Expect(k8sClient.Create(ctx, agent)).To(Succeed())

			By("creating the custom resource for the Kind AgentRun")
			err := k8sClient.Get(ctx, typeNamespacedName, agentrun)
			if err != nil && errors.IsNotFound(err) {
				resource := &toolv1alpha1.AgentRun{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: "default",
					},
					Spec: toolv1alpha1.AgentRunSpec{
						AgentRef: agentName,
						Goal:     "extract and refine the recipe at https://example.com/recipe",
						Callback: toolv1alpha1.ToolRunCallback{
							URL: "http://agent-orchestrator-callback.default.svc.cluster.local:8080",
							SecretRef: toolv1alpha1.SecretKeySelector{
								Name: "agent-orchestrator-secrets",
								Key:  "AGENT_CALLBACK_SECRET",
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			// TODO(user): Cleanup logic after each test, like removing the resource instance.
			resource := &toolv1alpha1.AgentRun{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance AgentRun")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())

			By("Cleanup the referenced Agent")
			agent := &toolv1alpha1.Agent{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: agentName, Namespace: "default"}, agent)).To(Succeed())
			Expect(k8sClient.Delete(ctx, agent)).To(Succeed())
		})
		It("should successfully reconcile the resource", func() {
			By("Reconciling the created resource")
			controllerReconciler := &AgentRunReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}

			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{
				NamespacedName: typeNamespacedName,
			})
			Expect(err).NotTo(HaveOccurred())

			By("creating an owned Job whose env is only the runtime contract's bootstrap values")
			var updated toolv1alpha1.AgentRun
			Expect(k8sClient.Get(ctx, typeNamespacedName, &updated)).To(Succeed())
			Expect(updated.Status.Phase).To(Equal(toolv1alpha1.ToolRunPhasePending))
			Expect(updated.Status.JobName).NotTo(BeEmpty())

			var job batchv1.Job
			jobKey := types.NamespacedName{Name: updated.Status.JobName, Namespace: "default"}
			Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
			Expect(job.OwnerReferences).To(HaveLen(1))
			Expect(job.OwnerReferences[0].Name).To(Equal(resourceName))

			container := job.Spec.Template.Spec.Containers[0]
			// The goal is not in the env or args: the workflow sends it as the
			// first prompt after the agent's ready (docs/adr/0065 §3).
			Expect(container.Args).To(BeEmpty())
			expectEnv := func(name, value string) {
				for _, e := range container.Env {
					if e.Name == name {
						Expect(e.Value).To(Equal(value), "env var %s", name)
						return
					}
				}
				Fail("env var not found: " + name)
			}
			expectEnv("AKTIS_RUN_ID", resourceName)
			// The agent's channel to its workflow is the run's HTTP callback
			// (docs/adr/0064): AKTIS_CALLBACK_URL plus the HMAC secret by ref.
			expectEnv("AKTIS_CALLBACK_URL", "http://agent-orchestrator-callback.default.svc.cluster.local:8080")
			var secretEnv *corev1.EnvVar
			for i := range container.Env {
				switch container.Env[i].Name {
				case "AKTIS_CALLBACK_SECRET":
					secretEnv = &container.Env[i]
				case "AGENT_GOAL", "AGENT_RUN_ID", "RECIPE_TRANSPORT", "RECIPE_CALLBACK_URL", "RECIPE_CALLBACK_SECRET":
					Fail("pre-0065 env var still injected: " + container.Env[i].Name)
				case "AGENT_NATS_URL", "AGENT_NATS_SUBJECT_PREFIX", "RECIPE_NATS_URL", "RECIPE_NATS_SUBJECT":
					Fail("NATS env var still injected: " + container.Env[i].Name)
				}
			}
			Expect(secretEnv).NotTo(BeNil())
			Expect(secretEnv.ValueFrom.SecretKeyRef.Name).To(Equal("agent-orchestrator-secrets"))
			Expect(secretEnv.ValueFrom.SecretKeyRef.Key).To(Equal("AGENT_CALLBACK_SECRET"))
			Expect(*container.SecurityContext.ReadOnlyRootFilesystem).To(BeTrue())
			Expect(*container.SecurityContext.AllowPrivilegeEscalation).To(BeFalse())
		})

		It("fails an AgentRun that still asks for the removed NATS callback transport (docs/adr/0064)", func() {
			natsRunName := fmt.Sprintf("%s-nats-run", resourceName)
			natsRunKey := types.NamespacedName{Name: natsRunName, Namespace: "default"}
			natsRun := &toolv1alpha1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: natsRunName, Namespace: "default"},
				Spec: toolv1alpha1.AgentRunSpec{
					AgentRef: agentName,
					Goal:     "anything",
					Callback: toolv1alpha1.ToolRunCallback{
						NatsSubject: "agent.callbacks." + natsRunName, //nolint:staticcheck // deprecated on purpose
						NatsUrl:     "nats://nats:4222",               //nolint:staticcheck // deprecated on purpose
					},
				},
			}
			Expect(k8sClient.Create(ctx, natsRun)).To(Succeed())
			defer func() {
				Expect(k8sClient.Delete(ctx, natsRun)).To(Succeed())
			}()

			controllerReconciler := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: natsRunKey})
			Expect(err).NotTo(HaveOccurred())

			var updated toolv1alpha1.AgentRun
			Expect(k8sClient.Get(ctx, natsRunKey, &updated)).To(Succeed())
			Expect(updated.Status.Phase).To(Equal(toolv1alpha1.ToolRunPhaseFailed))
			Expect(updated.Status.JobName).To(BeEmpty(), "no Job may be created for a NATS run")
			Expect(updated.Status.Message).To(ContainSubstring("NATS callback transport was removed"))
			Expect(updated.Status.Message).To(ContainSubstring("callback.url"))
			Expect(updated.Status.Conditions).To(HaveLen(1))
			Expect(updated.Status.Conditions[0].Reason).To(Equal(natsTransportRemovedReason))
		})

		It("merges AgentRun.Spec.SecretEnv over the Agent template's static secretEnv by name (docs/adr/0022)", func() {
			By("creating an Agent with a static secretEnv entry")
			identityAgentName := fmt.Sprintf("%s-identity-agent", resourceName)
			identityAgent := &toolv1alpha1.Agent{
				ObjectMeta: metav1.ObjectMeta{Name: identityAgentName, Namespace: "default"},
				Spec: toolv1alpha1.AgentSpec{
					Description:        "identity-linked test agent",
					Input:              "a natural-language goal",
					Output:             "a final response payload",
					AllowedRoles:       []string{"reader"},
					Image:              "example.com/agent-loop:latest",
					ServiceAccountName: "agent-loop",
					IdentityProviders:  []string{"github"},
					SecretEnv: []toolv1alpha1.SecretEnvVar{
						{
							Name: "GITHUB_TOKEN",
							SecretRef: toolv1alpha1.SecretKeySelector{
								Name: "opencode-swe-secrets",
								Key:  "GITHUB_TOKEN",
							},
						},
						{
							Name: "ANTHROPIC_API_KEY",
							SecretRef: toolv1alpha1.SecretKeySelector{
								Name: "opencode-swe-secrets",
								Key:  "ANTHROPIC_API_KEY",
							},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, identityAgent)).To(Succeed())
			defer func() {
				Expect(k8sClient.Delete(ctx, identityAgent)).To(Succeed())
			}()

			By("creating an AgentRun with a per-run SecretEnv override for the same GITHUB_TOKEN key")
			identityRunName := fmt.Sprintf("%s-identity-run", resourceName)
			identityRunKey := types.NamespacedName{Name: identityRunName, Namespace: "default"}
			identityRun := &toolv1alpha1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: identityRunName, Namespace: "default"},
				Spec: toolv1alpha1.AgentRunSpec{
					AgentRef: identityAgentName,
					Goal:     "open a PR as the linked user",
					Callback: toolv1alpha1.ToolRunCallback{
						URL: "http://agent-orchestrator-callback.default.svc.cluster.local:8080",
						SecretRef: toolv1alpha1.SecretKeySelector{
							Name: "agent-orchestrator-secrets",
							Key:  "AGENT_CALLBACK_SECRET",
						},
					},
					SecretEnv: []toolv1alpha1.SecretEnvVar{
						{
							Name: "GITHUB_TOKEN",
							SecretRef: toolv1alpha1.SecretKeySelector{
								Name: identityRunName + "-identity",
								Key:  "GITHUB_TOKEN",
							},
						},
					},
				},
			}
			Expect(k8sClient.Create(ctx, identityRun)).To(Succeed())
			defer func() {
				Expect(k8sClient.Delete(ctx, identityRun)).To(Succeed())
			}()

			By("reconciling the AgentRun")
			controllerReconciler := &AgentRunReconciler{
				Client: k8sClient,
				Scheme: k8sClient.Scheme(),
			}
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: identityRunKey})
			Expect(err).NotTo(HaveOccurred())

			var updated toolv1alpha1.AgentRun
			Expect(k8sClient.Get(ctx, identityRunKey, &updated)).To(Succeed())
			Expect(updated.Status.JobName).NotTo(BeEmpty())

			var job batchv1.Job
			jobKey := types.NamespacedName{Name: updated.Status.JobName, Namespace: "default"}
			Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())

			container := job.Spec.Template.Spec.Containers[0]
			findEnv := func(name string) *corev1.EnvVar {
				for i := range container.Env {
					if container.Env[i].Name == name {
						return &container.Env[i]
					}
				}
				return nil
			}

			By("the AgentRun-level GITHUB_TOKEN entry winning over the Agent's static one")
			githubTokenEnv := findEnv("GITHUB_TOKEN")
			Expect(githubTokenEnv).NotTo(BeNil())
			Expect(githubTokenEnv.ValueFrom).NotTo(BeNil())
			Expect(githubTokenEnv.ValueFrom.SecretKeyRef).NotTo(BeNil())
			Expect(githubTokenEnv.ValueFrom.SecretKeyRef.Name).To(Equal(identityRunName + "-identity"))
			Expect(githubTokenEnv.ValueFrom.SecretKeyRef.Key).To(Equal("GITHUB_TOKEN"))

			By("the Agent's static ANTHROPIC_API_KEY entry passing through unchanged")
			anthropicEnv := findEnv("ANTHROPIC_API_KEY")
			Expect(anthropicEnv).NotTo(BeNil())
			Expect(anthropicEnv.ValueFrom).NotTo(BeNil())
			Expect(anthropicEnv.ValueFrom.SecretKeyRef).NotTo(BeNil())
			Expect(anthropicEnv.ValueFrom.SecretKeyRef.Name).To(Equal("opencode-swe-secrets"))
			Expect(anthropicEnv.ValueFrom.SecretKeyRef.Key).To(Equal("ANTHROPIC_API_KEY"))
		})

		It("mounts the Agent's file-based skills into the run container (docs/adr/0051)", func() {
			By("creating an Agent with spec.skills, through the real CRD schema")
			skillsAgentName := fmt.Sprintf("%s-skills-agent", resourceName)
			skillsAgent := &toolv1alpha1.Agent{
				ObjectMeta: metav1.ObjectMeta{Name: skillsAgentName, Namespace: "default"},
				Spec: toolv1alpha1.AgentSpec{
					Description:        "skills test agent",
					Input:              "a natural-language goal",
					Output:             "a final response payload",
					AllowedRoles:       []string{"writer"},
					Image:              "example.com/agent-loop:latest",
					ServiceAccountName: "agent-loop",
					Skills: []toolv1alpha1.AgentSkill{{
						Name:          "tdd",
						ConfigMapName: "claude-code-skill-tdd",
						Files: []toolv1alpha1.SkillFile{
							{Key: "SKILL.md", Path: "SKILL.md"},
							{Key: "agents__openai.yaml", Path: "agents/openai.yaml"},
						},
					}},
				},
			}
			Expect(k8sClient.Create(ctx, skillsAgent)).To(Succeed())
			defer func() {
				Expect(k8sClient.Delete(ctx, skillsAgent)).To(Succeed())
			}()

			By("rejecting a skill name that isn't a DNS label at admission")
			bad := skillsAgent.DeepCopy()
			bad.ObjectMeta = metav1.ObjectMeta{Name: skillsAgentName + "-bad", Namespace: "default"}
			bad.Spec.Skills = []toolv1alpha1.AgentSkill{{Name: "../escape", ConfigMapName: "x"}}
			Expect(k8sClient.Create(ctx, bad)).NotTo(Succeed())

			skillsRunName := fmt.Sprintf("%s-skills-run", resourceName)
			skillsRunKey := types.NamespacedName{Name: skillsRunName, Namespace: "default"}
			skillsRun := &toolv1alpha1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: skillsRunName, Namespace: "default"},
				Spec: toolv1alpha1.AgentRunSpec{
					AgentRef: skillsAgentName,
					Goal:     "/tdd add a parser",
					Callback: testHTTPCallback,
				},
			}
			Expect(k8sClient.Create(ctx, skillsRun)).To(Succeed())
			defer func() {
				Expect(k8sClient.Delete(ctx, skillsRun)).To(Succeed())
			}()

			controllerReconciler := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			_, err := controllerReconciler.Reconcile(ctx, reconcile.Request{NamespacedName: skillsRunKey})
			Expect(err).NotTo(HaveOccurred())

			var updated toolv1alpha1.AgentRun
			Expect(k8sClient.Get(ctx, skillsRunKey, &updated)).To(Succeed())
			Expect(updated.Status.JobName).NotTo(BeEmpty())
			var job batchv1.Job
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: updated.Status.JobName, Namespace: "default"}, &job)).To(Succeed())

			pod := job.Spec.Template.Spec
			var skillVol *corev1.Volume
			for i := range pod.Volumes {
				if pod.Volumes[i].ConfigMap != nil && pod.Volumes[i].ConfigMap.Name == "claude-code-skill-tdd" {
					skillVol = &pod.Volumes[i]
				}
			}
			Expect(skillVol).NotTo(BeNil())
			Expect(skillVol.ConfigMap.Items).To(ContainElement(corev1.KeyToPath{Key: "agents__openai.yaml", Path: "agents/openai.yaml"}))
			Expect(pod.Containers[0].VolumeMounts).To(ContainElement(corev1.VolumeMount{
				Name: skillVol.Name, MountPath: "/etc/aktis/skills/tdd", ReadOnly: true,
			}))
			// The agent learns the paths from its `config` (docs/adr/0065 §3).
			for _, e := range pod.Containers[0].Env {
				Expect(e.Name).NotTo(Equal("AKTIS_SKILLS_DIR"))
			}
		})
	})
})

// Regression: a run whose Job has vanished must actually REACH a terminal
// phase.
//
// markFailed hand-built its condition and appended it, omitting
// LastTransitionTime -- which the CRD schema requires. Every status update it
// attempted was rejected ("status.conditions[0].lastTransitionTime: Required
// value"), so the run stayed Running, was re-reconciled every few minutes,
// failed identically, and never became eligible for the retention sweep (which
// only reclaims terminal runs). Production held three AgentRuns and a ToolRun
// wedged this way for two days.
//
// It needs a real API server to catch: only schema validation rejects the
// update, so this could not have been caught by a fake client.
var _ = Describe("AgentRun Controller reaching a terminal phase when its Job is gone", func() {
	const runName = "orphaned-run"
	const agentName = "orphan-agent"
	ctx := context.Background()
	key := types.NamespacedName{Name: runName, Namespace: "default"}

	BeforeEach(func() {
		agent := &toolv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: agentName, Namespace: "default"},
			Spec: toolv1alpha1.AgentSpec{
				Description:        "orphan-run test agent",
				Input:              "a natural-language goal",
				Output:             "a final response payload",
				AllowedRoles:       []string{"reader"},
				Image:              "ghcr.io/example/agent:latest",
				ServiceAccountName: "default",
			},
		}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())

		run := &toolv1alpha1.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: "default"},
			Spec:       toolv1alpha1.AgentRunSpec{AgentRef: agentName, Goal: "do the thing"},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())
		// The wedged state: mid-flight, pointing at a Job that does not exist.
		run.Status.Phase = toolv1alpha1.ToolRunPhaseRunning
		run.Status.JobName = "agentrun-" + runName
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())
	})

	AfterEach(func() {
		run := &toolv1alpha1.AgentRun{}
		if err := k8sClient.Get(ctx, key, run); err == nil {
			Expect(k8sClient.Delete(ctx, run)).To(Succeed())
		}
		agent := &toolv1alpha1.Agent{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: agentName, Namespace: "default"}, agent); err == nil {
			Expect(k8sClient.Delete(ctx, agent)).To(Succeed())
		}
	})

	It("marks the run Failed and persists the condition, instead of erroring forever", func() {
		reconciler := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}

		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())

		var updated toolv1alpha1.AgentRun
		Expect(k8sClient.Get(ctx, key, &updated)).To(Succeed())
		Expect(updated.Status.Phase).To(Equal(toolv1alpha1.ToolRunPhaseFailed))
		Expect(updated.Status.Message).To(ContainSubstring("no longer exists"))
		Expect(updated.Status.Conditions).To(HaveLen(1))
		Expect(updated.Status.Conditions[0].Type).To(Equal("Ready"))
		Expect(updated.Status.Conditions[0].Reason).To(Equal("JobMissing"))
		// The field whose absence wedged this in production.
		Expect(updated.Status.Conditions[0].LastTransitionTime.IsZero()).To(BeFalse())
	})

	It("does not accumulate duplicate conditions when marked failed more than once", func() {
		reconciler := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}

		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())

		// Put it back mid-flight and fail it again. `conditions` is a map-list
		// keyed by type, so a second "Ready" entry would be rejected outright --
		// the second way appending raw could wedge a run.
		var again toolv1alpha1.AgentRun
		Expect(k8sClient.Get(ctx, key, &again)).To(Succeed())
		again.Status.Phase = toolv1alpha1.ToolRunPhaseRunning
		Expect(k8sClient.Status().Update(ctx, &again)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())

		var final toolv1alpha1.AgentRun
		Expect(k8sClient.Get(ctx, key, &final)).To(Succeed())
		Expect(final.Status.Phase).To(Equal(toolv1alpha1.ToolRunPhaseFailed))
		Expect(final.Status.Conditions).To(HaveLen(1))
	})
})
