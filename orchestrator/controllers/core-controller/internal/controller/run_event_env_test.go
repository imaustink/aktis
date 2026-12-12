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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	toolv1alpha1 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha1"
)

// A ToolRun's event-trigger fields reach its container as env
// (docs/event-triggers.md §6); an AgentRun's stay out of it, since its agent
// gets them in the run's `config` (docs/adr/0065 §3). Through the real
// reconcilers rather than the helpers alone.
var _ = Describe("Run event env", func() {
	ctx := context.Background()

	callback := toolv1alpha1.ToolRunCallback{
		URL:       "http://callback.test:8080/callback/wf/run",
		SecretRef: toolv1alpha1.SecretKeySelector{Name: "callback-secret", Key: "secret"},
	}

	envOf := func(job *batchv1.Job) map[string]string {
		out := map[string]string{}
		for _, e := range job.Spec.Template.Spec.Containers[0].Env {
			out[e.Name] = e.Value
		}
		return out
	}

	// envtest runs no garbage collector, so the owned Job is removed by hand.
	jobFor := func(name string) *batchv1.Job {
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &job)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground))
		})
		return &job
	}

	Context("an AgentRun", func() {
		const agentName = "event-env-agent"

		BeforeEach(func() {
			agent := &toolv1alpha1.Agent{
				ObjectMeta: metav1.ObjectMeta{Name: agentName, Namespace: "default"},
				Spec: toolv1alpha1.AgentSpec{
					Description:  "event env agent",
					Input:        "a goal",
					Output:       "a result",
					AllowedRoles: []string{"reader"},
					Image:        "example.com/agent:latest",
				},
			}
			Expect(k8sClient.Create(ctx, agent)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, agent) })
		})

		reconcileRun := func(run *toolv1alpha1.AgentRun) map[string]string {
			Expect(k8sClient.Create(ctx, run)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, run) })

			r := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: run.Name, Namespace: "default"}})
			Expect(err).NotTo(HaveOccurred())
			// An AgentRun's Job is named after the run itself.
			return envOf(jobFor(run.Name))
		}

		// docs/adr/0065 §3: the pod's env is bootstrap only. The run's
		// settings reach the agent in its workflow's `config`, and the goal as
		// the first `prompt`; they stay on the AgentRun as a record.
		It("keeps the run's settings out of the env", func() {
			env := reconcileRun(&toolv1alpha1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: "agentrun-event-env", Namespace: "default"},
				Spec: toolv1alpha1.AgentRunSpec{
					AgentRef:       agentName,
					Goal:           "review the pull request",
					Callback:       callback,
					ReadOnly:       true,
					Params:         map[string]string{"repo": "o/r", "number": "7"},
					Outcome:        toolv1alpha1.RunOutcomeCoordination,
					IdentityMode:   toolv1alpha1.IdentityModeHybrid,
					ContentCapture: "content",
					Launch: &toolv1alpha1.AgentRunLaunch{
						EntryPoint: "chat",
						LaunchedBy: "openwebui:abc",
						Credentials: []toolv1alpha1.LaunchCredential{
							{Provider: "github", Read: "caller", Write: "agent"},
						},
					},
				},
			})
			for _, name := range []string{
				"AGENT_GOAL", "AGENT_RUN_ID", "AGENT_READ_ONLY", "AGENT_PARAMS", "AGENT_OUTCOME",
				"AGENT_IDENTITY_MODE", "AGENT_TRACE_CONTENT", "AKTIS_SKILLS_DIR",
				"RECIPE_TRANSPORT", "RECIPE_CALLBACK_URL", "RECIPE_CALLBACK_SECRET",
			} {
				Expect(env).NotTo(HaveKey(name))
			}
			Expect(env).To(HaveKeyWithValue("AKTIS_CALLBACK_URL", callback.URL))
			Expect(env).To(HaveKey("AKTIS_CALLBACK_SECRET"))
			Expect(env).To(HaveKeyWithValue("AKTIS_RUN_ID", "agentrun-event-env"))
			Expect(env).NotTo(HaveKey("OTEL_EXPORTER_OTLP_ENDPOINT"), "no telemetry unless the engine set it")
		})

		It("admits spec.outcome plan (docs/adr/0055)", func() {
			reconcileRun(&toolv1alpha1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: "agentrun-outcome-plan", Namespace: "default"},
				Spec: toolv1alpha1.AgentRunSpec{
					AgentRef: agentName,
					Goal:     "plan the issue",
					Callback: callback,
					ReadOnly: true,
					Outcome:  toolv1alpha1.RunOutcomePlan,
				},
			})
		})

		It("exports the run's telemetry into the launching turn's trace (docs/adr/0050 §3c)", func() {
			const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
			run := &toolv1alpha1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: "agentrun-telemetry", Namespace: "default"},
				Spec: toolv1alpha1.AgentRunSpec{
					AgentRef: agentName, Goal: "g", Callback: callback,
					Telemetry: &toolv1alpha1.AgentRunTelemetry{OTLPEndpoint: "http://t-otel-collector:4318"},
					Launch:    &toolv1alpha1.AgentRunLaunch{Traceparent: tp, TraceID: "4bf92f3577b34da6a3ce929d0e0e4736"},
				},
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, run) })
			r := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: run.Name, Namespace: "default"}})
			Expect(err).NotTo(HaveOccurred())
			env := envOf(jobFor(run.Name))
			Expect(env).To(HaveKeyWithValue("OTEL_EXPORTER_OTLP_ENDPOINT", "http://t-otel-collector:4318"))
			Expect(env).To(HaveKeyWithValue("OTEL_SERVICE_NAME", agentName))
			Expect(env).To(HaveKeyWithValue("TRACEPARENT", tp))
			// opencode ignores TRACEPARENT; the resource attributes still join it.
			Expect(env).To(HaveKeyWithValue("OTEL_RESOURCE_ATTRIBUTES",
				"aktis.agent="+agentName+",aktis.agent_run=agentrun-telemetry,aktis.trace_id=4bf92f3577b34da6a3ce929d0e0e4736"))
		})

		It("refuses to change spec.launch once set", func() {
			run := &toolv1alpha1.AgentRun{
				ObjectMeta: metav1.ObjectMeta{Name: "agentrun-launch-immutable", Namespace: "default"},
				Spec: toolv1alpha1.AgentRunSpec{
					AgentRef: agentName,
					Goal:     "review the pull request",
					Callback: callback,
					Launch:   &toolv1alpha1.AgentRunLaunch{LaunchedBy: "openwebui:abc"},
				},
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, run) })

			run.Spec.Launch.LaunchedBy = "openwebui:someone-else"
			err := k8sClient.Update(ctx, run)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("launch is immutable"))
		})
	})

	Context("a ToolRun", func() {
		const toolName = "event-env-tool"

		BeforeEach(func() {
			tool := &toolv1alpha1.Tool{
				ObjectMeta: metav1.ObjectMeta{Name: toolName, Namespace: "default"},
				Spec: toolv1alpha1.ToolSpec{
					Description:        "event env tool",
					Input:              "params",
					Output:             "a result",
					AllowedRoles:       []string{"reader"},
					Image:              "example.com/tool:latest",
					ServiceAccountName: "tool",
					Env:                []toolv1alpha1.EnvVar{{Name: "STATIC", Value: "kept"}},
				},
			}
			Expect(k8sClient.Create(ctx, tool)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, tool) })
		})

		launch := func(name string, readOnly bool) map[string]string {
			run := &toolv1alpha1.ToolRun{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec: toolv1alpha1.ToolRunSpec{
					ToolRef:  toolName,
					Callback: callback,
					ReadOnly: readOnly,
				},
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, run) })

			r := &ToolRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: "default"}})
			Expect(err).NotTo(HaveOccurred())
			return envOf(jobFor("toolrun-" + name))
		}

		It("carries readOnly as TOOL_READ_ONLY alongside the Tool's static env", func() {
			env := launch("event-env-ro", true)
			Expect(env).To(HaveKeyWithValue("TOOL_READ_ONLY", "true"))
			Expect(env).To(HaveKeyWithValue("STATIC", "kept"))
		})

		It("does not set TOOL_READ_ONLY when the run is not read-only", func() {
			env := launch("event-env-rw", false)
			Expect(env).NotTo(HaveKey("TOOL_READ_ONLY"))
			Expect(env).To(HaveKeyWithValue("STATIC", "kept"))
		})
	})
})
