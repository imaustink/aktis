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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	corev1alpha1 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha1"
)

// statusWriteCounter counts status writes. The API server does not bump
// resourceVersion for a byte-identical update, so only counting the calls
// shows whether a reconcile skipped one.
type statusWriteCounter struct {
	client.Client
	writes *int
}

func (c statusWriteCounter) Status() client.SubResourceWriter {
	return countingStatusWriter{SubResourceWriter: c.Client.Status(), writes: c.writes}
}

type countingStatusWriter struct {
	client.SubResourceWriter
	writes *int
}

func (w countingStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	*w.writes++
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func (w countingStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	*w.writes++
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

var _ = Describe("EventTrigger Controller", func() {
	ctx := context.Background()

	// One of each referable kind, shared by every case below.
	const (
		sourceName = "trigger-test-source"
		skillName  = "trigger-test-skill"
		agentName  = "trigger-test-agent"
		toolName   = "trigger-test-tool"
	)

	BeforeEach(func() {
		Expect(k8sClient.Create(ctx, cronSource(sourceName, "0 7 * * *"))).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1alpha1.Skill{
			ObjectMeta: metav1.ObjectMeta{Name: skillName, Namespace: "default"},
			Spec:       corev1alpha1.SkillSpec{Description: "test skill", Markdown: "# Test"},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: agentName, Namespace: "default"},
			Spec: corev1alpha1.AgentSpec{
				Description:  "test agent",
				Input:        "a goal",
				Output:       "a result",
				AllowedRoles: []string{"reader"},
				Image:        "example.com/agent:latest",
			},
		})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1alpha1.Tool{
			ObjectMeta: metav1.ObjectMeta{Name: toolName, Namespace: "default"},
			Spec: corev1alpha1.ToolSpec{
				Description:        "test tool",
				Input:              "params",
				Output:             "a result",
				AllowedRoles:       []string{"reader"},
				Image:              "example.com/tool:latest",
				ServiceAccountName: "tool",
			},
		})).To(Succeed())
	})

	AfterEach(func() {
		key := func(name string) types.NamespacedName {
			return types.NamespacedName{Name: name, Namespace: "default"}
		}
		var source corev1alpha1.EventSource
		if k8sClient.Get(ctx, key(sourceName), &source) == nil {
			Expect(k8sClient.Delete(ctx, &source)).To(Succeed())
		}
		var skill corev1alpha1.Skill
		Expect(k8sClient.Get(ctx, key(skillName), &skill)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &skill)).To(Succeed())
		var agent corev1alpha1.Agent
		Expect(k8sClient.Get(ctx, key(agentName), &agent)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &agent)).To(Succeed())
		var tool corev1alpha1.Tool
		Expect(k8sClient.Get(ctx, key(toolName), &tool)).To(Succeed())
		Expect(k8sClient.Delete(ctx, &tool)).To(Succeed())
	})

	// readyAfterReconcile creates the trigger, reconciles it once, and returns
	// its Ready condition.
	readyAfterReconcile := func(trigger *corev1alpha1.EventTrigger) *metav1.Condition {
		Expect(k8sClient.Create(ctx, trigger)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, trigger) })

		r := &EventTriggerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		key := types.NamespacedName{Name: trigger.Name, Namespace: "default"}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())

		var got corev1alpha1.EventTrigger
		Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
		cond := meta.FindStatusCondition(got.Status.Conditions, eventTriggerConditionReady)
		Expect(cond).NotTo(BeNil())
		return cond
	}

	validTrigger := func(name string) *corev1alpha1.EventTrigger {
		return &corev1alpha1.EventTrigger{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: corev1alpha1.EventTriggerSpec{
				SourceRef: sourceName,
				Match: corev1alpha1.EventTriggerMatch{
					CEL: `headers["x-github-event"] == "pull_request" && body.action == "labeled"`,
				},
				Params: map[string]string{
					"repo":   "body.repository.full_name",
					"number": "body.pull_request.number",
				},
				Target: corev1alpha1.EventTriggerTarget{
					AgentRef:       agentName,
					ReadOnly:       true,
					PromptTemplate: "Review {{repo}}#{{number}}",
				},
			},
		}
	}

	It("is Ready when its CEL compiles and every ref resolves", func() {
		cond := readyAfterReconcile(validTrigger("ready-agent"))
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		Expect(cond.Reason).To(Equal("Resolved"))
	})

	It("does not write status when a reconcile changes nothing", func() {
		trigger := validTrigger("no-op-status")
		readyAfterReconcile(trigger)

		key := types.NamespacedName{Name: trigger.Name, Namespace: "default"}
		writes := 0
		r := &EventTriggerReconciler{Client: statusWriteCounter{Client: k8sClient, writes: &writes}, Scheme: k8sClient.Scheme()}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(writes).To(BeZero())

		// A change that DOES move the verdict is still written.
		var got corev1alpha1.EventTrigger
		Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
		got.Spec.Target = corev1alpha1.EventTriggerTarget{AgentRef: "no-such-agent", PromptTemplate: "x"}
		Expect(k8sClient.Update(ctx, &got)).To(Succeed())
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(writes).To(Equal(1))
	})

	It("stamps the Ready condition with the generation it checked", func() {
		trigger := validTrigger("observed-generation")
		cond := readyAfterReconcile(trigger)
		key := types.NamespacedName{Name: trigger.Name, Namespace: "default"}

		var got corev1alpha1.EventTrigger
		Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
		Expect(cond.ObservedGeneration).To(Equal(got.Generation))

		// A spec edit bumps the generation; until the next reconcile the
		// condition is stale, which is what the engines check for.
		got.Spec.Target.PromptTemplate = "Edited {{repo}}"
		Expect(k8sClient.Update(ctx, &got)).To(Succeed())
		Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
		stale := meta.FindStatusCondition(got.Status.Conditions, eventTriggerConditionReady)
		Expect(stale.ObservedGeneration).To(BeNumerically("<", got.Generation))

		r := &EventTriggerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
		fresh := meta.FindStatusCondition(got.Status.Conditions, eventTriggerConditionReady)
		Expect(fresh.ObservedGeneration).To(Equal(got.Generation))
	})

	It("resolves skill, tool and orchestrator targets too", func() {
		skill := validTrigger("ready-skill")
		skill.Spec.Target = corev1alpha1.EventTriggerTarget{SkillRef: skillName, PromptTemplate: "go"}
		Expect(readyAfterReconcile(skill).Status).To(Equal(metav1.ConditionTrue))

		// toolRef needs no promptTemplate.
		tool := validTrigger("ready-tool")
		tool.Spec.Target = corev1alpha1.EventTriggerTarget{ToolRef: toolName}
		Expect(readyAfterReconcile(tool).Status).To(Equal(metav1.ConditionTrue))

		orch := validTrigger("ready-orchestrator")
		orch.Spec.SourceRef = ""
		orch.Spec.Match.CEL = ""
		orch.Spec.Target = corev1alpha1.EventTriggerTarget{
			Orchestrator:   &corev1alpha1.OrchestratorTarget{},
			PromptTemplate: "go",
		}
		Expect(readyAfterReconcile(orch).Status).To(Equal(metav1.ConditionTrue))
	})

	It("is InvalidCEL when match.cel does not compile", func() {
		trigger := validTrigger("bad-match")
		trigger.Spec.Match.CEL = `body.action ==`
		cond := readyAfterReconcile(trigger)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("InvalidCEL"))
		Expect(cond.Message).To(ContainSubstring("match.cel"))
	})

	It("is InvalidCEL when match.cel cannot yield a bool", func() {
		trigger := validTrigger("non-bool-match")
		trigger.Spec.Match.CEL = `source`
		cond := readyAfterReconcile(trigger)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("InvalidCEL"))
	})

	It("is InvalidCEL when a param does not compile", func() {
		trigger := validTrigger("bad-param")
		trigger.Spec.Params["broken"] = `request.body`
		cond := readyAfterReconcile(trigger)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("InvalidCEL"))
		Expect(cond.Message).To(ContainSubstring("params.broken"))
	})

	It("is SourceNotFound when sourceRef names no EventSource", func() {
		trigger := validTrigger("dangling-source")
		trigger.Spec.SourceRef = "no-such-source"
		cond := readyAfterReconcile(trigger)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("SourceNotFound"))
	})

	It("is TargetNotFound when the target names no resource", func() {
		agent := validTrigger("dangling-agent")
		agent.Spec.Target.AgentRef = "no-such-agent"
		cond := readyAfterReconcile(agent)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("TargetNotFound"))

		// An Agent's name is not a Tool: the ref is resolved against its own kind.
		tool := validTrigger("tool-named-like-agent")
		tool.Spec.Target = corev1alpha1.EventTriggerTarget{ToolRef: agentName}
		Expect(readyAfterReconcile(tool).Reason).To(Equal("TargetNotFound"))

		skill := validTrigger("dangling-skill")
		skill.Spec.Target = corev1alpha1.EventTriggerTarget{SkillRef: "no-such-skill", PromptTemplate: "go"}
		Expect(readyAfterReconcile(skill).Reason).To(Equal("TargetNotFound"))
	})

	It("is IdentityNotAllowed when its identity override is outside the Agent's allowedIdentities (docs/adr/0049)", func() {
		var agent corev1alpha1.Agent
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: agentName, Namespace: "default"}, &agent)).To(Succeed())
		agent.Spec.AllowedIdentities = []corev1alpha1.IdentityMode{corev1alpha1.IdentityModeHybrid}
		Expect(k8sClient.Update(ctx, &agent)).To(Succeed())

		denied := validTrigger("identity-denied")
		denied.Spec.Target.Identity = corev1alpha1.IdentityModeAgent
		cond := readyAfterReconcile(denied)
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("IdentityNotAllowed"))

		// The allowed mode on the same Agent is Ready: the check can fail
		// only for the override, not for the trigger's shape.
		allowed := validTrigger("identity-allowed")
		allowed.Spec.Target.Identity = corev1alpha1.IdentityModeHybrid
		Expect(readyAfterReconcile(allowed).Status).To(Equal(metav1.ConditionTrue))
	})

	It("is Ready with any identity override when the Agent sets no allowedIdentities", func() {
		trigger := validTrigger("identity-unrestricted")
		trigger.Spec.Target.Identity = corev1alpha1.IdentityModeDelegated
		Expect(readyAfterReconcile(trigger).Status).To(Equal(metav1.ConditionTrue))
	})

	It("rejects an identity override on a toolRef target at admission", func() {
		trigger := validTrigger("identity-on-tool")
		trigger.Spec.Target = corev1alpha1.EventTriggerTarget{ToolRef: toolName, Identity: corev1alpha1.IdentityModeAgent}
		err := k8sClient.Create(ctx, trigger)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cannot be set with toolRef"))
	})

	// docs/adr/0055
	It("is Ready with outcome on a read-only agent target", func() {
		trigger := validTrigger("outcome-coordination")
		trigger.Spec.Target.ReadOnly = true
		trigger.Spec.Target.Outcome = corev1alpha1.RunOutcomeCoordination
		Expect(readyAfterReconcile(trigger).Status).To(Equal(metav1.ConditionTrue))
	})

	It("is Ready with the plan outcome on a read-only agent target", func() {
		trigger := validTrigger("outcome-plan")
		trigger.Spec.Target.ReadOnly = true
		trigger.Spec.Target.Outcome = corev1alpha1.RunOutcomePlan
		Expect(readyAfterReconcile(trigger).Status).To(Equal(metav1.ConditionTrue))
	})

	It("rejects outcome on a writable target at admission", func() {
		trigger := validTrigger("outcome-writable")
		trigger.Spec.Target.ReadOnly = false
		trigger.Spec.Target.Outcome = corev1alpha1.RunOutcomeCoordination
		err := k8sClient.Create(ctx, trigger)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("outcome requires agentRef and readOnly"))
	})

	It("rejects an unknown outcome at admission", func() {
		trigger := validTrigger("outcome-unknown")
		trigger.Spec.Target.ReadOnly = true
		trigger.Spec.Target.Outcome = "approve"
		err := k8sClient.Create(ctx, trigger)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("outcome"))
	})

	It("maps a referenced resource back to the triggers naming it", func() {
		r := &EventTriggerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		named := validTrigger("maps-named")
		other := validTrigger("maps-other")
		other.Spec.Target.AgentRef = "some-other-agent"
		Expect(k8sClient.Create(ctx, named)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, named) })
		Expect(k8sClient.Create(ctx, other)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, other) })

		agent := &corev1alpha1.Agent{ObjectMeta: metav1.ObjectMeta{Name: agentName, Namespace: "default"}}
		reqs := r.triggersReferencing(ctx, agent, func(t *corev1alpha1.EventTrigger) []string { return []string{t.Spec.Target.AgentRef} })
		Expect(reqs).To(ConsistOf(reconcile.Request{
			NamespacedName: types.NamespacedName{Name: "maps-named", Namespace: "default"},
		}))
	})

	Context("onComplete.emitTo (docs/adr/0052)", func() {
		const runsName = "trigger-test-runs"

		runSource := func() *corev1alpha1.EventSource {
			return &corev1alpha1.EventSource{
				ObjectMeta: metav1.ObjectMeta{Name: runsName, Namespace: "default"},
				Spec:       corev1alpha1.EventSourceSpec{Run: &corev1alpha1.RunSource{}},
			}
		}

		emitting := func(name, emitTo string) *corev1alpha1.EventTrigger {
			t := validTrigger(name)
			t.Spec.OnComplete = &corev1alpha1.EventTriggerOnComplete{EmitTo: emitTo}
			return t
		}

		It("is Ready when emitTo names a run source", func() {
			source := runSource()
			Expect(k8sClient.Create(ctx, source)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, source) })

			cond := readyAfterReconcile(emitting("emit-ok", runsName))
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			Expect(cond.Reason).To(Equal("Resolved"))
		})

		It("is EmitToNotFound until the run source exists, then Ready", func() {
			trigger := emitting("emit-missing", runsName)
			cond := readyAfterReconcile(trigger)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("EmitToNotFound"))
			Expect(cond.Message).To(ContainSubstring(runsName))

			// The source appearing maps back to the trigger (the watch), and
			// the next reconcile clears it.
			source := runSource()
			Expect(k8sClient.Create(ctx, source)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, source) })

			r := &EventTriggerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			key := types.NamespacedName{Name: trigger.Name, Namespace: "default"}
			Expect(r.triggersReferencing(ctx, source, eventSourceRefs)).To(ContainElement(reconcile.Request{NamespacedName: key}))

			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: key})
			Expect(err).NotTo(HaveOccurred())
			var got corev1alpha1.EventTrigger
			Expect(k8sClient.Get(ctx, key, &got)).To(Succeed())
			Expect(meta.FindStatusCondition(got.Status.Conditions, eventTriggerConditionReady).Status).To(Equal(metav1.ConditionTrue))
		})

		It("is EmitToNotRunSource when emitTo names a webhook or cron source", func() {
			// sourceName is a cron source: it exists, but the gateway would
			// never publish a completion to it.
			cond := readyAfterReconcile(emitting("emit-to-cron", sourceName))
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("EmitToNotRunSource"))
		})

		It("maps an EventSource back by sourceRef and by emitTo", func() {
			r := &EventTriggerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
			bySource := validTrigger("maps-by-source")
			byEmit := emitting("maps-by-emit", runsName)
			byEmit.Spec.SourceRef = ""
			Expect(k8sClient.Create(ctx, bySource)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, bySource) })
			Expect(k8sClient.Create(ctx, byEmit)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, byEmit) })

			runs := &corev1alpha1.EventSource{ObjectMeta: metav1.ObjectMeta{Name: runsName, Namespace: "default"}}
			Expect(r.triggersReferencing(ctx, runs, eventSourceRefs)).To(ConsistOf(reconcile.Request{
				NamespacedName: types.NamespacedName{Name: "maps-by-emit", Namespace: "default"},
			}))
			src := &corev1alpha1.EventSource{ObjectMeta: metav1.ObjectMeta{Name: sourceName, Namespace: "default"}}
			Expect(r.triggersReferencing(ctx, src, eventSourceRefs)).To(ConsistOf(reconcile.Request{
				NamespacedName: types.NamespacedName{Name: "maps-by-source", Namespace: "default"},
			}))
		})

		It("is Ready when waitUntilClosed and serialize name params (docs/adr/0055)", func() {
			source := runSource()
			Expect(k8sClient.Create(ctx, source)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, source) })

			t := emitting("emit-wait-ok", runsName)
			t.Spec.OnComplete.WaitUntilClosed = &corev1alpha1.OnCompleteWaitUntilClosed{RepositoryParam: "repo", NumberParam: "number"}
			t.Spec.OnComplete.Serialize = &corev1alpha1.OnCompleteSerialize{Group: "factory-coordinate", KeyParam: "repo"}
			cond := readyAfterReconcile(t)
			Expect(cond.Status).To(Equal(metav1.ConditionTrue))
		})

		It("is InvalidOnComplete when waitUntilClosed names a missing param", func() {
			source := runSource()
			Expect(k8sClient.Create(ctx, source)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, source) })

			t := emitting("emit-wait-missing", runsName)
			t.Spec.OnComplete.WaitUntilClosed = &corev1alpha1.OnCompleteWaitUntilClosed{RepositoryParam: "repo", NumberParam: "waitFor"}
			cond := readyAfterReconcile(t)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("InvalidOnComplete"))
			Expect(cond.Message).To(ContainSubstring("waitFor"))
		})

		It("is InvalidOnComplete when serialize names a missing param", func() {
			t := emitting("emit-serialize-missing", runsName)
			t.Spec.OnComplete.Serialize = &corev1alpha1.OnCompleteSerialize{Group: "factory-coordinate", KeyParam: "repository"}
			cond := readyAfterReconcile(t)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("InvalidOnComplete"))
			Expect(cond.Message).To(ContainSubstring("serialize.keyParam"))
		})

		It("is InvalidOnComplete when inFlight names a missing param", func() {
			t := emitting("emit-inflight-missing", runsName)
			t.Spec.OnComplete.InFlight = &corev1alpha1.OnCompleteInFlight{RepositoryParam: "repository", NumberParam: "number"}
			cond := readyAfterReconcile(t)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("InvalidOnComplete"))
			Expect(cond.Message).To(ContainSubstring("inFlight.repositoryParam"))
		})

		It("rejects a serialize group that is not a DNS label at admission", func() {
			t := emitting("emit-serialize-bad-group", runsName)
			t.Spec.OnComplete.Serialize = &corev1alpha1.OnCompleteSerialize{Group: "Factory Coordinate", KeyParam: "repo"}
			err := k8sClient.Create(ctx, t)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("group"))
		})

		It("rejects an empty emitTo at admission", func() {
			err := k8sClient.Create(ctx, emitting("emit-empty", ""))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("emitTo"))
		})

		It("is Ready when waitForChecks names params, and defaults its timeout to 60 minutes", func() {
			source := runSource()
			Expect(k8sClient.Create(ctx, source)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, source) })

			t := emitting("emit-checks-ok", runsName)
			t.Spec.OnComplete.WaitForChecks = &corev1alpha1.OnCompleteWaitForChecks{RepositoryParam: "repo", NumberParam: "number"}
			Expect(readyAfterReconcile(t).Status).To(Equal(metav1.ConditionTrue))

			var got corev1alpha1.EventTrigger
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "emit-checks-ok", Namespace: "default"}, &got)).To(Succeed())
			Expect(got.Spec.OnComplete.WaitForChecks.TimeoutMinutes).NotTo(BeNil())
			Expect(*got.Spec.OnComplete.WaitForChecks.TimeoutMinutes).To(Equal(int32(60)))
		})

		It("is InvalidOnComplete when waitForChecks names a missing param", func() {
			t := emitting("emit-checks-missing", runsName)
			t.Spec.OnComplete.WaitForChecks = &corev1alpha1.OnCompleteWaitForChecks{RepositoryParam: "repo", NumberParam: "pr"}
			cond := readyAfterReconcile(t)
			Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			Expect(cond.Reason).To(Equal("InvalidOnComplete"))
			Expect(cond.Message).To(ContainSubstring("waitForChecks.numberParam"))
		})

		It("rejects a waitForChecks timeout outside 1-360 minutes at admission", func() {
			for i, minutes := range []int32{0, 361} {
				t := emitting(fmt.Sprintf("emit-checks-timeout-%d", i), runsName)
				t.Spec.OnComplete.WaitForChecks = &corev1alpha1.OnCompleteWaitForChecks{RepositoryParam: "repo", NumberParam: "number", TimeoutMinutes: &minutes}
				err := k8sClient.Create(ctx, t)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("timeoutMinutes"))
			}
		})
	})

	Context("target.none (docs/adr/0052)", func() {
		noneTrigger := func(name string) *corev1alpha1.EventTrigger {
			t := validTrigger(name)
			t.Spec.Target = corev1alpha1.EventTriggerTarget{None: &corev1alpha1.NoneTarget{}}
			t.Spec.Reply = &corev1alpha1.EventTriggerReply{GitHub: &corev1alpha1.GitHubReply{
				Repository:  "{{repo}}",
				IssueNumber: "{{number}}",
				Ack:         "Handing off.",
				AddLabels:   []string{"ai-done"},
				Assignees:   []string{"{{assignee}}"},
			}}
			return t
		}

		It("is Ready with no promptTemplate, and keeps addLabels/assignees", func() {
			trigger := noneTrigger("none-ok")
			Expect(readyAfterReconcile(trigger).Status).To(Equal(metav1.ConditionTrue))

			var got corev1alpha1.EventTrigger
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "none-ok", Namespace: "default"}, &got)).To(Succeed())
			Expect(got.Spec.Target.None).NotTo(BeNil())
			Expect(got.Spec.Reply.GitHub.AddLabels).To(Equal([]string{"ai-done"}))
			Expect(got.Spec.Reply.GitHub.Assignees).To(Equal([]string{"{{assignee}}"}))
		})

		DescribeTable("is rejected at admission when combined with a run-only field",
			func(mutate func(*corev1alpha1.EventTriggerTarget), want string) {
				trigger := noneTrigger("none-rejected")
				mutate(&trigger.Spec.Target)
				err := k8sClient.Create(ctx, trigger)
				if err == nil {
					_ = k8sClient.Delete(ctx, trigger)
				}
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(want))
			},
			Entry("another target", func(t *corev1alpha1.EventTriggerTarget) { t.AgentRef = agentName; t.PromptTemplate = "x" }, "exactly one of"),
			Entry("promptTemplate", func(t *corev1alpha1.EventTriggerTarget) { t.PromptTemplate = "x" }, "promptTemplate cannot be set with none"),
			Entry("readOnly", func(t *corev1alpha1.EventTriggerTarget) { t.ReadOnly = true }, "readOnly cannot be set with none"),
			Entry("identity", func(t *corev1alpha1.EventTriggerTarget) { t.Identity = corev1alpha1.IdentityModeAgent }, "identity cannot be set with none"),
		)

		It("rejects more than 10 addLabels at admission", func() {
			trigger := noneTrigger("none-too-many-labels")
			trigger.Spec.Reply.GitHub.AddLabels = make([]string, 11)
			for i := range trigger.Spec.Reply.GitHub.AddLabels {
				trigger.Spec.Reply.GitHub.AddLabels[i] = "l"
			}
			err := k8sClient.Create(ctx, trigger)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("addLabels"))
		})
	})
})
