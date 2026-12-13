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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// Minimal valid objects for tests.

func testAccess() aktisv1alpha2.Access {
	return aktisv1alpha2.Access{AllowedRoles: []string{"reader"}}
}

func testAgent(name, runtimeName string, tpl aktisv1alpha2.AgentTemplateSpec) *aktisv1alpha2.Agent {
	if tpl.Description == "" {
		tpl.Description = "test agent"
	}
	return &aktisv1alpha2.Agent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: aktisv1alpha2.AgentSpec{
			RuntimeRef: aktisv1alpha2.LocalObjectReference{Name: runtimeName},
			Template:   aktisv1alpha2.AgentTemplateSource{Inline: &tpl},
			Access:     testAccess(),
		},
	}
}

func testRuntime(name string, typ aktisv1alpha2.RuntimeType, sa string) *aktisv1alpha2.AgentRuntime {
	rt := &aktisv1alpha2.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec:       aktisv1alpha2.AgentRuntimeSpec{Type: typ},
	}
	if typ != aktisv1alpha2.RuntimeTypeBuiltin {
		rt.Spec.Workload = &aktisv1alpha2.Workload{Image: "example.com/runtime:latest", ServiceAccountName: sa}
	}
	return rt
}

func testJobTool(name, sa string) *aktisv1alpha2.Tool {
	return &aktisv1alpha2.Tool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: aktisv1alpha2.ToolSpec{
			Kind:    aktisv1alpha2.ToolExecutionJob,
			Catalog: aktisv1alpha2.Catalog{Description: "test tool", Input: "params", Output: "a result"},
			Access:  testAccess(),
			Job:     &aktisv1alpha2.Workload{Image: "example.com/tool:latest", ServiceAccountName: sa},
		},
	}
}

func testSkill(name, markdown string) *aktisv1alpha2.Skill {
	return &aktisv1alpha2.Skill{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: aktisv1alpha2.SkillSpec{
			Catalog:  aktisv1alpha2.Catalog{Description: "test skill"},
			Markdown: markdown,
		},
	}
}

// createReadyRevision creates an AgentRevision of agent on a claudeCode
// runtime with workload w (a default one when nil) and marks it Ready, as
// the Agent controller would. Deleted at the end of the spec.
func createReadyRevision(ctx context.Context, name, agent string, w *aktisv1alpha2.Workload) *aktisv1alpha2.AgentRevision {
	GinkgoHelper()
	if w == nil {
		w = &aktisv1alpha2.Workload{Image: "example.com/agent:latest", ServiceAccountName: "agent-loop"}
	}
	rev := &aktisv1alpha2.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: aktisv1alpha2.AgentRevisionSpec{
			Agent:   aktisv1alpha2.RevisionAgent{Name: agent, UID: "uid-" + agent, Generation: 1},
			Runtime: aktisv1alpha2.RevisionRuntime{Name: "rt", Type: aktisv1alpha2.RuntimeTypeClaudeCode, Workload: w},
			Catalog: aktisv1alpha2.Catalog{Description: "test agent"},
			Access:  testAccess(),
		},
	}
	Expect(k8sClient.Create(ctx, rev)).To(Succeed())
	DeferCleanup(func() { _ = k8sClient.Delete(ctx, rev) })
	meta.SetStatusCondition(&rev.Status.Conditions, metav1.Condition{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready"})
	Expect(k8sClient.Status().Update(ctx, rev)).To(Succeed())
	return rev
}

func testAgentCallback() aktisv1alpha2.AgentRunCallback {
	return aktisv1alpha2.AgentRunCallback{URL: testCallbackURL, SecretRef: testCallbackSecret}
}

func testToolCallback() aktisv1alpha2.ToolRunCallback {
	return aktisv1alpha2.ToolRunCallback{URL: testCallbackURL, SecretRef: testCallbackSecret}
}

// deleteRevision deletes an AgentRevision in a spec's cleanup, lifting its
// in-use finalizer first (no AgentRevisionReconciler runs in envtest).
func deleteRevision(ctx context.Context, rev *aktisv1alpha2.AgentRevision) {
	var fresh aktisv1alpha2.AgentRevision
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(rev), &fresh); err != nil {
		return
	}
	if controllerutil.RemoveFinalizer(&fresh, aktisv1alpha2.AgentRevisionInUseFinalizer) {
		_ = k8sClient.Update(ctx, &fresh)
	}
	_ = k8sClient.Delete(ctx, &fresh)
}
