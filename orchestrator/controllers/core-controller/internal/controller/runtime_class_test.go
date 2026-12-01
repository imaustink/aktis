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
	"strings"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	toolv1alpha1 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha1"
)

// The three-state resolution from ADR 0062: unset inherits the cluster
// default, a name wins over it, and an explicit "" opts out of it.
func TestResolveRuntimeClassName(t *testing.T) {
	cases := []struct {
		name    string
		spec    *string
		cluster string
		want    *string
	}{
		{name: "unset with no cluster default is the cluster's own runtime"},
		{name: "unset inherits the cluster default", cluster: "gvisor", want: ptr.To("gvisor")},
		{name: "a name applies with no default set", spec: ptr.To("kata"), want: ptr.To("kata")},
		{name: "a name wins over the default", spec: ptr.To("kata"), cluster: "gvisor", want: ptr.To("kata")},
		{name: "an explicit empty string opts out of the default", spec: ptr.To(""), cluster: "gvisor"},
		{name: "an explicit empty string with no default is still nil", spec: ptr.To("")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", tc.cluster)
			got := resolveRuntimeClassName(tc.spec)
			switch {
			case tc.want == nil && got != nil:
				t.Fatalf("runtimeClassName = %q, want nil", *got)
			case tc.want != nil && got == nil:
				t.Fatalf("runtimeClassName = nil, want %q", *tc.want)
			case tc.want != nil && *got != *tc.want:
				t.Fatalf("runtimeClassName = %q, want %q", *got, *tc.want)
			}
			// The Job must not alias the CR's own field: a later mutation of
			// the cached Tool/Agent must not reach an already-built pod spec.
			if got != nil && tc.spec != nil && got == tc.spec {
				t.Fatalf("resolveRuntimeClassName returned the input pointer")
			}
		})
	}
}

// A Tool's runtimeClassName (or the cluster default) reaches the ToolRun's
// Job pod, and nothing is set for a deployment that does not opt in.
func TestToolRunJobRuntimeClass(t *testing.T) {
	run := &toolv1alpha1.ToolRun{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "default"},
		Spec: toolv1alpha1.ToolRunSpec{
			ToolRef:  "t",
			Callback: toolv1alpha1.ToolRunCallback{NatsSubject: "callbacks.r"},
		},
	}
	tool := func(rc *string) *toolv1alpha1.Tool {
		return &toolv1alpha1.Tool{
			ObjectMeta: metav1.ObjectMeta{Name: "t", Namespace: "default"},
			Spec: toolv1alpha1.ToolSpec{
				Image: "example/tool:latest", ServiceAccountName: "t", RuntimeClassName: rc,
			},
		}
	}
	podRC := func(t *testing.T, tl *toolv1alpha1.Tool) *string {
		t.Helper()
		job, err := buildJob(run, tl)
		if err != nil {
			t.Fatalf("buildJob: %v", err)
		}
		return job.Spec.Template.Spec.RuntimeClassName
	}

	t.Run("unconfigured deployment sets nothing", func(t *testing.T) {
		t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", "")
		if rc := podRC(t, tool(nil)); rc != nil {
			t.Errorf("runtimeClassName = %q, want nil", *rc)
		}
	})
	t.Run("cluster default is inherited", func(t *testing.T) {
		t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", "gvisor")
		if rc := podRC(t, tool(nil)); rc == nil || *rc != "gvisor" {
			t.Errorf("runtimeClassName = %v, want gvisor", rc)
		}
	})
	t.Run("Tool's own name wins", func(t *testing.T) {
		t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", "gvisor")
		if rc := podRC(t, tool(ptr.To("kata"))); rc == nil || *rc != "kata" {
			t.Errorf("runtimeClassName = %v, want kata", rc)
		}
	})
	t.Run("Tool opts out with an empty string", func(t *testing.T) {
		t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", "gvisor")
		if rc := podRC(t, tool(ptr.To(""))); rc != nil {
			t.Errorf("runtimeClassName = %q, want nil", *rc)
		}
	})
}

// A name the API server would reject on the Job's pod template must fail the
// run up front: otherwise Job creation errors and is retried forever.
func TestInvalidRuntimeClassFailsTheBuild(t *testing.T) {
	base := runJobParams{
		jobName: "toolrun-x", namespace: "default", image: "example/tool:latest",
		callback: toolv1alpha1.ToolRunCallback{NatsSubject: "callbacks.x"},
	}
	t.Run("from the spec", func(t *testing.T) {
		t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", "")
		p := base
		p.runtimeClassName = ptr.To("gVisor")
		if _, err := buildRunJob(p); err == nil || !strings.Contains(err.Error(), "invalid runtimeClassName") {
			t.Fatalf("buildRunJob error = %v, want invalid runtimeClassName", err)
		}
	})
	t.Run("from the cluster default", func(t *testing.T) {
		t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", "not valid")
		if _, err := buildRunJob(base); err == nil || !strings.Contains(err.Error(), "invalid runtimeClassName") {
			t.Fatalf("buildRunJob error = %v, want invalid runtimeClassName", err)
		}
	})
	t.Run("an opt-out ignores a bad default", func(t *testing.T) {
		t.Setenv("AGENT_DEFAULT_RUNTIME_CLASS", "not valid")
		p := base
		p.runtimeClassName = ptr.To("")
		if _, err := buildRunJob(p); err != nil {
			t.Fatalf("buildRunJob: %v", err)
		}
	})
}

var _ = Describe("runtimeClassName on Tool and Agent (ADR 0062)", func() {
	ctx := context.Background()

	It("keeps an explicit empty string through the API server", func() {
		// The whole three-state design depends on "" surviving a round trip:
		// a pointer with omitempty elides only nil.
		agent := &toolv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-optout", Namespace: "default"},
			Spec: toolv1alpha1.AgentSpec{
				Description: "d", Input: "i", Output: "o", AllowedRoles: []string{"reader"},
				Image: "example/agent:latest", ServiceAccountName: "a",
				RuntimeClassName: ptr.To(""),
			},
		}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, agent)).To(Succeed()) })

		var got toolv1alpha1.Agent
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "rc-optout", Namespace: "default"}, &got)).To(Succeed())
		Expect(got.Spec.RuntimeClassName).To(HaveValue(Equal("")))
	})

	It("refuses a runtimeClassName that is not a DNS subdomain", func() {
		agent := &toolv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-badname", Namespace: "default"},
			Spec: toolv1alpha1.AgentSpec{
				Description: "d", Input: "i", Output: "o", AllowedRoles: []string{"reader"},
				Image: "example/agent:latest", ServiceAccountName: "a",
				RuntimeClassName: ptr.To("gVisor"),
			},
		}
		err := k8sClient.Create(ctx, agent)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("runtimeClassName"))
	})

	It("refuses runtimeClassName on an agent-backed Tool", func() {
		tool := &toolv1alpha1.Tool{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-agentref", Namespace: "default"},
			Spec: toolv1alpha1.ToolSpec{
				Description: "t", Input: "i", Output: "o", AllowedRoles: []string{"reader"},
				AgentRef: "some-agent", RuntimeClassName: ptr.To("gvisor"),
			},
		}
		err := k8sClient.Create(ctx, tool)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("runtimeClassName is set on the wrapped Agent"))
	})

	It("passes the Agent's runtimeClassName to the AgentRun's Job pod", func() {
		agent := &toolv1alpha1.Agent{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-agent", Namespace: "default"},
			Spec: toolv1alpha1.AgentSpec{
				Description: "d", Input: "i", Output: "o", AllowedRoles: []string{"reader"},
				Image: "example/agent:latest", ServiceAccountName: "a",
				RuntimeClassName: ptr.To("gvisor"),
			},
		}
		Expect(k8sClient.Create(ctx, agent)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, agent)).To(Succeed()) })

		run := &toolv1alpha1.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-agentrun", Namespace: "default"},
			Spec: toolv1alpha1.AgentRunSpec{
				AgentRef: "rc-agent",
				Goal:     "g",
				Callback: toolv1alpha1.ToolRunCallback{NatsSubject: "callbacks.rc"},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, run)).To(Succeed()) })

		r := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: "rc-agentrun", Namespace: "default"}})
		Expect(err).NotTo(HaveOccurred())

		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: "rc-agentrun", Namespace: "default"}, &job)).To(Succeed())
		DeferCleanup(func() { Expect(k8sClient.Delete(ctx, &job)).To(Succeed()) })
		Expect(job.Spec.Template.Spec.RuntimeClassName).To(HaveValue(Equal("gvisor")))
	})
})
