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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// conditionAfter reconciles obj with r and returns its condition typ.
func conditionAfter(ctx context.Context, r reconcile.Reconciler, obj client.Object, typ string, conds func() []metav1.Condition) *metav1.Condition {
	GinkgoHelper()
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(obj)})
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(Succeed())
	c := meta.FindStatusCondition(conds(), typ)
	Expect(c).NotTo(BeNil(), "condition %s", typ)
	return c
}

var _ = Describe("Tool Controller", func() {
	ctx := context.Background()
	r := func() reconcile.Reconciler { return &ToolReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()} }

	It("needs a job Tool's ServiceAccount", func() {
		tool := testJobTool("tool-nosa", "tool-nosa-sa")
		create(ctx, tool)
		c := conditionAfter(ctx, r(), tool, "Ready", func() []metav1.Condition { return tool.Status.Conditions })
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal("ServiceAccountMissing"))

		create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "tool-nosa-sa", Namespace: "default"}})
		c = conditionAfter(ctx, r(), tool, "Ready", func() []metav1.Condition { return tool.Status.Conditions })
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
		Expect(tool.Status.Warnings).To(ContainElement(ContainSubstring("digest")))
	})

	It("follows a kind agent Tool's Agent", func() {
		tool := &aktisv1alpha2.Tool{
			ObjectMeta: metav1.ObjectMeta{Name: "tool-agent", Namespace: "default"},
			Spec: aktisv1alpha2.ToolSpec{
				Kind:     aktisv1alpha2.ToolExecutionAgent,
				Catalog:  aktisv1alpha2.Catalog{Description: "ask an agent"},
				Access:   testAccess(),
				AgentRef: &aktisv1alpha2.LocalObjectReference{Name: "tool-agent-target"},
			},
		}
		create(ctx, tool)
		c := conditionAfter(ctx, r(), tool, "Ready", func() []metav1.Condition { return tool.Status.Conditions })
		Expect(c.Reason).To(Equal("AgentNotFound"))

		create(ctx, testAgent("tool-agent-target", "rt", aktisv1alpha2.AgentTemplateSpec{}))
		c = conditionAfter(ctx, r(), tool, "Ready", func() []metav1.Condition { return tool.Status.Conditions })
		Expect(c.Status).To(Equal(metav1.ConditionTrue), c.Message)
	})

	It("accepts a local Tool", func() {
		tool := &aktisv1alpha2.Tool{
			ObjectMeta: metav1.ObjectMeta{Name: "tool-local", Namespace: "default"},
			Spec: aktisv1alpha2.ToolSpec{
				Kind:    aktisv1alpha2.ToolExecutionLocal,
				Catalog: aktisv1alpha2.Catalog{Description: "fetch a page"},
				Access:  testAccess(),
				Local:   &aktisv1alpha2.LocalToolPackage{Runtime: "node", Package: "@x/fetch", Version: "1.0.0"},
			},
		}
		create(ctx, tool)
		c := conditionAfter(ctx, r(), tool, "Ready", func() []metav1.Condition { return tool.Status.Conditions })
		Expect(c.Status).To(Equal(metav1.ConditionTrue), c.Message)

		bad := tool.DeepCopy()
		bad.ObjectMeta = metav1.ObjectMeta{Name: "tool-local-bad", Namespace: "default"}
		bad.Spec.Local = &aktisv1alpha2.LocalToolPackage{Runtime: "shell"}
		Expect(k8sClient.Create(ctx, bad)).NotTo(Succeed())
	})
})

var _ = Describe("AgentRuntime, ModelConfig and MCPServer controllers", func() {
	ctx := context.Background()

	It("sets an AgentRuntime Ready from its workload and references", func() {
		rr := &AgentRuntimeReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		rt := testRuntime("rt-status", aktisv1alpha2.RuntimeTypeOpencode, "rt-status-sa")
		create(ctx, rt)
		c := conditionAfter(ctx, rr, rt, "Ready", func() []metav1.Condition { return rt.Status.Conditions })
		Expect(c.Reason).To(Equal("ServiceAccountMissing"))

		create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "rt-status-sa", Namespace: "default"}})
		c = conditionAfter(ctx, rr, rt, "Ready", func() []metav1.Condition { return rt.Status.Conditions })
		Expect(c.Status).To(Equal(metav1.ConditionTrue), c.Message)
		Expect(rt.Status.Image).To(Equal("example.com/runtime:latest"))

		rt.Spec.EgressPolicyRefs = []aktisv1alpha2.LocalObjectReference{{Name: "absent"}}
		Expect(k8sClient.Update(ctx, rt)).To(Succeed())
		c = conditionAfter(ctx, rr, rt, "Ready", func() []metav1.Condition { return rt.Status.Conditions })
		Expect(c.Reason).To(Equal("EgressPolicyMissing"))

		builtin := testRuntime("rt-builtin", aktisv1alpha2.RuntimeTypeBuiltin, "")
		create(ctx, builtin)
		c = conditionAfter(ctx, rr, builtin, "Ready", func() []metav1.Condition { return builtin.Status.Conditions })
		Expect(c.Status).To(Equal(metav1.ConditionTrue))
	})

	It("sets a ModelConfig Ready when its credential provider exists", func() {
		mr := &ModelConfigReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		mc := &aktisv1alpha2.ModelConfig{
			ObjectMeta: metav1.ObjectMeta{Name: "mc-status", Namespace: "default"},
			Spec: aktisv1alpha2.ModelConfigSpec{
				Provider: aktisv1alpha2.ModelProviderAnthropic, Model: "claude-sonnet",
				Credential: &aktisv1alpha2.ModelCredential{IdentityProvider: "mc-claude"},
			},
		}
		create(ctx, mc)
		c := conditionAfter(ctx, mr, mc, "Ready", func() []metav1.Condition { return mc.Status.Conditions })
		Expect(c.Reason).To(Equal("IdentityProviderMissing"))

		bad := mc.DeepCopy()
		bad.ObjectMeta = metav1.ObjectMeta{Name: "mc-both", Namespace: "default"}
		bad.Spec.Credential.SecretKeyRef = &aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}
		Expect(k8sClient.Create(ctx, bad)).NotTo(Succeed())
	})

	It("sets only Accepted on an MCPServer, leaving the broker's status alone", func() {
		sr := &MCPServerReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		s := &aktisv1alpha2.MCPServer{
			ObjectMeta: metav1.ObjectMeta{Name: "mcp-status", Namespace: "default"},
			Spec: aktisv1alpha2.MCPServerSpec{
				Transport: "streamable-http", URL: "https://mcp.example.com/mcp", Access: testAccess(),
				Identity: &aktisv1alpha2.ToolIdentity{IdentityProviders: []string{"mcp-gh"}},
			},
		}
		create(ctx, s)
		s.Status.DiscoveredTools = []aktisv1alpha2.MCPDiscoveredTool{{Name: "t", InputSchema: &runtime.RawExtension{Raw: []byte(`{"type":"object"}`)}}}
		meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Discovered"})
		Expect(k8sClient.Status().Update(ctx, s)).To(Succeed())

		c := conditionAfter(ctx, sr, s, aktisv1alpha2.ConditionAccepted, func() []metav1.Condition { return s.Status.Conditions })
		Expect(c.Reason).To(Equal("IdentityProviderMissing"))
		Expect(s.Status.DiscoveredTools).To(HaveLen(1))
		Expect(meta.IsStatusConditionTrue(s.Status.Conditions, "Ready")).To(BeTrue())
	})
})
