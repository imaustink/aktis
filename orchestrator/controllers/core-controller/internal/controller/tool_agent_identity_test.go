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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// docs/adr/0049 step 5: a Tool whose defaultIdentity is agent is Ready only
// when every resource provider it declares has an agentCredential.
var _ = Describe("Tool agent identity", func() {
	ctx := context.Background()

	BeforeEach(func() {
		sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "agent-identity-tool", Namespace: "default"}}
		Expect(k8sClient.Create(ctx, sa)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, sa) })
	})

	provider := func(name string, flow aktisv1alpha2.IdentityProviderFlow, withCredential bool) {
		idp := &aktisv1alpha2.IdentityProvider{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       aktisv1alpha2.IdentityProviderSpec{EnvVar: "TAI_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_")), Label: "tai " + name, Flow: flow},
		}
		if withCredential {
			idp.Spec.AgentCredential = &aktisv1alpha2.IdentityProviderAgentCredential{
				SecretRef: aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"},
			}
		}
		Expect(k8sClient.Create(ctx, idp)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, idp) })
	}

	readyOf := func(name string, identity aktisv1alpha2.ToolIdentityMode, providers ...string) *metav1.Condition {
		tool := testJobTool(name, "agent-identity-tool")
		tool.Spec.Identity = &aktisv1alpha2.ToolIdentity{IdentityProviders: providers, DefaultIdentity: identity}
		Expect(k8sClient.Create(ctx, tool)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, tool) })
		r := &ToolReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: "default"}})
		Expect(err).NotTo(HaveOccurred())
		var updated aktisv1alpha2.Tool
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &updated)).To(Succeed())
		return meta.FindStatusCondition(updated.Status.Conditions, "Ready")
	}

	It("is Ready when every resource provider has an agentCredential, ignoring runtime providers", func() {
		provider("tai-jira", "", true)
		provider("tai-claude", aktisv1alpha2.IdentityProviderFlowClaudeCLISetupToken, false)
		cond := readyOf("tai-ok", aktisv1alpha2.ToolIdentityModeAgent, "tai-jira", "tai-claude")
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
	})

	It("is not Ready when a resource provider has no agentCredential", func() {
		provider("tai-slack", "", false)
		cond := readyOf("tai-nocred", aktisv1alpha2.ToolIdentityModeAgent, "tai-slack")
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("AgentCredentialMissing"))
	})

	It("is not Ready when a declared provider does not exist", func() {
		cond := readyOf("tai-noidp", aktisv1alpha2.ToolIdentityModeAgent, "tai-nowhere")
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("IdentityProviderMissing"))
	})

	It("does not check agentCredential for a delegated Tool", func() {
		provider("tai-gh", "", false)
		cond := readyOf("tai-delegated", aktisv1alpha2.ToolIdentityModeDelegated, "tai-gh")
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
	})
})
