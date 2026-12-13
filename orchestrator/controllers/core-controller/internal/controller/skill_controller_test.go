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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

var _ = Describe("Skill Controller", func() {
	ctx := context.Background()

	ready := func(s *aktisv1alpha2.Skill) *metav1.Condition {
		GinkgoHelper()
		r := &SkillReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), ConfigMapReader: k8sClient}
		_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(s)})
		Expect(err).NotTo(HaveOccurred())
		var got aktisv1alpha2.Skill
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(s), &got)).To(Succeed())
		c := meta.FindStatusCondition(got.Status.Conditions, aktisv1alpha2.ConditionReady)
		Expect(c).NotTo(BeNil())
		return c
	}

	It("reports the tools, sub-agents and content it cannot find", func() {
		s := testSkill("skill-missing", "")
		s.Spec.Source = &aktisv1alpha2.SkillSource{ConfigMap: &aktisv1alpha2.SkillConfigMapSource{
			Name: "skill-missing-files", Files: []aktisv1alpha2.SkillFile{{Key: "SKILL.md", Path: "SKILL.md"}},
		}}
		s.Spec.Tools = []aktisv1alpha2.ToolBinding{{ToolRef: aktisv1alpha2.ToolRef{Kind: aktisv1alpha2.ToolKindMCPServer, Name: "nope"}}}
		s.Spec.SubAgents = []aktisv1alpha2.SubAgentBinding{{AgentRef: aktisv1alpha2.LocalObjectReference{Name: "nobody"}}}
		create(ctx, s)
		c := ready(s)
		Expect(c.Status).To(Equal(metav1.ConditionFalse))
		Expect(c.Reason).To(Equal("RefsMissing"))
		Expect(c.Message).To(ContainSubstring(`MCPServer "nope"`))
		Expect(c.Message).To(ContainSubstring(`Agent "nobody"`))
		Expect(c.Message).To(ContainSubstring(`ConfigMap "skill-missing-files"`))
	})

	It("is Ready once its content and references resolve", func() {
		create(ctx, testJobTool("skill-tool", "sa"))
		create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "skill-md", Namespace: "default"},
			Data:       map[string]string{"SKILL.md": "# Do it"},
		})
		s := testSkill("skill-ok", "")
		s.Spec.MarkdownFrom = &aktisv1alpha2.SkillMarkdownSource{ConfigMapKeyRef: aktisv1alpha2.ConfigMapKeySelector{Name: "skill-md", Key: "SKILL.md"}}
		s.Spec.Tools = []aktisv1alpha2.ToolBinding{{ToolRef: aktisv1alpha2.ToolRef{Kind: aktisv1alpha2.ToolKindTool, Name: "skill-tool"}}}
		create(ctx, s)
		c := ready(s)
		Expect(c.Status).To(Equal(metav1.ConditionTrue), c.Message)
		Expect(c.Reason).To(Equal("RefsResolved"))
	})
})
