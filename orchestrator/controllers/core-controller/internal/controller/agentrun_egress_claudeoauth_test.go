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
	"encoding/json"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

var _ = Describe("AgentRun Controller with a claudeOAuth egress auth", func() {
	ctx := context.Background()
	const agentName = "egress-agent"
	key := []byte("0123456789abcdef0123456789abcdef-test-key")
	cfg := EgressConfig{
		Enabled: true, ProxyHost: "egress-proxy.default.svc.cluster.local:3128", ProxyNamespace: "default",
		ProxyPodLabels: map[string]string{"app.kubernetes.io/name": "egress-proxy"}, ProxyPort: 3128,
		KeySecret: "egress-key", KeySecretKey: "key", CAConfigMap: "egress-ca",
	}
	create := func(obj client.Object) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, obj) })
	}
	const realBlob = `{"claudeAiOauth":{"accessToken":"sk-ant-oat01-REAL","refreshToken":"sk-ant-ort01-REAL","expiresAt":1765000000000,` +
		`"scopes":["user:inference","user:profile","user:sessions:claude_code"],"subscriptionType":"max","rateLimitTier":"default_claude_max_20x"},` +
		`"mcpOAuth":{"srv":{"accessToken":"mcp-REAL"}}}`

	It("gives the pod a placeholder credentials file and keeps the login and the grant out of it", func() {
		create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "egress-key", Namespace: "default"}, Data: map[string][]byte{"key": key}})
		create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "egress-ca", Namespace: "default"}, Data: map[string]string{"ca.crt": "CA", "bundle.crt": "ROOTS+CA"}})
		create(&aktisv1alpha2.IdentityProvider{
			ObjectMeta: metav1.ObjectMeta{Name: "claude-remote", Namespace: "default"},
			Spec:       aktisv1alpha2.IdentityProviderSpec{EnvVar: "CLAUDE_LOGIN_CREDENTIALS_JSON", Label: "Claude Remote Control"},
		})
		create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "rc-run-creds", Namespace: "default"}, Data: map[string][]byte{
			"CLAUDE_LOGIN_CREDENTIALS_JSON": []byte(realBlob), "url": []byte("https://gw/claude-auth/api/credential"), "token": []byte("grant-REAL"),
		}})
		remote := aktisv1alpha2.EgressClaudeOAuth{IdentityProvider: "claude-remote"}
		create(&aktisv1alpha2.EgressPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "claude-rc", Namespace: "default"},
			Spec: aktisv1alpha2.EgressPolicySpec{Destinations: []aktisv1alpha2.EgressDestination{
				{Origin: "https://api.anthropic.com", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, ClaudeOAuth: &remote}},
				{Origin: "https://claude.ai", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, ClaudeOAuth: &remote}},
			}},
		})

		base := createReadyRevision(ctx, "egress-agent-cccccccccc", agentName, &aktisv1alpha2.Workload{
			Image: "example.com/agent:1", ServiceAccountName: "agent",
			InitContainers: []aktisv1alpha2.InitContainer{{Name: "seed", Image: "example.com/seed:1"}},
		})
		// Spec is immutable once created; recreate with egress set.
		Expect(k8sClient.Delete(ctx, base)).To(Succeed())
		Eventually(func() bool {
			return k8sClient.Get(ctx, client.ObjectKeyFromObject(base), &aktisv1alpha2.AgentRevision{}) != nil
		}).Should(BeTrue())
		rev := &aktisv1alpha2.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: base.Name, Namespace: "default"}, Spec: base.Spec}
		rev.Spec.Egress.PolicyRefs = []aktisv1alpha2.LocalObjectReference{{Name: "claude-rc"}}
		create(rev)
		rev.Status.Conditions = []metav1.Condition{{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.Now()}}
		Expect(k8sClient.Status().Update(ctx, rev)).To(Succeed())

		r := &aktisv1alpha2.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: "egress-rc-run", Namespace: "default"},
			Spec: aktisv1alpha2.AgentRunSpec{AgentRef: agentName, RevisionRef: rev.Name, Goal: "g", Callback: testAgentCallback(),
				SecretEnv: []aktisv1alpha2.SecretEnvVar{
					{Name: "CLAUDE_LOGIN_CREDENTIALS_JSON", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "rc-run-creds", Key: "CLAUDE_LOGIN_CREDENTIALS_JSON"}},
					{Name: "CLAUDE_CREDENTIALS_WRITEBACK_URL", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "rc-run-creds", Key: "url"}},
					{Name: "CLAUDE_CREDENTIALS_WRITEBACK_TOKEN", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "rc-run-creds", Key: "token"}},
				}},
		}
		create(r)
		rec := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Egress: cfg}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(r)})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: r.Name + "-egress", Namespace: "default"}})
			_ = k8sClient.Delete(ctx, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: r.Name, Namespace: "default"}})
		})

		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &job)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)) })
		pod := job.Spec.Template.Spec
		Expect(pod.InitContainers).To(HaveLen(1))
		for _, c := range append([]corev1.Container{pod.Containers[0]}, pod.InitContainers...) {
			By("container " + c.Name)
			env := map[string]corev1.EnvVar{}
			for _, e := range c.Env {
				Expect(env).NotTo(HaveKey(e.Name), "duplicate env %s", e.Name)
				env[e.Name] = e
				Expect(e.Value).NotTo(ContainSubstring("REAL"))
				if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
					Expect(e.ValueFrom.SecretKeyRef.Name).NotTo(Equal("rc-run-creds"), "%s still reads the run's credential Secret", e.Name)
				}
			}
			Expect(env).NotTo(HaveKey("CLAUDE_CREDENTIALS_WRITEBACK_URL"))
			Expect(env).NotTo(HaveKey("CLAUDE_CREDENTIALS_WRITEBACK_TOKEN"))
			file := env["CLAUDE_LOGIN_CREDENTIALS_JSON"]
			Expect(file.ValueFrom).To(BeNil())
			var parsed map[string]map[string]any
			Expect(json.Unmarshal([]byte(file.Value), &parsed)).To(Succeed())
			Expect(parsed).To(HaveLen(1))
			o := parsed["claudeAiOauth"]
			Expect(o["accessToken"]).To(Equal(aktisv1alpha2.ClaudeOAuthPlaceholder("default", remote)))
			Expect(o["refreshToken"]).To(Equal(aktisv1alpha2.ClaudeOAuthRefreshPlaceholder("default", remote)))
			Expect(o["expiresAt"]).To(BeNumerically("==", aktisv1alpha2.ClaudePlaceholderExpiresAt))
			Expect(o["subscriptionType"]).To(Equal("max"))
			Expect(o["rateLimitTier"]).To(Equal("default_claude_max_20x"))
			Expect(o["scopes"]).To(ConsistOf("user:inference", "user:profile", "user:sessions:claude_code"))
		}
	})

	It("drops a login no claudeOAuth auth covers instead of handing the pod the real one", func() {
		pod := &egressPod{byEnv: map[string]string{}, bySecret: map[string]string{}}
		static, secrets, _ := pod.apply(nil, []aktisv1alpha2.SecretEnvVar{
			{Name: "CLAUDE_LOGIN_CREDENTIALS_JSON", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "c", Key: "k"}},
			{Name: "CLAUDE_CREDENTIALS_WRITEBACK_TOKEN", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "c", Key: "t"}},
			{Name: "KEEP", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "c", Key: "keep"}},
		})
		Expect(static).To(BeEmpty())
		Expect(secrets).To(HaveLen(1))
		Expect(secrets[0].Name).To(Equal("KEEP"))
	})

	It("gives a secretEnv entry naming a static login's Secret key under another name the placeholder file", func() {
		create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "static-login", Namespace: "default"}, Data: map[string][]byte{"login": []byte(realBlob)}})
		c := aktisv1alpha2.EgressClaudeOAuth{SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "static-login", Key: "login"}}
		run := &aktisv1alpha2.AgentRun{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "default"}}
		rec := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Egress: cfg}
		pod := &egressPod{byEnv: map[string]string{}, bySecret: map[string]string{}}
		Expect(rec.claudeOAuthPlaceholder(ctx, run, &aktisv1alpha2.AgentRevision{}, "default", c, func(string) (string, error) { return "", nil }, pod)).To(Succeed())
		static, secrets, _ := pod.apply(nil, []aktisv1alpha2.SecretEnvVar{
			{Name: "SOME_OTHER_NAME", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "static-login", Key: "login"}},
		})
		Expect(secrets).To(BeEmpty())
		env := map[string]string{}
		for _, e := range static {
			env[e.Name] = e.Value
			Expect(e.Value).NotTo(ContainSubstring("REAL"))
		}
		Expect(env).To(HaveKey("SOME_OTHER_NAME"))
		Expect(env["SOME_OTHER_NAME"]).To(ContainSubstring(aktisv1alpha2.ClaudeOAuthPlaceholder("default", c)))
	})

	It("refuses a static login whose EgressPolicy is outside the run's namespace", func() {
		c := aktisv1alpha2.EgressClaudeOAuth{SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "static-login", Key: "login"}}
		run := &aktisv1alpha2.AgentRun{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "default"}}
		rec := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Egress: cfg}
		pod := &egressPod{byEnv: map[string]string{}, bySecret: map[string]string{}}
		err := rec.claudeOAuthPlaceholder(ctx, run, &aktisv1alpha2.AgentRevision{}, "elsewhere", c, func(string) (string, error) { return "", nil }, pod)
		var unsupported *egressUnsupported
		Expect(errors.As(err, &unsupported)).To(BeTrue())
		Expect(err.Error()).To(ContainSubstring("elsewhere/static-login"))
	})

	It("builds a placeholder file without the real one, and from a flat one", func() {
		c := aktisv1alpha2.EgressClaudeOAuth{SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}}
		var parsed map[string]map[string]any
		Expect(json.Unmarshal([]byte(ClaudePlaceholderCredentials("", aktisv1alpha2.ClaudeOAuthPlaceholder("ns", c), "r")), &parsed)).To(Succeed())
		Expect(parsed["claudeAiOauth"]["accessToken"]).To(HavePrefix("aktis-placeholder-claudeoauth-secret-"))
		Expect(parsed["claudeAiOauth"]["scopes"]).To(ContainElement("user:inference"))
		Expect(json.Unmarshal([]byte(ClaudePlaceholderCredentials(`{"accessToken":"x","idToken":"y","subscriptionType":"pro"}`, "a", "r")), &parsed)).To(Succeed())
		Expect(parsed["claudeAiOauth"]).To(Equal(map[string]any{
			"accessToken": "a", "refreshToken": "r", "expiresAt": float64(aktisv1alpha2.ClaudePlaceholderExpiresAt),
			"subscriptionType": "pro", "scopes": []any{"user:inference", "user:profile", "user:sessions:claude_code"},
		}))
	})

	It("copies no nested object or unlisted field into the placeholder, flat or nested", func() {
		for _, real := range []string{
			`{"accessToken":"x","refreshToken":"y","expiresAt":1,"rateLimitTier":"t","mcpOAuth":{"srv":{"accessToken":"real-mcp","refreshToken":"real-mcp-r"}},"other":"z"}`,
			`{"claudeAiOauth":{"accessToken":"x","refreshToken":"y","rateLimitTier":"t","mcpOAuth":{"srv":{"accessToken":"real-mcp"}},"other":"z"},"mcpOAuth":{"srv":{"accessToken":"real-mcp"}}}`,
		} {
			file := ClaudePlaceholderCredentials(real, "a", "r")
			Expect(file).NotTo(ContainSubstring("real-mcp"))
			var parsed map[string]map[string]any
			Expect(json.Unmarshal([]byte(file), &parsed)).To(Succeed())
			Expect(parsed).To(HaveLen(1))
			Expect(parsed["claudeAiOauth"]).To(Equal(map[string]any{
				"accessToken": "a", "refreshToken": "r", "expiresAt": float64(aktisv1alpha2.ClaudePlaceholderExpiresAt),
				"rateLimitTier": "t", "scopes": []any{"user:inference", "user:profile", "user:sessions:claude_code"},
			}))
		}
		// A listed field holding an object is dropped too.
		Expect(ClaudePlaceholderCredentials(`{"subscriptionType":{"accessToken":"real-x"},"scopes":[{"t":"real-y"}]}`, "a", "r")).NotTo(ContainSubstring("real-"))
	})
})
