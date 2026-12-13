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
	"net/url"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

var _ = Describe("AgentRun Controller with egress enforcement", func() {
	ctx := context.Background()
	const agentName = "egress-agent"
	key := []byte("0123456789abcdef0123456789abcdef-test-key")

	cfg := EgressConfig{
		Enabled:           true,
		ProxyHost:         "egress-proxy.default.svc.cluster.local:3128",
		ProxyNamespace:    "default",
		ProxyPodLabels:    map[string]string{"app.kubernetes.io/name": "egress-proxy"},
		ProxyPort:         3128,
		KeySecret:         "egress-key",
		KeySecretKey:      "key",
		CAConfigMap:       "egress-ca",
		CallbackPodLabels: map[string]string{"app.kubernetes.io/component": "gateway"},
		DNSPodLabels:      map[string]string{"k8s-app": "kube-dns"},
	}

	create := func(obj client.Object) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, obj) })
	}
	reconcileRun := func(r *aktisv1alpha2.AgentRun) (reconcile.Result, *aktisv1alpha2.AgentRun) {
		GinkgoHelper()
		rec := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Egress: cfg}
		res, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(r)})
		Expect(err).NotTo(HaveOccurred())
		var got aktisv1alpha2.AgentRun
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(r), &got)).To(Succeed())
		return res, &got
	}
	newRun := func(name, rev string, mutate func(*aktisv1alpha2.AgentRun)) *aktisv1alpha2.AgentRun {
		GinkgoHelper()
		r := &aktisv1alpha2.AgentRun{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: aktisv1alpha2.AgentRunSpec{
				AgentRef: agentName, RevisionRef: rev, Goal: "do the thing", Callback: testAgentCallback(),
			},
		}
		if mutate != nil {
			mutate(r)
		}
		create(r)
		return r
	}
	revisionWith := func(name string, w *aktisv1alpha2.Workload, policies []string, model *aktisv1alpha2.RevisionModel) *aktisv1alpha2.AgentRevision {
		GinkgoHelper()
		rev := createReadyRevision(ctx, name, agentName, w)
		// Spec is immutable once created; recreate with egress set.
		Expect(k8sClient.Delete(ctx, rev)).To(Succeed())
		Eventually(func() bool {
			return k8sClient.Get(ctx, client.ObjectKeyFromObject(rev), &aktisv1alpha2.AgentRevision{}) != nil
		}).Should(BeTrue())
		fresh := &aktisv1alpha2.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}, Spec: rev.Spec}
		for _, p := range policies {
			fresh.Spec.Egress.PolicyRefs = append(fresh.Spec.Egress.PolicyRefs, aktisv1alpha2.LocalObjectReference{Name: p})
		}
		fresh.Spec.Model = model
		create(fresh)
		fresh.Status.Conditions = []metav1.Condition{{Type: aktisv1alpha2.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.Now()}}
		Expect(k8sClient.Status().Update(ctx, fresh)).To(Succeed())
		return fresh
	}

	It("waits for the proxy's CA ConfigMap instead of starting an unrestricted pod", func() {
		rev := revisionWith("egress-agent-aaaaaaaaaa", nil, nil, nil)
		r := newRun("egress-wait", rev.Name, nil)
		res, got := reconcileRun(r)
		Expect(res.RequeueAfter).To(Equal(10 * time.Second))
		Expect(got.Status.JobName).To(BeEmpty())
		var np networkingv1.NetworkPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &np)).NotTo(Succeed())
	})

	It("waits for the proxy's key Secret instead of failing the run", func() {
		create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "egress-ca", Namespace: "default"}, Data: map[string]string{"ca.crt": "CA", "bundle.crt": "ROOTS+CA"}})
		rev := revisionWith("egress-agent-dddddddddd", nil, nil, nil)
		r := newRun("egress-wait-key", rev.Name, nil)
		res, got := reconcileRun(r)
		Expect(res.RequeueAfter).To(Equal(10 * time.Second))
		Expect(got.Status.JobName).To(BeEmpty())
		Expect(got.Status.Phase).NotTo(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		var np networkingv1.NetworkPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &np)).NotTo(Succeed())
	})

	It("fails a run whose model credential the proxy can't read, saying why", func() {
		create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "egress-key", Namespace: "default"}, Data: map[string][]byte{"key": key}})
		create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "egress-ca", Namespace: "default"}, Data: map[string]string{"ca.crt": "CA", "bundle.crt": "ROOTS+CA"}})
		rev := revisionWith("egress-agent-eeeeeeeeee", nil, nil, &aktisv1alpha2.RevisionModel{
			ConfigRef: aktisv1alpha2.ObjectReference{Name: "shared", Namespace: "models"}, Provider: aktisv1alpha2.ModelProviderAnthropic, Model: "claude-x",
			Credential: &aktisv1alpha2.ModelCredential{SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "anthropic", Key: "key"}},
		})
		r := newRun("egress-xns-model", rev.Name, nil)
		_, got := reconcileRun(r)
		Expect(got.Status.Phase).To(Equal(aktisv1alpha2.AgentRunPhaseFailed))
		Expect(got.Status.Message).To(ContainSubstring(`namespace "models"`))
		Expect(got.Status.JobName).To(BeEmpty())
	})

	It("isolates the pod and swaps proxy-injected credentials for placeholders", func() {
		create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "egress-key", Namespace: "default"}, Data: map[string][]byte{"key": key}})
		create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "egress-ca", Namespace: "default"}, Data: map[string]string{"ca.crt": "CA", "bundle.crt": "ROOTS+CA"}})
		create(&aktisv1alpha2.IdentityProvider{
			ObjectMeta: metav1.ObjectMeta{Name: "github", Namespace: "default"},
			Spec:       aktisv1alpha2.IdentityProviderSpec{EnvVar: "GITHUB_TOKEN", Label: "GitHub"},
		})
		create(&aktisv1alpha2.IdentityProvider{
			ObjectMeta: metav1.ObjectMeta{Name: "claude", Namespace: "default"},
			Spec:       aktisv1alpha2.IdentityProviderSpec{EnvVar: "CLAUDE_CODE_OAUTH_TOKEN", Label: "Claude", Flow: aktisv1alpha2.IdentityProviderFlowClaudeCLISetupToken},
		})
		appKey := aktisv1alpha2.SecretKeySelector{Name: "swe-secrets", Key: "GITHUB_APP_PRIVATE_KEY"}
		create(&aktisv1alpha2.EgressPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "github", Namespace: "default"},
			Spec: aktisv1alpha2.EgressPolicySpec{Destinations: []aktisv1alpha2.EgressDestination{
				{
					Origin: "https://api.github.com",
					Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, GitHubApp: &aktisv1alpha2.EgressGitHubApp{
						AppIDSecretKeyRef:      aktisv1alpha2.SecretKeySelector{Name: "swe-secrets", Key: "GITHUB_APP_ID"},
						PrivateKeySecretKeyRef: appKey,
						InstallationID:         "42",
					}},
					AlternateAuth: []aktisv1alpha2.EgressAuth{{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, IdentityProvider: "github"}},
				},
				{Origin: "https://registry.npmjs.org"},
			}},
		})
		create(&aktisv1alpha2.EgressPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "anthropic", Namespace: "default"},
			Spec: aktisv1alpha2.EgressPolicySpec{Destinations: []aktisv1alpha2.EgressDestination{{
				Origin: "https://api.anthropic.com",
				Auth:   &aktisv1alpha2.EgressAuth{Header: "x-api-key", SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "swe-secrets", Key: "ANTHROPIC_API_KEY"}},
			}}},
		})
		passkey := aktisv1alpha2.SecretKeySelector{Name: "glyph", Key: "credential.json"}
		create(&aktisv1alpha2.EgressPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pocket-id", Namespace: "default"},
			Spec: aktisv1alpha2.EgressPolicySpec{Destinations: []aktisv1alpha2.EgressDestination{{
				Origin: "https://pocket-id.example.com",
				Auth:   &aktisv1alpha2.EgressAuth{PocketIDPasskey: &aktisv1alpha2.EgressPocketIDPasskey{SecretKeyRef: passkey}},
			}}},
		})

		rev := revisionWith("egress-agent-bbbbbbbbbb", &aktisv1alpha2.Workload{
			Image: "example.com/agent:1", ServiceAccountName: "agent",
			Env: []aktisv1alpha2.EnvVar{{Name: "HTTPS_PROXY", Value: "http://sneaky:3128"}, {Name: "GITHUB_APP_SLUG", Value: "bot"}},
			SecretEnv: []aktisv1alpha2.SecretEnvVar{
				{Name: "ANTHROPIC_API_KEY", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "swe-secrets", Key: "ANTHROPIC_API_KEY"}},
				{Name: "GITHUB_APP_PRIVATE_KEY", SecretRef: appKey},
				{Name: "GITHUB_APP_ID", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "swe-secrets", Key: "GITHUB_APP_ID"}},
				{Name: "GLYPH_AGENT_PASSKEY", SecretRef: passkey},
				{Name: "PREVIEW_PASSWORD", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "preview", Key: "password"}},
			},
			InitContainers: []aktisv1alpha2.InitContainer{{Name: "seed", Image: "example.com/seed:1"}},
		}, []string{"github", "anthropic", "pocket-id", "missing-policy"}, &aktisv1alpha2.RevisionModel{
			ConfigRef: aktisv1alpha2.ObjectReference{Name: "swe"}, Provider: aktisv1alpha2.ModelProviderAnthropic, Model: "claude-x",
			Credential: &aktisv1alpha2.ModelCredential{IdentityProvider: "claude"},
		})
		r := newRun("egress-run", rev.Name, func(r *aktisv1alpha2.AgentRun) {
			r.Spec.SecretEnv = []aktisv1alpha2.SecretEnvVar{
				{Name: "GITHUB_TOKEN", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "run-creds", Key: "GITHUB_TOKEN"}},
				{Name: "CLAUDE_CODE_OAUTH_TOKEN", SecretRef: aktisv1alpha2.SecretKeySelector{Name: "run-creds", Key: "CLAUDE_CODE_OAUTH_TOKEN"}},
			}
		})
		_, got := reconcileRun(r)
		Expect(got.Status.JobName).To(Equal(r.Name))

		By("a default-deny NetworkPolicy owned by the run")
		var np networkingv1.NetworkPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &np)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, &np) })
		Expect(np.OwnerReferences).To(HaveLen(1))
		Expect(np.Spec.PodSelector.MatchLabels).To(HaveKeyWithValue("core.aktis.ai/agentrun", r.Name))
		Expect(np.Spec.PolicyTypes).To(ConsistOf(networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress))
		Expect(np.Spec.Ingress).To(BeEmpty())
		Expect(np.Spec.Egress).To(HaveLen(3))
		Expect(np.Spec.Egress[0].Ports[0].Port.IntValue()).To(Equal(53))
		Expect(np.Spec.Egress[0].To[0].PodSelector.MatchLabels).To(HaveKeyWithValue("k8s-app", "kube-dns"))
		Expect(np.Spec.Egress[1].To[0].PodSelector.MatchLabels).To(Equal(cfg.ProxyPodLabels))
		Expect(np.Spec.Egress[1].To[0].NamespaceSelector.MatchLabels).To(HaveKeyWithValue("kubernetes.io/metadata.name", "default"))
		Expect(np.Spec.Egress[1].Ports[0].Port.IntValue()).To(Equal(3128))
		Expect(np.Spec.Egress[2].To[0].PodSelector.MatchLabels).To(Equal(cfg.CallbackPodLabels))
		Expect(np.Spec.Egress[2].Ports[0].Port.IntValue()).To(Equal(8080))

		By("the run's proxy URL in a Secret it owns, with an HMAC credential")
		var s corev1.Secret
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name + "-egress"}, &s)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, &s) })
		Expect(s.OwnerReferences).To(HaveLen(1))
		u, err := url.Parse(string(s.Data["proxy-url"]))
		Expect(err).NotTo(HaveOccurred())
		Expect(u.Host).To(Equal(cfg.ProxyHost))
		Expect(u.User.Username()).To(Equal(r.Name))
		pw, _ := u.User.Password()
		Expect(pw).To(Equal(EgressRunToken(key, "default", r.Name)))

		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &job)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground))
		})
		pod := job.Spec.Template.Spec
		By("no ServiceAccount token in the pod, and no kubeconfig without an API server destination")
		Expect(pod.ServiceAccountName).To(Equal("agent"))
		Expect(pod.AutomountServiceAccountToken).To(HaveValue(BeFalse()))
		Expect(s.Data).NotTo(HaveKey("kubeconfig"))
		for _, v := range pod.Volumes {
			Expect(v.Name).NotTo(Equal("aktis-egress-kubeconfig"))
		}
		for _, c := range append([]corev1.Container{pod.Containers[0]}, pod.InitContainers...) {
			for _, e := range c.Env {
				Expect(e.Name).NotTo(Equal("KUBECONFIG"))
			}
		}
		for _, c := range append([]corev1.Container{pod.Containers[0]}, pod.InitContainers...) {
			By("container " + c.Name)
			env := map[string]corev1.EnvVar{}
			for _, e := range c.Env {
				Expect(env).NotTo(HaveKey(e.Name), "duplicate env %s", e.Name)
				env[e.Name] = e
			}
			// Proxy-injected credentials are fixed placeholders, not Secret refs.
			Expect(env["ANTHROPIC_API_KEY"].ValueFrom).To(BeNil())
			Expect(env["ANTHROPIC_API_KEY"].Value).To(Equal(aktisv1alpha2.SecretKeyPlaceholder("default", "swe-secrets", "ANTHROPIC_API_KEY")))
			Expect(env["GITHUB_APP_PRIVATE_KEY"].Value).To(Equal(aktisv1alpha2.GitHubAppPlaceholder("default", appKey)))
			Expect(env["GITHUB_TOKEN"].Value).To(Equal("aktis-placeholder-idp-github"))
			Expect(env["CLAUDE_CODE_OAUTH_TOKEN"].Value).To(Equal("aktis-placeholder-idp-claude"))
			// What the proxy does not inject stays a real secretEnv.
			Expect(env["GITHUB_APP_ID"].ValueFrom.SecretKeyRef.Key).To(Equal("GITHUB_APP_ID"))
			Expect(env["PREVIEW_PASSWORD"].ValueFrom.SecretKeyRef.Name).To(Equal("preview"))
			// A passkey the proxy signs in with never reaches the pod, even
			// when a secretEnv entry still references it.
			Expect(env["GLYPH_AGENT_PASSKEY"].ValueFrom).To(BeNil())
			Expect(env["GLYPH_AGENT_PASSKEY"].Value).To(Equal(aktisv1alpha2.PocketIDPasskeyPlaceholder("default", passkey)))
			// Proxy env from the run's Secret; the workload can't override it.
			for _, n := range []string{"HTTPS_PROXY", "HTTP_PROXY", "https_proxy", "http_proxy"} {
				Expect(env[n].ValueFrom.SecretKeyRef.Name).To(Equal(r.Name + "-egress"))
				Expect(env[n].ValueFrom.SecretKeyRef.Key).To(Equal("proxy-url"))
			}
			Expect(env["NO_PROXY"].Value).To(Equal("localhost,127.0.0.1,::1,callback.test"))
			Expect(env["NODE_EXTRA_CA_CERTS"].Value).To(Equal("/etc/aktis/egress-ca/ca.crt"))
			for _, n := range []string{"SSL_CERT_FILE", "GIT_SSL_CAINFO", "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE"} {
				Expect(env[n].Value).To(Equal("/etc/aktis/egress-ca/bundle.crt"))
			}
			Expect(env["AKTIS_EGRESS"].Value).To(Equal("proxy"))
			var mounted bool
			for _, m := range c.VolumeMounts {
				mounted = mounted || (m.MountPath == "/etc/aktis/egress-ca" && m.ReadOnly)
			}
			Expect(mounted).To(BeTrue())
		}
		var caVol *corev1.Volume
		for i := range pod.Volumes {
			if pod.Volumes[i].ConfigMap != nil && pod.Volumes[i].ConfigMap.Name == "egress-ca" {
				caVol = &pod.Volumes[i]
			}
		}
		Expect(caVol).NotTo(BeNil())
		// No credential Secret reference left but the ones egress leaves alone.
		for _, e := range pod.Containers[0].Env {
			if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
				Expect(e.ValueFrom.SecretKeyRef.Name).To(BeElementOf("swe-secrets", "preview", r.Name+"-egress", testCallbackSecret.Name))
				if e.ValueFrom.SecretKeyRef.Name == "swe-secrets" {
					Expect(e.Name).To(Equal("GITHUB_APP_ID"))
				}
			}
			Expect(strings.Contains(e.Value, "sneaky")).To(BeFalse())
		}
	})

	It("gives a pod whose policy reaches the API server a credential-free kubeconfig through the proxy", func() {
		create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "egress-key", Namespace: "default"}, Data: map[string][]byte{"key": key}})
		create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "egress-ca", Namespace: "default"}, Data: map[string]string{"ca.crt": "CA", "bundle.crt": "ROOTS+CA"}})
		create(&aktisv1alpha2.EgressPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster-read", Namespace: "default"},
			Spec: aktisv1alpha2.EgressPolicySpec{Destinations: []aktisv1alpha2.EgressDestination{
				{Origin: "https://github.com"},
				{Origin: "https://10.43.0.1", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, ServiceAccountToken: &aktisv1alpha2.EgressServiceAccountToken{}}},
			}},
		})
		rev := revisionWith("egress-agent-cccccccccc", &aktisv1alpha2.Workload{
			Image: "example.com/agent:1", ServiceAccountName: "agent",
			Env:            []aktisv1alpha2.EnvVar{{Name: "KUBECONFIG", Value: "/elsewhere"}},
			InitContainers: []aktisv1alpha2.InitContainer{{Name: "seed", Image: "example.com/seed:1"}},
		}, []string{"cluster-read"}, nil)
		r := newRun("egress-kube", rev.Name, nil)

		withNoProxy := cfg
		withNoProxy.NoProxy = []string{"10.43.0.0/16", ".svc", "internal.example"}
		rec := &AgentRunReconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), Egress: withNoProxy}
		_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(r)})
		Expect(err).NotTo(HaveOccurred())

		var s corev1.Secret
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name + "-egress"}, &s)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, &s) })
		var np networkingv1.NetworkPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &np)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, &np) })
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &job)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground))
		})

		By("the kubeconfig: the policy's origin, the proxy CA, the proxy, the run's namespace, no credentials")
		kc, err := clientcmd.Load(s.Data["kubeconfig"])
		Expect(err).NotTo(HaveOccurred())
		kctx := kc.Contexts[kc.CurrentContext]
		Expect(kctx).NotTo(BeNil())
		Expect(kctx.Namespace).To(Equal("default"))
		cluster := kc.Clusters[kctx.Cluster]
		Expect(cluster.Server).To(Equal("https://10.43.0.1"))
		Expect(cluster.CertificateAuthority).To(Equal("/etc/aktis/egress-ca/ca.crt"))
		Expect(cluster.ProxyURL).To(Equal(string(s.Data["proxy-url"])))
		user := kc.AuthInfos[kctx.AuthInfo]
		Expect(user).NotTo(BeNil())
		Expect(user.Token).To(BeEmpty())
		Expect(user.TokenFile).To(BeEmpty())
		Expect(user.ClientCertificate + user.ClientKey + user.Username + user.Password).To(BeEmpty())
		Expect(user.ClientCertificateData).To(BeEmpty())
		Expect(user.Exec).To(BeNil())
		Expect(user.AuthProvider).To(BeNil())

		pod := job.Spec.Template.Spec
		Expect(pod.AutomountServiceAccountToken).To(HaveValue(BeFalse()))
		var kvol *corev1.Volume
		for i := range pod.Volumes {
			if pod.Volumes[i].Name == "aktis-egress-kubeconfig" {
				kvol = &pod.Volumes[i]
			}
		}
		Expect(kvol).NotTo(BeNil())
		Expect(kvol.Secret.SecretName).To(Equal(r.Name + "-egress"))
		// Only the kubeconfig key, as "config".
		Expect(kvol.Secret.Items).To(Equal([]corev1.KeyToPath{{Key: "kubeconfig", Path: "config"}}))
		for _, c := range append([]corev1.Container{pod.Containers[0]}, pod.InitContainers...) {
			By("container " + c.Name)
			env := map[string]corev1.EnvVar{}
			for _, e := range c.Env {
				Expect(env).NotTo(HaveKey(e.Name), "duplicate env %s", e.Name)
				env[e.Name] = e
			}
			Expect(env["KUBECONFIG"].Value).To(Equal("/etc/aktis/kube/config"))
			// Kept as configured, the CIDR holding the API server included:
			// the kubeconfig's proxy-url wins over NO_PROXY for kubectl.
			Expect(env["NO_PROXY"].Value).To(Equal("localhost,127.0.0.1,::1,callback.test,10.43.0.0/16,.svc,internal.example"))
			Expect(c.VolumeMounts).To(ContainElement(corev1.VolumeMount{Name: "aktis-egress-kubeconfig", MountPath: "/etc/aktis/kube", ReadOnly: true}))
		}
	})

	It("follows the kubeconfig a retried run's Secret already holds, after its policy changed", func() {
		create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "egress-key", Namespace: "default"}, Data: map[string][]byte{"key": key}})
		create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "egress-ca", Namespace: "default"}, Data: map[string]string{"ca.crt": "CA", "bundle.crt": "ROOTS+CA"}})
		create(&aktisv1alpha2.EgressPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster-read-moved", Namespace: "default"},
			Spec: aktisv1alpha2.EgressPolicySpec{Destinations: []aktisv1alpha2.EgressDestination{
				{Origin: "https://10.43.0.1", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, ServiceAccountToken: &aktisv1alpha2.EgressServiceAccountToken{}}},
			}},
		})
		rev := revisionWith("egress-agent-eeeeeeeeee", &aktisv1alpha2.Workload{Image: "example.com/agent:1", ServiceAccountName: "agent"}, []string{"cluster-read-moved"}, nil)

		// What an earlier reconcile wrote before its Job create failed, under
		// the policy as it was then.
		seed := func(r *aktisv1alpha2.AgentRun, kubeServer string) *corev1.Secret {
			GinkgoHelper()
			var run aktisv1alpha2.AgentRun
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(r), &run)).To(Succeed())
			proxyURL := (&url.URL{Scheme: "http", User: url.UserPassword(run.Name, EgressRunToken(key, run.Namespace, run.Name)), Host: cfg.ProxyHost}).String()
			sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: run.Name + "-egress", Namespace: "default"}, Data: map[string][]byte{"proxy-url": []byte(proxyURL)}}
			if kubeServer != "" {
				kc, err := egressKubeconfig(kubeServer, proxyURL, run.Namespace)
				Expect(err).NotTo(HaveOccurred())
				sec.Data["kubeconfig"] = kc
			}
			Expect(controllerutil.SetControllerReference(&run, sec, k8sClient.Scheme())).To(Succeed())
			create(sec)
			return sec
		}
		jobOf := func(r *aktisv1alpha2.AgentRun) corev1.PodSpec {
			GinkgoHelper()
			_, got := reconcileRun(r)
			Expect(got.Status.Phase).NotTo(Equal(aktisv1alpha2.AgentRunPhaseFailed), "%v", got.Status.Conditions)
			var job batchv1.Job
			Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: r.Name}, &job)).To(Succeed())
			DeferCleanup(func() {
				_ = k8sClient.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground))
				_ = k8sClient.Delete(ctx, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: r.Name, Namespace: "default"}})
			})
			return job.Spec.Template.Spec
		}
		hasKubeconfig := func(pod corev1.PodSpec) bool {
			for _, v := range pod.Volumes {
				if v.Name == "aktis-egress-kubeconfig" {
					return true
				}
			}
			return false
		}

		By("a kubeconfig for the API server's old address is kept and mounted")
		moved := newRun("egress-kube-moved", rev.Name, nil)
		before := seed(moved, "https://10.43.0.9")
		Expect(hasKubeconfig(jobOf(moved))).To(BeTrue())
		var after corev1.Secret
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(before), &after)).To(Succeed())
		Expect(after.Data).To(Equal(before.Data))

		By("a Secret with no kubeconfig: the pod mounts none")
		added := newRun("egress-kube-added", rev.Name, nil)
		seed(added, "")
		pod := jobOf(added)
		Expect(hasKubeconfig(pod)).To(BeFalse())
		for _, e := range pod.Containers[0].Env {
			Expect(e.Name).NotTo(Equal("KUBECONFIG"))
		}
	})
})

var _ = Describe("noProxyCovers", func() {
	DescribeTable("an API server host", func(entry, host string, want bool) {
		Expect(noProxyCovers(entry, host)).To(Equal(want))
	},
		Entry("star", "*", "10.43.0.1", true),
		Entry("the IP", "10.43.0.1", "10.43.0.1", true),
		Entry("the IP with a port", "10.43.0.1:443", "10.43.0.1", true),
		Entry("a CIDR holding it", "10.0.0.0/8", "10.43.0.1", true),
		Entry("a CIDR not holding it", "192.168.0.0/16", "10.43.0.1", false),
		Entry("another IP", "10.43.0.2", "10.43.0.1", false),
		Entry("a domain, for an IP", ".svc", "10.43.0.1", false),
		Entry("a domain suffix", ".svc", "kubernetes.default.svc", true),
		Entry("a bare domain covers subdomains", "default.svc", "kubernetes.default.svc", true),
		Entry("a wildcard domain", "*.svc", "kubernetes.default.svc", true),
		Entry("another domain", "example.com", "kubernetes.default.svc", false),
		Entry("not a suffix match", "fault.svc", "kubernetes.default.svc", false),
		Entry("an IPv6 address", "[fd00::1]", "fd00::1", true),
	)
})

var _ = Describe("EgressConfigFromEnv", func() {
	It("is off by default and refuses an incomplete config", func() {
		c, err := EgressConfigFromEnv()
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Enabled).To(BeFalse())

		GinkgoT().Setenv("EGRESS_ENABLED", "true")
		GinkgoT().Setenv("EGRESS_PROXY_HOST", "p:3128")
		_, err = EgressConfigFromEnv()
		Expect(err).To(MatchError(ContainSubstring("EGRESS_CA_CONFIGMAP")))

		GinkgoT().Setenv("EGRESS_PROXY_NAMESPACE", "aktis")
		GinkgoT().Setenv("EGRESS_KEY_SECRET", "k")
		GinkgoT().Setenv("EGRESS_CA_CONFIGMAP", "ca")
		GinkgoT().Setenv("EGRESS_PROXY_POD_LABELS", "a=b, c=d")
		GinkgoT().Setenv("EGRESS_CALLBACK_PORT", "8081")
		c, err = EgressConfigFromEnv()
		Expect(err).NotTo(HaveOccurred())
		Expect(c.ProxyPodLabels).To(Equal(map[string]string{"a": "b", "c": "d"}))
		Expect(c.CallbackPort).To(Equal(int32(8081)))
		Expect(c.ProxyPort).To(Equal(int32(3128)))
	})
})

var _ = Describe("egress placeholders", func() {
	It("match the proxy's test vectors", func() {
		// Pinned on both sides (internal/egressproxy placeholders_test.go).
		Expect(aktisv1alpha2.SecretKeyPlaceholder("aktis", "swe", "ANTHROPIC_API_KEY")).To(Equal("aktis-placeholder-secret-cfb050a8e3a3201c"))
		Expect(aktisv1alpha2.IdentityProviderPlaceholder("github")).To(Equal("aktis-placeholder-idp-github"))
		Expect(aktisv1alpha2.GitHubAppPlaceholder("aktis", aktisv1alpha2.SecretKeySelector{Name: "swe", Key: "GITHUB_APP_PRIVATE_KEY"})).To(Equal("aktis-placeholder-githubapp-a503108330782586"))
		remote := aktisv1alpha2.EgressClaudeOAuth{IdentityProvider: "claude-remote"}
		Expect(aktisv1alpha2.ClaudeOAuthPlaceholder("aktis", remote)).To(Equal("aktis-placeholder-claudeoauth-idp-claude-remote"))
		Expect(aktisv1alpha2.ClaudeOAuthRefreshPlaceholder("aktis", remote)).To(Equal("aktis-placeholder-claudeoauth-refresh-idp-claude-remote"))
		static := aktisv1alpha2.EgressClaudeOAuth{SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "swe", Key: "CLAUDE_LOGIN_CREDENTIALS_JSON"}}
		Expect(aktisv1alpha2.ClaudeOAuthPlaceholder("aktis", static)).To(Equal("aktis-placeholder-claudeoauth-secret-c23d6cc90b83f858"))
		Expect(aktisv1alpha2.ServiceAccountTokenPlaceholder).To(Equal("aktis-placeholder-serviceaccount-token"))
		Expect(aktisv1alpha2.PocketIDPasskeyPlaceholder("aktis", aktisv1alpha2.SecretKeySelector{Name: "glyph-agent-passkey", Key: "credential.json"})).To(Equal("aktis-placeholder-pocketidpasskey-703055cc3e07e8d5"))
	})
})

var _ = Describe("EgressPolicy admission", func() {
	ctx := context.Background()
	app := &aktisv1alpha2.EgressGitHubApp{
		AppIDSecretKeyRef:      aktisv1alpha2.SecretKeySelector{Name: "s", Key: "id"},
		PrivateKeySecretKeyRef: aktisv1alpha2.SecretKeySelector{Name: "s", Key: "key"},
	}
	policy := func(name string, d aktisv1alpha2.EgressDestination) *aktisv1alpha2.EgressPolicy {
		return &aktisv1alpha2.EgressPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       aktisv1alpha2.EgressPolicySpec{Destinations: []aktisv1alpha2.EgressDestination{d}},
		}
	}
	It("accepts a claudeOAuth login from either source", func() {
		for i, c := range []aktisv1alpha2.EgressClaudeOAuth{{IdentityProvider: "claude-remote"}, {SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}}} {
			p := policy(fmt.Sprintf("claude-ok-%d", i), aktisv1alpha2.EgressDestination{
				Origin: "https://claude.ai",
				Auth:   &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, ClaudeOAuth: &c},
			})
			Expect(k8sClient.Create(ctx, p)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, p) })
		}
	})
	It("accepts a githubApp default with an identityProvider alternate", func() {
		p := policy("gh-ok", aktisv1alpha2.EgressDestination{
			Origin:        "https://github.com",
			Auth:          &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBasicXAccessToken, GitHubApp: app},
			AlternateAuth: []aktisv1alpha2.EgressAuth{{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBasicXAccessToken, IdentityProvider: "github"}},
		})
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, p) })
	})
	It("accepts serviceAccountToken", func() {
		p := policy("sa-ok", aktisv1alpha2.EgressDestination{
			Origin: "https://10.43.0.1",
			Auth:   &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, ServiceAccountToken: &aktisv1alpha2.EgressServiceAccountToken{}},
		})
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, p) })
	})
	It("accepts pocketIDPasskey without a header", func() {
		p := policy("pocketid-ok", aktisv1alpha2.EgressDestination{
			Origin: "https://pocket-id.example.com",
			Auth:   &aktisv1alpha2.EgressAuth{PocketIDPasskey: &aktisv1alpha2.EgressPocketIDPasskey{SecretKeyRef: aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}}},
		})
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, p) })
	})
	DescribeTable("rejects", func(d aktisv1alpha2.EgressDestination, msg string) {
		err := k8sClient.Create(ctx, policy("gh-bad", d))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(msg))
	},
		Entry("two sources", aktisv1alpha2.EgressDestination{Origin: "https://github.com", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", IdentityProvider: "github", GitHubApp: app}}, "exactly one of"),
		Entry("no source", aktisv1alpha2.EgressDestination{Origin: "https://github.com", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization"}}, "exactly one of"),
		Entry("claudeOAuth beside another source", aktisv1alpha2.EgressDestination{Origin: "https://claude.ai", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", IdentityProvider: "claude", ClaudeOAuth: &aktisv1alpha2.EgressClaudeOAuth{IdentityProvider: "claude-remote"}}}, "exactly one of"),
		Entry("claudeOAuth with both of its sources", aktisv1alpha2.EgressDestination{Origin: "https://claude.ai", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", ClaudeOAuth: &aktisv1alpha2.EgressClaudeOAuth{IdentityProvider: "claude-remote", SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}}}}, "exactly one of secretKeyRef or identityProvider"),
		Entry("claudeOAuth with no source", aktisv1alpha2.EgressDestination{Origin: "https://claude.ai", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", ClaudeOAuth: &aktisv1alpha2.EgressClaudeOAuth{}}}, "exactly one of secretKeyRef or identityProvider"),
		Entry("serviceAccountToken beside another source", aktisv1alpha2.EgressDestination{Origin: "https://10.43.0.1", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}, ServiceAccountToken: &aktisv1alpha2.EgressServiceAccountToken{}}}, "exactly one of"),
		Entry("pocketIDPasskey beside another source", aktisv1alpha2.EgressDestination{Origin: "https://pocket-id.example.com", Auth: &aktisv1alpha2.EgressAuth{SecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}, PocketIDPasskey: &aktisv1alpha2.EgressPocketIDPasskey{SecretKeyRef: aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}}}}, "exactly one of"),
		Entry("pocketIDPasskey with a header", aktisv1alpha2.EgressDestination{Origin: "https://pocket-id.example.com", Auth: &aktisv1alpha2.EgressAuth{Header: "Cookie", PocketIDPasskey: &aktisv1alpha2.EgressPocketIDPasskey{SecretKeyRef: aktisv1alpha2.SecretKeySelector{Name: "s", Key: "k"}}}}, "header is required, except with pocketIDPasskey"),
		Entry("no header", aktisv1alpha2.EgressDestination{Origin: "https://github.com", Auth: &aktisv1alpha2.EgressAuth{IdentityProvider: "github"}}, "header is required"),
		Entry("alternateAuth without auth", aktisv1alpha2.EgressDestination{Origin: "https://github.com", AlternateAuth: []aktisv1alpha2.EgressAuth{{Header: "Authorization", IdentityProvider: "github"}}}, "alternateAuth requires auth"),
		Entry("prefix with scheme bearer", aktisv1alpha2.EgressDestination{Origin: "https://github.com", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: aktisv1alpha2.EgressAuthSchemeBearer, Prefix: "token ", IdentityProvider: "github"}}, "prefix"),
		Entry("an unknown scheme", aktisv1alpha2.EgressDestination{Origin: "https://github.com", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", Scheme: "digest", IdentityProvider: "github"}}, "Unsupported value"),
		Entry("both installation id forms", aktisv1alpha2.EgressDestination{Origin: "https://github.com", Auth: &aktisv1alpha2.EgressAuth{Header: "Authorization", GitHubApp: &aktisv1alpha2.EgressGitHubApp{
			AppIDSecretKeyRef: app.AppIDSecretKeyRef, PrivateKeySecretKeyRef: app.PrivateKeySecretKeyRef, InstallationID: "1",
			InstallationIDSecretKeyRef: &aktisv1alpha2.SecretKeySelector{Name: "s", Key: "inst"},
		}}}, "installationId"),
	)
})
