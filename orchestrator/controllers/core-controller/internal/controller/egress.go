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
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// EgressConfig is how agent pods reach the outside world when egress
// enforcement is on (ADR 0065 §5): a default-deny NetworkPolicy per run that
// allows only DNS, the aktis egress proxy and the engine's callback, plus
// proxy env and the proxy's CA bundle. Read from the environment the chart
// sets (EGRESS_*); off unless EGRESS_ENABLED=true.
type EgressConfig struct {
	Enabled bool
	// ProxyHost is the proxy Service as host:port.
	ProxyHost string
	// ProxyNamespace holds the proxy pods, its key Secret and its CA ConfigMap.
	ProxyNamespace string
	// ProxyPodLabels select the proxy pods for the NetworkPolicy.
	ProxyPodLabels map[string]string
	// ProxyPort is the proxy pods' container port.
	ProxyPort int32
	// KeySecret (in ProxyNamespace) holds the HMAC key a run's proxy
	// credential is derived from, under KeySecretKey.
	KeySecret    string
	KeySecretKey string
	// CAConfigMap (in ProxyNamespace) is the proxy's CA: ca.crt (the aktis CA)
	// and bundle.crt (system roots plus the aktis CA). Copied into a run's
	// namespace when that differs.
	CAConfigMap string
	// CallbackPodLabels / CallbackNamespace / CallbackPort select the engine's
	// callback receiver. Empty labels allow the callback port on any pod of
	// CallbackNamespace (default: the run's); port 0 takes the callback URL's.
	CallbackPodLabels map[string]string
	CallbackNamespace string
	CallbackPort      int32
	// DNSPodLabels select the cluster DNS pods (any namespace). Empty allows
	// port 53 to any destination.
	DNSPodLabels map[string]string
	// NoProxy is added to the pods' NO_PROXY (localhost and the callback host
	// are always there).
	NoProxy []string
}

// EgressConfigFromEnv reads EgressConfig from the EGRESS_* env.
func EgressConfigFromEnv() (EgressConfig, error) {
	c := EgressConfig{
		Enabled:           os.Getenv("EGRESS_ENABLED") == "true",
		ProxyHost:         os.Getenv("EGRESS_PROXY_HOST"),
		ProxyNamespace:    os.Getenv("EGRESS_PROXY_NAMESPACE"),
		ProxyPodLabels:    parseLabels(os.Getenv("EGRESS_PROXY_POD_LABELS")),
		KeySecret:         os.Getenv("EGRESS_KEY_SECRET"),
		KeySecretKey:      envOr("EGRESS_KEY_SECRET_KEY", "key"),
		CAConfigMap:       os.Getenv("EGRESS_CA_CONFIGMAP"),
		CallbackPodLabels: parseLabels(os.Getenv("EGRESS_CALLBACK_POD_LABELS")),
		CallbackNamespace: os.Getenv("EGRESS_CALLBACK_NAMESPACE"),
		DNSPodLabels:      parseLabels(os.Getenv("EGRESS_DNS_POD_LABELS")),
	}
	for h := range strings.SplitSeq(os.Getenv("EGRESS_NO_PROXY"), ",") {
		if h = strings.TrimSpace(h); h != "" {
			c.NoProxy = append(c.NoProxy, h)
		}
	}
	var err error
	if c.ProxyPort, err = envPort("EGRESS_PROXY_PORT", 3128); err != nil {
		return c, err
	}
	if c.CallbackPort, err = envPort("EGRESS_CALLBACK_PORT", 0); err != nil {
		return c, err
	}
	if !c.Enabled {
		return c, nil
	}
	var missing []string
	for name, v := range map[string]string{"EGRESS_PROXY_HOST": c.ProxyHost, "EGRESS_PROXY_NAMESPACE": c.ProxyNamespace, "EGRESS_KEY_SECRET": c.KeySecret, "EGRESS_CA_CONFIGMAP": c.CAConfigMap} {
		if v == "" {
			missing = append(missing, name)
		}
	}
	if len(c.ProxyPodLabels) == 0 {
		missing = append(missing, "EGRESS_PROXY_POD_LABELS")
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return c, fmt.Errorf("EGRESS_ENABLED=true needs %s", strings.Join(missing, ", "))
	}
	return c, nil
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envPort(name string, def int32) (int32, error) {
	v := os.Getenv(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil || n < 1 || n > 65535 {
		return 0, fmt.Errorf("%s=%q is not a port", name, v)
	}
	return int32(n), nil
}

// parseLabels reads "k=v,k2=v2".
func parseLabels(s string) map[string]string {
	out := map[string]string{}
	for kv := range strings.SplitSeq(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if ok && k != "" {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Where the proxy's CA appears in an agent pod.
const (
	egressCAMountDir   = "/etc/aktis/egress-ca"
	egressCAVolumeName = "aktis-egress-ca"
	egressCAKey        = "ca.crt"
	egressBundleKey    = "bundle.crt"
	egressProxyURLKey  = "proxy-url"
	// The kubeconfig of a run whose policies give the API server
	// auth.serviceAccountToken: a key of the run's egress Secret, mounted
	// alone at egressKubeconfigMountDir/config.
	egressKubeconfigKey        = "kubeconfig"
	egressKubeconfigVolumeName = "aktis-egress-kubeconfig"
	egressKubeconfigMountDir   = "/etc/aktis/kube"
)

// egressPod is what buildRunJob adds to an agent pod in egress mode.
type egressPod struct {
	// proxySecret holds the run's proxy URL (with its credential) under
	// egressProxyURLKey.
	proxySecret string
	noProxy     string
	caConfigMap string
	// byEnv replaces a secretEnv entry of that name with a literal
	// placeholder (an IdentityProvider's envVar).
	byEnv map[string]string
	// bySecret replaces a secretEnv entry referencing that Secret key
	// ("name/key", the run's namespace) with a literal placeholder.
	bySecret map[string]string
	// extraEnv are placeholders the pod gets even without a secretEnv entry
	// (the ModelConfig credential). They win over secretEnv of the same name.
	extraEnv []aktisv1alpha2.EnvVar
	// kubeServer is the first policy origin whose default auth is
	// serviceAccountToken (the cluster's API server, as the proxy reaches
	// it). When set, the pod gets a kubeconfig for it, in proxySecret.
	kubeServer string
}

// automountServiceAccountToken is the pod's setting: false in egress mode, so
// the pod holds no ServiceAccount token. The pod still runs as its
// ServiceAccount (the kubelet still pulls with its imagePullSecrets), and
// reaches the API server, if a policy allows it, through the proxy with
// auth.serviceAccountToken. Nil (the cluster default) outside egress mode,
// where the pod holds its real credentials anyway.
func (e *egressPod) automountServiceAccountToken() *bool {
	if e == nil {
		return nil
	}
	return ptr.To(false)
}

// egressEnvNames are set by egress mode and dropped from the workload's own env.
var egressEnvNames = map[string]bool{
	"HTTPS_PROXY": true, "HTTP_PROXY": true, "https_proxy": true, "http_proxy": true,
	"NO_PROXY": true, "no_proxy": true, "ALL_PROXY": true, "all_proxy": true,
	"NODE_USE_ENV_PROXY": true, "NODE_EXTRA_CA_CERTS": true, "SSL_CERT_FILE": true,
	"GIT_SSL_CAINFO": true, "REQUESTS_CA_BUNDLE": true, "CURL_CA_BUNDLE": true, "AKTIS_EGRESS": true,
	// A claude.ai login and the engine's grant to fetch one are the proxy's
	// alone in egress mode: the pod gets a placeholder file through a
	// claudeOAuth auth (egress_claudeoauth.go), or nothing.
	aktisv1alpha2.ClaudeCredentialsEnv:         true,
	aktisv1alpha2.ClaudeCredentialGrantEnvs[0]: true,
	aktisv1alpha2.ClaudeCredentialGrantEnvs[1]: true,
}

// apply rewrites a container's env for egress mode: placeholders for the
// credentials the proxy injects, then the proxy env and CA paths.
func (e *egressPod) apply(staticEnv []aktisv1alpha2.EnvVar, secretEnv []aktisv1alpha2.SecretEnvVar) ([]aktisv1alpha2.EnvVar, []aktisv1alpha2.SecretEnvVar, []corev1.EnvVar) {
	override := map[string]bool{}
	for _, x := range e.extraEnv {
		override[x.Name] = true
	}
	if e.kubeServer != "" {
		override["KUBECONFIG"] = true
	}
	var static []aktisv1alpha2.EnvVar
	for _, s := range staticEnv {
		if !egressEnvNames[s.Name] && !override[s.Name] {
			static = append(static, s)
		}
	}
	var secrets []aktisv1alpha2.SecretEnvVar
	for _, s := range secretEnv {
		switch {
		case override[s.Name] || egressEnvNames[s.Name]:
		case e.byEnv[s.Name] != "":
			static = append(static, aktisv1alpha2.EnvVar{Name: s.Name, Value: e.byEnv[s.Name]})
		case e.bySecret[s.SecretRef.Name+"/"+s.SecretRef.Key] != "":
			static = append(static, aktisv1alpha2.EnvVar{Name: s.Name, Value: e.bySecret[s.SecretRef.Name+"/"+s.SecretRef.Key]})
		default:
			secrets = append(secrets, s)
		}
	}
	static = append(static, e.extraEnv...)

	proxyURL := &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: e.proxySecret},
		Key:                  egressProxyURLKey,
	}}
	bundle := egressCAMountDir + "/" + egressBundleKey
	tail := []corev1.EnvVar{
		{Name: "HTTPS_PROXY", ValueFrom: proxyURL},
		{Name: "HTTP_PROXY", ValueFrom: proxyURL},
		{Name: "https_proxy", ValueFrom: proxyURL},
		{Name: "http_proxy", ValueFrom: proxyURL},
		{Name: "NO_PROXY", Value: e.noProxy},
		{Name: "no_proxy", Value: e.noProxy},
		// Node's own http/fetch ignore HTTPS_PROXY without this (Node >= 22.21).
		{Name: "NODE_USE_ENV_PROXY", Value: "1"},
		{Name: "NODE_EXTRA_CA_CERTS", Value: egressCAMountDir + "/" + egressCAKey},
		{Name: "SSL_CERT_FILE", Value: bundle},
		{Name: "GIT_SSL_CAINFO", Value: bundle},
		{Name: "REQUESTS_CA_BUNDLE", Value: bundle},
		{Name: "CURL_CA_BUNDLE", Value: bundle},
		// Tells runtimes their credentials are placeholders (framework/swe).
		{Name: "AKTIS_EGRESS", Value: "proxy"},
	}
	if e.kubeServer != "" {
		tail = append(tail, corev1.EnvVar{Name: "KUBECONFIG", Value: egressKubeconfigMountDir + "/config"})
	}
	return static, secrets, tail
}

func (e *egressPod) volumes() []corev1.Volume {
	vols := []corev1.Volume{{Name: egressCAVolumeName, VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: e.caConfigMap},
		Items:                []corev1.KeyToPath{{Key: egressCAKey, Path: egressCAKey}, {Key: egressBundleKey, Path: egressBundleKey}},
		DefaultMode:          ptr.To(int32(0o444)),
	}}}}
	if e.kubeServer != "" {
		vols = append(vols, corev1.Volume{Name: egressKubeconfigVolumeName, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName:  e.proxySecret,
			Items:       []corev1.KeyToPath{{Key: egressKubeconfigKey, Path: "config"}},
			DefaultMode: ptr.To(int32(0o444)),
		}}})
	}
	return vols
}

func (e *egressPod) mounts() []corev1.VolumeMount {
	m := []corev1.VolumeMount{{Name: egressCAVolumeName, MountPath: egressCAMountDir, ReadOnly: true}}
	if e.kubeServer != "" {
		m = append(m, corev1.VolumeMount{Name: egressKubeconfigVolumeName, MountPath: egressKubeconfigMountDir, ReadOnly: true})
	}
	return m
}

// egressKubeconfig is the kubeconfig of a pod whose API server access goes
// through the proxy: server the policy's origin, the proxy's CA (the proxy
// presents its own leaf for it), the proxy itself as proxy-url (so NO_PROXY
// can't send kubectl around it), the run's namespace, and no credentials:
// the proxy sets the ServiceAccount token.
func egressKubeconfig(server, proxyURL, namespace string) ([]byte, error) {
	cfg := clientcmdapi.NewConfig()
	cfg.Clusters["cluster"] = &clientcmdapi.Cluster{
		Server:               server,
		CertificateAuthority: egressCAMountDir + "/" + egressCAKey,
		ProxyURL:             proxyURL,
	}
	cfg.AuthInfos["egress-proxy"] = &clientcmdapi.AuthInfo{}
	cfg.Contexts["cluster"] = &clientcmdapi.Context{Cluster: "cluster", AuthInfo: "egress-proxy", Namespace: namespace}
	cfg.CurrentContext = "cluster"
	return clientcmd.Write(*cfg)
}

// noProxyCovers reports whether a NO_PROXY entry would send a request to
// host around the proxy, as Go clients (kubectl) read it: "*", the host
// itself (any port), a CIDR holding it, or a domain it is in.
func noProxyCovers(entry, host string) bool {
	entry = strings.ToLower(strings.TrimSpace(entry))
	host = strings.ToLower(strings.Trim(host, "[]"))
	if entry == "*" {
		return true
	}
	if _, cidr, err := net.ParseCIDR(entry); err == nil {
		ip := net.ParseIP(host)
		return ip != nil && cidr.Contains(ip)
	}
	if h, _, err := net.SplitHostPort(entry); err == nil {
		entry = h
	}
	entry = strings.Trim(entry, "[]")
	if ip := net.ParseIP(entry); ip != nil {
		return ip.Equal(net.ParseIP(host))
	}
	if net.ParseIP(host) != nil {
		return false
	}
	entry = strings.TrimPrefix(strings.TrimPrefix(entry, "*"), ".")
	return entry != "" && (host == entry || strings.HasSuffix(host, "."+entry))
}

// egressNotReady means a prerequisite the proxy creates (its CA ConfigMap
// or its key Secret) does not exist yet: the run waits instead of failing.
type egressNotReady struct{ msg string }

func (e *egressNotReady) Error() string { return e.msg }

// egressUnsupported means the run can't work behind the egress proxy as
// configured: it fails, with the reason, instead of retrying.
type egressUnsupported struct{ msg string }

func (e *egressUnsupported) Error() string { return e.msg }

// prepareEgress readies a run for egress mode: its placeholders, its proxy
// credential Secret, the CA ConfigMap in its namespace and its NetworkPolicy,
// all before the Job exists so the pod never runs unrestricted.
func (r *AgentRunReconciler) prepareEgress(ctx context.Context, run *aktisv1alpha2.AgentRun, rev *aktisv1alpha2.AgentRevision) (*egressPod, error) {
	cfg := r.Egress
	reader := r.apiReader()
	callback, err := url.Parse(run.Spec.Callback.URL)
	if err != nil || callback.Hostname() == "" {
		return nil, fmt.Errorf("callback.url %q: not a URL", run.Spec.Callback.URL)
	}

	// The CA ConfigMap: the proxy writes it on first start.
	var ca corev1.ConfigMap
	if err := reader.Get(ctx, types.NamespacedName{Namespace: cfg.ProxyNamespace, Name: cfg.CAConfigMap}, &ca); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &egressNotReady{fmt.Sprintf("egress proxy CA ConfigMap %s/%s does not exist yet", cfg.ProxyNamespace, cfg.CAConfigMap)}
		}
		return nil, err
	}
	if ca.Data[egressCAKey] == "" || ca.Data[egressBundleKey] == "" {
		return nil, &egressNotReady{fmt.Sprintf("egress proxy CA ConfigMap %s/%s is incomplete", cfg.ProxyNamespace, cfg.CAConfigMap)}
	}
	if run.Namespace != cfg.ProxyNamespace {
		if err := r.copyCAConfigMap(ctx, &ca, run.Namespace); err != nil {
			return nil, err
		}
	}

	// The run's proxy credential: HMAC(key, namespace/name), checked by the
	// proxy statelessly. In a Secret owned by the run, never in the Job spec.
	// The proxy creates the key Secret on first start, like its CA.
	var key corev1.Secret
	if err := reader.Get(ctx, types.NamespacedName{Namespace: cfg.ProxyNamespace, Name: cfg.KeySecret}, &key); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &egressNotReady{fmt.Sprintf("egress proxy key Secret %s/%s does not exist yet", cfg.ProxyNamespace, cfg.KeySecret)}
		}
		return nil, fmt.Errorf("egress proxy key Secret %s/%s: %w", cfg.ProxyNamespace, cfg.KeySecret, err)
	}
	k := key.Data[cfg.KeySecretKey]
	if len(k) < 32 {
		return nil, fmt.Errorf("egress proxy key Secret %s/%s: key %q is missing or shorter than 32 bytes", cfg.ProxyNamespace, cfg.KeySecret, cfg.KeySecretKey)
	}
	proxyURL := (&url.URL{Scheme: "http", User: url.UserPassword(run.Name, EgressRunToken(k, run.Namespace, run.Name)), Host: cfg.ProxyHost}).String()
	pod := &egressPod{
		proxySecret: egressSecretName(run.Name),
		caConfigMap: cfg.CAConfigMap,
		byEnv:       map[string]string{},
		bySecret:    map[string]string{},
	}
	if err := r.egressPlaceholders(ctx, run, rev, pod); err != nil {
		return nil, err
	}

	data := map[string][]byte{egressProxyURLKey: []byte(proxyURL)}
	if pod.kubeServer != "" {
		kc, err := egressKubeconfig(pod.kubeServer, proxyURL, run.Namespace)
		if err != nil {
			return nil, err
		}
		data[egressKubeconfigKey] = kc
		// NO_PROXY stays as configured: it holds other in-cluster services,
		// often as a CIDR that also holds the API server. kubectl and every
		// client-go client use the kubeconfig's proxy-url whatever NO_PROXY
		// says. A client that ignores the kubeconfig and reads NO_PROXY
		// would go around the proxy without a token, and the NetworkPolicy
		// refuses it: worth a log line, not a broken noProxy.
		apiHost := ""
		if u, err := url.Parse(pod.kubeServer); err == nil {
			apiHost = u.Hostname()
		}
		for _, e := range cfg.NoProxy {
			if noProxyCovers(e, apiHost) {
				logf.FromContext(ctx).Info("a NO_PROXY entry covers the API server; clients that use the kubeconfig still go through the proxy", "entry", e, "server", pod.kubeServer)
			}
		}
	}
	pod.noProxy = strings.Join(append([]string{"localhost", "127.0.0.1", "::1", callback.Hostname()}, cfg.NoProxy...), ",")
	stored, err := r.ensureOwnedSecret(ctx, run, pod.proxySecret, data, egressProxyURLKey)
	if err != nil {
		return nil, err
	}
	// The Secret as first written wins. A retried createJob after an
	// EgressPolicy changed (a serviceAccountToken destination added, removed
	// or moved) keeps the kubeconfig the Secret holds, or its absence: the
	// pod mounts what is there, rather than the run failing over content the
	// controller would now write differently.
	pod.kubeServer = ""
	if kc := stored[egressKubeconfigKey]; len(kc) > 0 {
		if pod.kubeServer, err = kubeconfigServer(kc); err != nil {
			return nil, &egressUnsupported{fmt.Sprintf("Secret %s/%s holds a kubeconfig that does not load: %v", run.Namespace, pod.proxySecret, err)}
		}
	}

	if err := r.ensureRunNetworkPolicy(ctx, run, callback); err != nil {
		return nil, err
	}
	return pod, nil
}

// apiReader reads Secrets and ConfigMaps uncached (no cluster-wide informer).
func (r *AgentRunReconciler) apiReader() client.Reader {
	if r.PodReader != nil {
		return r.PodReader
	}
	return r.Client
}

// egressPlaceholders works out which env vars stand for credentials the proxy
// injects for this run: every auth source of the revision's EgressPolicies
// (a Secret key, an IdentityProvider's envVar, a GitHub App's private key, a
// claude.ai login's placeholder file, a Pocket ID passkey), and the
// ModelConfig credential.
// Anything else in secretEnv stays a real value: it is something the runtime
// must hold in-process. It also finds the API server origin, if any (the
// first destination whose auth is serviceAccountToken), for the pod's
// kubeconfig.
func (r *AgentRunReconciler) egressPlaceholders(ctx context.Context, run *aktisv1alpha2.AgentRun, rev *aktisv1alpha2.AgentRevision, pod *egressPod) error {
	log := logf.FromContext(ctx)
	idpEnv := func(name string) (string, error) {
		var idp aktisv1alpha2.IdentityProvider
		if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: name}, &idp); err != nil {
			if apierrors.IsNotFound(err) {
				return "", nil
			}
			return "", err
		}
		return idp.Spec.EnvVar, nil
	}
	addAuth := func(ns string, a aktisv1alpha2.EgressAuth) error {
		placeholder := aktisv1alpha2.EgressAuthPlaceholder(ns, a)
		switch {
		case a.SecretKeyRef != nil && ns == run.Namespace:
			pod.bySecret[a.SecretKeyRef.Name+"/"+a.SecretKeyRef.Key] = placeholder
		case a.IdentityProvider != "":
			env, err := idpEnv(a.IdentityProvider)
			if err != nil {
				return err
			}
			if env != "" {
				pod.byEnv[env] = placeholder
			}
		case a.GitHubApp != nil && ns == run.Namespace:
			pod.bySecret[a.GitHubApp.PrivateKeySecretKeyRef.Name+"/"+a.GitHubApp.PrivateKeySecretKeyRef.Key] = placeholder
		case a.ClaudeOAuth != nil:
			return r.claudeOAuthPlaceholder(ctx, run, rev, ns, *a.ClaudeOAuth, idpEnv, pod)
		case a.PocketIDPasskey != nil && ns != run.Namespace:
			// The proxy reads Secrets only in the run's namespace: every
			// sign-in on that origin would 502. Fail the run now instead.
			ref := a.PocketIDPasskey.SecretKeyRef
			return &egressUnsupported{fmt.Sprintf("pocketIDPasskey Secret %s/%s is in namespace %q, but the egress proxy only reads Secrets in the run's namespace %q: put the EgressPolicy (and its Secret) in %q, or turn egress off", ns, ref.Name, ns, run.Namespace, run.Namespace)}
		case a.PocketIDPasskey != nil:
			// The pod needs nothing for it; this only keeps the passkey out
			// should a secretEnv entry still reference it.
			pod.bySecret[a.PocketIDPasskey.SecretKeyRef.Name+"/"+a.PocketIDPasskey.SecretKeyRef.Key] = placeholder
		}
		return nil
	}
	for _, ref := range rev.Spec.Egress.PolicyRefs {
		var pol aktisv1alpha2.EgressPolicy
		if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: ref.Name}, &pol); err != nil {
			if apierrors.IsNotFound(err) {
				// The proxy denies what it can't find too; nothing to inject.
				log.Info("EgressPolicy of revision not found", "policy", ref.Name, "revision", rev.Name)
				continue
			}
			return err
		}
		for _, d := range pol.Spec.Destinations {
			if d.Auth != nil && d.Auth.ServiceAccountToken != nil && pod.kubeServer == "" && strings.HasPrefix(d.Origin, "https://") && !strings.Contains(d.Origin, "*") {
				pod.kubeServer = d.Origin
			}
			if d.Auth != nil {
				if err := addAuth(pol.Namespace, *d.Auth); err != nil {
					return err
				}
			}
			for _, a := range d.AlternateAuth {
				if err := addAuth(pol.Namespace, a); err != nil {
					return err
				}
			}
		}
	}

	return r.modelPlaceholder(run, rev, idpEnv, pod)
}

// modelPlaceholder: the ModelConfig credential is an implied destination with
// auth, so the pod always gets the env var its CLI reads, as a placeholder.
func (r *AgentRunReconciler) modelPlaceholder(run *aktisv1alpha2.AgentRun, rev *aktisv1alpha2.AgentRevision, idpEnv func(string) (string, error), pod *egressPod) error {
	m := rev.Spec.Model
	if m == nil || m.Credential == nil {
		return nil
	}
	ns := m.ConfigRef.Namespace
	if ns == "" {
		ns = run.Namespace
	}
	switch {
	case m.Credential.SecretKeyRef != nil && ns != run.Namespace:
		// The proxy reads Secrets only in the runs' namespace (its Role
		// there): it would answer every model call with a 502. Fail the
		// run now, saying why, instead.
		return &egressUnsupported{fmt.Sprintf("the model credential of ModelConfig %s/%s is in namespace %q, but the egress proxy only reads Secrets in the run's namespace %q: put the ModelConfig (and its Secret) in %q, or turn egress off", ns, m.ConfigRef.Name, ns, run.Namespace, run.Namespace)}
	case m.Credential.SecretKeyRef != nil:
		env := "OPENAI_API_KEY"
		if m.Provider == aktisv1alpha2.ModelProviderAnthropic {
			env = "ANTHROPIC_API_KEY"
		}
		pod.extraEnv = append(pod.extraEnv, aktisv1alpha2.EnvVar{Name: env, Value: aktisv1alpha2.SecretKeyPlaceholder(ns, m.Credential.SecretKeyRef.Name, m.Credential.SecretKeyRef.Key)})
	case m.Credential.IdentityProvider != "":
		env, err := idpEnv(m.Credential.IdentityProvider)
		if err != nil {
			return err
		}
		if env != "" {
			pod.extraEnv = append(pod.extraEnv, aktisv1alpha2.EnvVar{Name: env, Value: aktisv1alpha2.IdentityProviderPlaceholder(m.Credential.IdentityProvider)})
		}
	}
	return nil
}

// EgressRunToken is a run's proxy password: base64url(HMAC-SHA256(key,
// "aktis-egress:<namespace>/<name>")). The proxy recomputes it, so it keeps
// no per-run state.
func EgressRunToken(key []byte, namespace, name string) string {
	m := hmac.New(sha256.New, key)
	m.Write([]byte("aktis-egress:" + namespace + "/" + name))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

// egressSecretName is "<run>-egress", hashed down when that would be too long.
func egressSecretName(run string) string {
	const suffix = "-egress"
	if len(run)+len(suffix) <= 253 {
		return run + suffix
	}
	sum := sha256.Sum256([]byte(run))
	return strings.TrimRight(run[:253-len(suffix)-11], "-.") + "-" + hex.EncodeToString(sum[:])[:10] + suffix
}

// kubeconfigServer is the server of an egress kubeconfig's current context.
func kubeconfigServer(kc []byte) (string, error) {
	cfg, err := clientcmd.Load(kc)
	if err != nil {
		return "", err
	}
	if c := cfg.Contexts[cfg.CurrentContext]; c != nil {
		if cl := cfg.Clusters[c.Cluster]; cl != nil && cl.Server != "" {
			return cl.Server, nil
		}
	}
	return "", errors.New("no server for its current context")
}

// ensureOwnedSecret creates the run's Secret with data, or, on a retried
// reconcile, checks that the existing one is the run's and holds the same
// value under each of the keys in fixed. It returns the data the Secret
// holds, which the caller follows for every other key.
func (r *AgentRunReconciler) ensureOwnedSecret(ctx context.Context, run *aktisv1alpha2.AgentRun, name string, data map[string][]byte, fixed ...string) (map[string][]byte, error) {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: run.Namespace,
			Labels:    map[string]string{"core.aktis.ai/agentrun": truncateLabel(run.Name), "app.kubernetes.io/component": "egress"},
		},
		Type: corev1.SecretTypeOpaque,
		Data: data,
	}
	if err := setOwner(run, s, r.Scheme); err != nil {
		return nil, err
	}
	err := r.Create(ctx, s)
	if err == nil {
		return data, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return nil, err
	}
	// A retried reconcile. Checked rather than overwritten, so the controller
	// needs no cluster-wide `update` on Secrets, and a Secret of that name the
	// run doesn't own is refused instead of taken over. Only the fixed keys
	// are compared: they change only with the proxy's key, while the rest
	// (the kubeconfig) follows EgressPolicies that may have changed since.
	var existing corev1.Secret
	if err := r.apiReader().Get(ctx, client.ObjectKeyFromObject(s), &existing); err != nil {
		return nil, err
	}
	if !metav1.IsControlledBy(&existing, run) {
		return nil, &egressUnsupported{fmt.Sprintf("Secret %s/%s already exists and is not owned by AgentRun %s", s.Namespace, s.Name, run.Name)}
	}
	for _, k := range fixed {
		if !bytes.Equal(existing.Data[k], data[k]) {
			return nil, &egressUnsupported{fmt.Sprintf("Secret %s/%s has stale content: the egress proxy key changed after this run started", s.Namespace, s.Name)}
		}
	}
	return existing.Data, nil
}

func (r *AgentRunReconciler) copyCAConfigMap(ctx context.Context, src *corev1.ConfigMap, namespace string) error {
	dst := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      src.Name,
			Namespace: namespace,
			Labels:    map[string]string{"app.kubernetes.io/component": "egress-ca", "app.kubernetes.io/managed-by": "core-controller"},
		},
		Data: map[string]string{egressCAKey: src.Data[egressCAKey], egressBundleKey: src.Data[egressBundleKey]},
	}
	var cur corev1.ConfigMap
	err := r.apiReader().Get(ctx, client.ObjectKeyFromObject(dst), &cur)
	switch {
	case apierrors.IsNotFound(err):
		return r.Create(ctx, dst)
	case err != nil:
		return err
	case cur.Data[egressCAKey] == dst.Data[egressCAKey] && cur.Data[egressBundleKey] == dst.Data[egressBundleKey]:
		return nil
	}
	cur.Data = dst.Data
	return r.Update(ctx, &cur)
}

// ensureRunNetworkPolicy creates the run's default-deny NetworkPolicy: no
// ingress; egress only to DNS, the egress proxy and the callback receiver.
// Owned by the run, so it goes when the run is reclaimed.
func (r *AgentRunReconciler) ensureRunNetworkPolicy(ctx context.Context, run *aktisv1alpha2.AgentRun, callback *url.URL) error {
	np, err := buildRunNetworkPolicy(run, r.Egress, callback)
	if err != nil {
		return err
	}
	if err := setOwner(run, np, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, np); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}

func buildRunNetworkPolicy(run *aktisv1alpha2.AgentRun, cfg EgressConfig, callback *url.URL) (*networkingv1.NetworkPolicy, error) {
	tcp, udp := corev1.ProtocolTCP, corev1.ProtocolUDP
	port := func(p int32, proto corev1.Protocol) networkingv1.NetworkPolicyPort {
		v := intstr.FromInt32(p)
		return networkingv1.NetworkPolicyPort{Protocol: ptr.To(proto), Port: &v}
	}
	nsSelector := func(ns string) *metav1.LabelSelector {
		return &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": ns}}
	}

	dns := networkingv1.NetworkPolicyEgressRule{Ports: []networkingv1.NetworkPolicyPort{port(53, udp), port(53, tcp)}}
	if len(cfg.DNSPodLabels) > 0 {
		dns.To = []networkingv1.NetworkPolicyPeer{{NamespaceSelector: &metav1.LabelSelector{}, PodSelector: &metav1.LabelSelector{MatchLabels: cfg.DNSPodLabels}}}
	}

	callbackPort := cfg.CallbackPort
	if callbackPort == 0 {
		p := callback.Port()
		if p == "" {
			p = map[string]string{"https": "443"}[callback.Scheme]
			if p == "" {
				p = "80"
			}
		}
		n, err := strconv.ParseInt(p, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("callback.url port %q: %w", p, err)
		}
		callbackPort = int32(n)
	}
	callbackNS := cfg.CallbackNamespace
	if callbackNS == "" {
		callbackNS = run.Namespace
	}
	callbackPeer := networkingv1.NetworkPolicyPeer{NamespaceSelector: nsSelector(callbackNS), PodSelector: &metav1.LabelSelector{MatchLabels: cfg.CallbackPodLabels}}
	if ip := net.ParseIP(callback.Hostname()); ip != nil {
		// A literal IP callback (tests, odd setups): allow exactly it.
		bits := 32
		if ip.To4() == nil {
			bits = 128
		}
		callbackPeer = networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: fmt.Sprintf("%s/%d", ip, bits)}}
	}

	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      run.Name,
			Namespace: run.Namespace,
			Labels:    map[string]string{"core.aktis.ai/agentrun": truncateLabel(run.Name), "app.kubernetes.io/component": "egress"},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"core.aktis.ai/agentrun": run.Name}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				dns,
				{
					To:    []networkingv1.NetworkPolicyPeer{{NamespaceSelector: nsSelector(cfg.ProxyNamespace), PodSelector: &metav1.LabelSelector{MatchLabels: cfg.ProxyPodLabels}}},
					Ports: []networkingv1.NetworkPolicyPort{port(cfg.ProxyPort, tcp)},
				},
				{
					To:    []networkingv1.NetworkPolicyPeer{callbackPeer},
					Ports: []networkingv1.NetworkPolicyPort{port(callbackPort, tcp)},
				},
			},
		},
	}, nil
}
