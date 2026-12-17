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

package v1alpha2

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EgressAuthScheme is how the egress proxy formats the credential into the
// header value.
// +kubebuilder:validation:Enum=raw;bearer;basic-x-access-token
type EgressAuthScheme string

const (
	// EgressAuthSchemeRaw sets `prefix` + the credential (the default).
	EgressAuthSchemeRaw EgressAuthScheme = "raw"
	// EgressAuthSchemeBearer sets "Bearer " + the credential.
	EgressAuthSchemeBearer EgressAuthScheme = "bearer"
	// EgressAuthSchemeBasicXAccessToken sets
	// "Basic " + base64("x-access-token:" + credential): git over HTTPS to
	// GitHub with an App installation or OAuth token.
	EgressAuthSchemeBasicXAccessToken EgressAuthScheme = "basic-x-access-token"
)

// EgressGitHubApp makes the egress proxy mint GitHub App installation tokens
// itself, so neither the App's private key nor an installation token enters
// the pod. A token is scoped to the run: read-only permissions on a
// read-only run (readOnlyPermissions), and to the run's verified target
// repository (spec.launch.targetRepository) when it has one. Tokens are
// cached until shortly before they expire.
// +kubebuilder:validation:XValidation:rule="!(has(self.installationId) && has(self.installationIdSecretKeyRef))",message="at most one of installationId or installationIdSecretKeyRef may be set"
type EgressGitHubApp struct {
	// appIdSecretKeyRef selects the App id (a Secret key in the policy's
	// namespace).
	// +required
	AppIDSecretKeyRef SecretKeySelector `json:"appIdSecretKeyRef"`

	// privateKeySecretKeyRef selects the App's PEM private key (PKCS#1 or
	// PKCS#8) in the policy's namespace.
	// +required
	PrivateKeySecretKeyRef SecretKeySelector `json:"privateKeySecretKeyRef"`

	// installationId is the App installation to mint for. Set this or
	// installationIdSecretKeyRef; with neither, the proxy looks the
	// installation up from the run's target repository
	// (GET /repos/{owner}/{repo}/installation) and refuses runs without one.
	// +optional
	// +kubebuilder:validation:Pattern=`^[0-9]+$`
	InstallationID string `json:"installationId,omitempty"`

	// installationIdSecretKeyRef selects the installation id from a Secret
	// key in the policy's namespace.
	// +optional
	InstallationIDSecretKeyRef *SecretKeySelector `json:"installationIdSecretKeyRef,omitempty"`

	// apiUrl is the GitHub API base URL. Default https://api.github.com.
	// +optional
	// +kubebuilder:validation:Pattern=`^https://`
	APIURL string `json:"apiUrl,omitempty"`

	// readOnlyPermissions is the permission ceiling for a read-only run's
	// token (AgentRun spec.readOnly). Default: contents read, metadata read,
	// pull_requests write, issues write -- so `git push` fails at the
	// credential layer while a review can still post its findings. A
	// non-read-only run gets the installation's full grant.
	// +optional
	// +kubebuilder:validation:MaxProperties=32
	ReadOnlyPermissions map[string]string `json:"readOnlyPermissions,omitempty"`
}

// EgressServiceAccountToken makes the egress proxy present the run pod's own
// Kubernetes identity: it mints a short-lived token for the pod's
// ServiceAccount through the TokenRequest API, bound to the pod (so it stops
// working when the pod goes) and with the API server's default audience, and
// caches it until shortly before it expires. Agent pods in egress mode mount
// no ServiceAccount token, so this is how kubectl in the pod reaches the API
// server. The proxy verifies the upstream with the cluster's CA, not the
// public roots: the token only ever goes to the cluster's own API server.
type EgressServiceAccountToken struct{}

// EgressAuth is a credential the egress proxy sets on requests to a
// destination, so the pod never holds it (ADR 0065 §5). Exactly one source:
// secretKeyRef, identityProvider, githubApp, claudeOAuth,
// serviceAccountToken or pocketIDPasskey.
//
// The pod holds a placeholder instead (a fixed, non-secret string the
// controller puts where the credential's env var would be). The proxy
// replaces whatever the client sent in `header` with the real value, and
// drops any header that still carries a placeholder. pocketIDPasskey is the
// exception: it takes no header and sets a session cookie of its own.
// +kubebuilder:validation:XValidation:rule="(has(self.secretKeyRef) ? 1 : 0) + (has(self.identityProvider) ? 1 : 0) + (has(self.githubApp) ? 1 : 0) + (has(self.claudeOAuth) ? 1 : 0) + (has(self.serviceAccountToken) ? 1 : 0) + (has(self.pocketIDPasskey) ? 1 : 0) == 1",message="exactly one of secretKeyRef, identityProvider, githubApp, claudeOAuth, serviceAccountToken or pocketIDPasskey must be set"
// +kubebuilder:validation:XValidation:rule="has(self.pocketIDPasskey) ? !has(self.header) && !has(self.scheme) && !has(self.prefix) : has(self.header)",message="header is required, except with pocketIDPasskey, which takes no header, scheme or prefix"
// +kubebuilder:validation:XValidation:rule="!has(self.prefix) || !has(self.scheme) || self.scheme == 'raw'",message="prefix applies only to scheme raw"
type EgressAuth struct {
	// header to set, e.g. "Authorization". Required, except with
	// pocketIDPasskey (which takes none).
	// +optional
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9-]+$`
	Header string `json:"header,omitempty"`

	// scheme formats the credential: raw (prefix + credential, the default),
	// bearer ("Bearer " + credential) or basic-x-access-token (git over
	// HTTPS to GitHub).
	// +optional
	Scheme EgressAuthScheme `json:"scheme,omitempty"`

	// prefix goes before the credential with scheme raw, e.g. "Bearer ".
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// secretKeyRef is a Secret key in the policy's namespace.
	// +optional
	SecretKeyRef *SecretKeySelector `json:"secretKeyRef,omitempty"`

	// identityProvider names an IdentityProvider whose credential for the
	// run's actor is used (ADR 0022, 0030): the value the engine wrote to the
	// run's credential Secret under the provider's envVar (AgentRun
	// spec.secretEnv), else the runtime workload's secretEnv of that name.
	// +optional
	// +kubebuilder:validation:MinLength=1
	IdentityProvider string `json:"identityProvider,omitempty"`

	// githubApp mints a GitHub App installation token per run.
	// +optional
	GitHubApp *EgressGitHubApp `json:"githubApp,omitempty"`

	// claudeOAuth is a claude.ai login the proxy holds and renews (Claude
	// Code's Remote Control; egress_claudeoauth.go). Unlike the other sources
	// it is set only on requests that present its placeholder; any other
	// request passes with its own header.
	// +optional
	ClaudeOAuth *EgressClaudeOAuth `json:"claudeOAuth,omitempty"`

	// serviceAccountToken mints a token for the run pod's ServiceAccount, for
	// the cluster's API server (use scheme bearer). The core-controller also
	// gives the pod a kubeconfig for the first destination whose default auth
	// is this (ADR 0065 §5).
	// +optional
	ServiceAccountToken *EgressServiceAccountToken `json:"serviceAccountToken,omitempty"`

	// pocketIDPasskey signs in to the destination, a Pocket ID instance, with
	// a passkey and sets the session cookie on the few requests an OIDC
	// sign-in needs (egress_pocketidpasskey.go). The pod gets nothing for it.
	// +optional
	PocketIDPasskey *EgressPocketIDPasskey `json:"pocketIDPasskey,omitempty"`
}

// EgressDestination is one origin agent pods may reach.
type EgressDestination struct {
	// origin is `scheme://host[:port]`, scheme http or https, lowercase. The
	// host may start with one `*.` wildcard label (any one or more labels).
	// No path.
	// +required
	// +kubebuilder:validation:MaxLength=270
	// +kubebuilder:validation:Pattern=`^https?://(\*\.)?[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*(:[0-9]{1,5})?$`
	Origin string `json:"origin"`

	// auth makes the proxy terminate TLS for this origin and set a header.
	// +optional
	Auth *EgressAuth `json:"auth,omitempty"`

	// alternateAuth are further credentials for this origin, each chosen
	// when the request presents that credential's own placeholder (e.g. the
	// caller's GitHub token for reads beside the App's for writes, ADR 0041).
	// A request presenting no known placeholder gets auth. Requires auth.
	// +optional
	// +kubebuilder:validation:MaxItems=8
	AlternateAuth []EgressAuth `json:"alternateAuth,omitempty"`
}

// EgressPolicySpec lists origins agent pods may reach beyond those their
// revision implies (model endpoint, MCP servers, skill sources). Referenced
// by Agents and AgentRuntimes. Enforced by the aktis egress proxy and the
// per-run NetworkPolicy when the deployment turns egress on (ADR 0065 §5).
// +kubebuilder:validation:XValidation:rule="self.destinations.all(d, !has(d.alternateAuth) || has(d.auth))",message="alternateAuth requires auth"
type EgressPolicySpec struct {
	// +required
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=origin
	Destinations []EgressDestination `json:"destinations"`
}

// +kubebuilder:object:root=true
// +kubebuilder:storageversion

// EgressPolicy is a set of origins agent pods may reach (ADR 0065 §5).
type EgressPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec EgressPolicySpec `json:"spec"`
}

// +kubebuilder:object:root=true

// EgressPolicyList contains a list of EgressPolicy.
type EgressPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []EgressPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&EgressPolicy{}, &EgressPolicyList{})
}
