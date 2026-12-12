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

// EgressClaudeOAuth is a claude.ai OAuth login (the `~/.claude/.credentials.json`
// a `claude` login writes: access token, rotating refresh token, expiry) that
// the egress proxy holds and renews for Claude Code's Remote Control mode
// (ADR 0065 §5). The agent pod gets the same file with placeholder tokens and
// a far-future expiry, so the CLI never refreshes; the proxy swaps the
// placeholder for the real access token on requests that present it, answers
// a refresh the CLI sends anyway with placeholders, and refreshes the real
// login itself. Exactly one source.
// +kubebuilder:validation:XValidation:rule="has(self.secretKeyRef) != has(self.identityProvider)",message="exactly one of secretKeyRef or identityProvider must be set"
type EgressClaudeOAuth struct {
	// secretKeyRef is a Secret key, in the policy's namespace, holding the
	// credentials file's JSON. The proxy refreshes it in place (under a lease
	// on the Secret, so concurrent runs and proxy replicas spend the rotating
	// refresh token once) and so needs `update` on that Secret
	// (the aktis chart's egress.writableSecrets).
	// +optional
	SecretKeyRef *SecretKeySelector `json:"secretKeyRef,omitempty"`

	// identityProvider names the IdentityProvider of the caller's linked login
	// (the community `claude-remote`, flow claude-remote-login). The engine's
	// per-run credential Secret holds it under the provider's envVar; the
	// integration gateway owns its refresh, and the proxy asks the gateway for
	// a fresh copy, with the run's credential grant, when it nears expiry.
	// +optional
	// +kubebuilder:validation:MinLength=1
	IdentityProvider string `json:"identityProvider,omitempty"`
}

// ClaudeCredentialsEnv is the env var a Claude Code runtime writes
// `~/.claude/.credentials.json` from. With egress on, a claudeOAuth auth puts
// the placeholder file there (never the real one).
const ClaudeCredentialsEnv = "CLAUDE_LOGIN_CREDENTIALS_JSON"

// ClaudeCredentialGrantEnvs carry the engine's per-run grant to fetch the
// caller's linked login from the integration gateway (url, bearer token).
// With egress on they are for the proxy alone and never reach the pod.
var ClaudeCredentialGrantEnvs = []string{"CLAUDE_CREDENTIALS_WRITEBACK_URL", "CLAUDE_CREDENTIALS_WRITEBACK_TOKEN"}

// ClaudePlaceholderExpiresAt is the expiresAt (Unix ms, 2100-01-01) in a
// placeholder credentials file: far enough out that the CLI never refreshes.
const ClaudePlaceholderExpiresAt int64 = 4102444800000

func claudeOAuthID(namespace string, c EgressClaudeOAuth) string {
	if c.IdentityProvider != "" {
		return "idp-" + c.IdentityProvider
	}
	if c.SecretKeyRef != nil {
		return "secret-" + placeholderDigest(namespace+"/"+c.SecretKeyRef.Name+"/"+c.SecretKeyRef.Key)
	}
	return ""
}

// ClaudeOAuthPlaceholder stands for the access token of a claudeOAuth login
// (namespace is the policy's).
func ClaudeOAuthPlaceholder(namespace string, c EgressClaudeOAuth) string {
	return EgressPlaceholderPrefix + "claudeoauth-" + claudeOAuthID(namespace, c)
}

// ClaudeOAuthRefreshPlaceholder stands for its refresh token.
func ClaudeOAuthRefreshPlaceholder(namespace string, c EgressClaudeOAuth) string {
	return EgressPlaceholderPrefix + "claudeoauth-refresh-" + claudeOAuthID(namespace, c)
}
