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
	"crypto/sha256"
	"encoding/hex"
)

// Egress placeholders (ADR 0065 §5). With egress enforcement on, an agent pod
// holds one of these fixed, non-secret strings wherever it would have held a
// credential the egress proxy injects. The proxy recognises them in the
// request (to choose between a destination's auth and its alternateAuth) and
// never forwards one upstream.
//
// The egress proxy (orchestrator/engines/temporal/internal/egressproxy)
// computes the same strings; both sides pin the algorithm with the same test
// vectors, so change them together.

// EgressPlaceholderPrefix starts every placeholder.
const EgressPlaceholderPrefix = "aktis-placeholder-"

func placeholderDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

// SecretKeyPlaceholder stands for the value of one Secret key.
func SecretKeyPlaceholder(namespace, name, key string) string {
	return EgressPlaceholderPrefix + "secret-" + placeholderDigest(namespace+"/"+name+"/"+key)
}

// IdentityProviderPlaceholder stands for a run's credential from an
// IdentityProvider.
func IdentityProviderPlaceholder(provider string) string {
	return EgressPlaceholderPrefix + "idp-" + provider
}

// GitHubAppPlaceholder stands for an installation token of the GitHub App
// whose private key is the given Secret key.
func GitHubAppPlaceholder(namespace string, privateKey SecretKeySelector) string {
	return EgressPlaceholderPrefix + "githubapp-" + placeholderDigest(namespace+"/"+privateKey.Name+"/"+privateKey.Key)
}

// ServiceAccountTokenPlaceholder stands for a token of the run pod's own
// ServiceAccount.
const ServiceAccountTokenPlaceholder = EgressPlaceholderPrefix + "serviceaccount-token"

// EgressAuthPlaceholder is the placeholder for one EgressAuth of a policy in
// namespace.
func EgressAuthPlaceholder(namespace string, a EgressAuth) string {
	switch {
	case a.SecretKeyRef != nil:
		return SecretKeyPlaceholder(namespace, a.SecretKeyRef.Name, a.SecretKeyRef.Key)
	case a.IdentityProvider != "":
		return IdentityProviderPlaceholder(a.IdentityProvider)
	case a.GitHubApp != nil:
		return GitHubAppPlaceholder(namespace, a.GitHubApp.PrivateKeySecretKeyRef)
	case a.ClaudeOAuth != nil:
		return ClaudeOAuthPlaceholder(namespace, *a.ClaudeOAuth)
	case a.ServiceAccountToken != nil:
		return ServiceAccountTokenPlaceholder
	case a.PocketIDPasskey != nil:
		return PocketIDPasskeyPlaceholder(namespace, a.PocketIDPasskey.SecretKeyRef)
	}
	return ""
}
