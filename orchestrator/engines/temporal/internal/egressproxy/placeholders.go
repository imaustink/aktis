package egressproxy

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Placeholders: the fixed, non-secret strings an agent pod holds where it
// would have held a credential this proxy injects. core-controller computes
// the same strings (api/v1alpha2/egress_placeholders.go); both sides pin the
// algorithm with the same test vectors, so change them together.

// PlaceholderPrefix starts every placeholder. A header still carrying one
// after injection is dropped, never forwarded.
const PlaceholderPrefix = "aktis-placeholder-"

func placeholderDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

func secretKeyPlaceholder(namespace, name, key string) string {
	return PlaceholderPrefix + "secret-" + placeholderDigest(namespace+"/"+name+"/"+key)
}

func identityProviderPlaceholder(provider string) string {
	return PlaceholderPrefix + "idp-" + provider
}

func gitHubAppPlaceholder(namespace string, privateKey secretKeySelector) string {
	return PlaceholderPrefix + "githubapp-" + placeholderDigest(namespace+"/"+privateKey.Name+"/"+privateKey.Key)
}

// serviceAccountTokenPlaceholder stands for a token of the run pod's own
// ServiceAccount.
const serviceAccountTokenPlaceholder = PlaceholderPrefix + "serviceaccount-token"

// placeholderFor is the placeholder standing for a's credential, a being an
// auth of an object in namespace.
func placeholderFor(namespace string, a egressAuth) string {
	switch {
	case a.SecretKeyRef != nil:
		return secretKeyPlaceholder(namespace, a.SecretKeyRef.Name, a.SecretKeyRef.Key)
	case a.IdentityProvider != "":
		return identityProviderPlaceholder(a.IdentityProvider)
	case a.GitHubApp != nil:
		return gitHubAppPlaceholder(namespace, a.GitHubApp.PrivateKeySecretKeyRef)
	case a.ClaudeOAuth != nil:
		return claudeOAuthPlaceholder(namespace, *a.ClaudeOAuth)
	case a.ServiceAccountToken != nil:
		return serviceAccountTokenPlaceholder
	case a.PocketIDPasskey != nil:
		return pocketIDPasskeyPlaceholder(namespace, a.PocketIDPasskey.SecretKeyRef)
	}
	return ""
}

func containsPlaceholder(v string) bool { return strings.Contains(v, PlaceholderPrefix) }
