package githubapp

import "strings"

// NormalizePem accepts a PEM private key stored either with real newlines or
// with literal `\n` escapes. Kubernetes Secret values often hold multi-line
// PEM keys in the escaped form (it depends how the Secret was created), so
// both are normalized here, next to the only code that consumes a private key,
// rather than in every config loader that reads GITHUB_APP_PRIVATE_KEY.
func NormalizePem(value string) string {
	if value == "" {
		return ""
	}
	if strings.Contains(value, `\n`) {
		return strings.ReplaceAll(value, `\n`, "\n")
	}
	return value
}
