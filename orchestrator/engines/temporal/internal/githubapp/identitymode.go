package githubapp

import (
	"fmt"
	"strings"
)

// IdentityMode is the identity a run acts as on GitHub (docs/adr/0049),
// decided ONCE by the launching engine's authorization pre-flight and handed
// to the run as config.identityMode (docs/adr/0065).
//
// The run switches on the declared mode rather than inferring delegation from
// which tokens happen to be present: the engine already decided, and an agent
// that second-guesses it is how a missing token silently became "run as the
// App" (a wider credential than the one the operator chose).
type IdentityMode string

const (
	// IdentityModeAgent uses the agent's own credential (the GitHub App, or a
	// static PAT) for reads and writes. No caller token is involved.
	IdentityModeAgent IdentityMode = "agent"
	// IdentityModeDelegated uses the caller's own token for reads AND writes.
	// Commits and pull requests are the caller's.
	IdentityModeDelegated IdentityMode = "delegated"
	// IdentityModeHybrid uses the caller's token for reads and the App's for
	// writes (docs/adr/0041).
	IdentityModeHybrid IdentityMode = "hybrid"
)

// IdentityModes lists every valid mode, in documentation order.
var IdentityModes = []IdentityMode{IdentityModeAgent, IdentityModeDelegated, IdentityModeHybrid}

// identityModeField names the config field a run receives its mode in.
const identityModeField = "identityMode"

// IdentityModeError means a run's identity mode cannot be honoured. It is
// fatal before any work starts.
type IdentityModeError struct {
	Message string
}

func (e *IdentityModeError) Error() string { return e.Message }

// IdentityModeInputs are what ResolveIdentityMode decides from.
type IdentityModeInputs struct {
	// Declared is config.identityMode as the run received it; "" if unset.
	Declared string
	// GithubToken is the caller's GitHub token (GITHUB_TOKEN), if injected.
	GithubToken string
	// HasAppCredentials reports a full GitHub App configuration (id, key,
	// installation).
	HasAppCredentials bool
}

// ResolveIdentityMode resolves the mode this run must act in.
//
// Declared: honoured exactly, and refused (never downgraded) when the run
// lacks what the mode needs. A delegated/hybrid run without the caller's
// token must not fall back to the App, whose reach is wider than the
// caller's.
//
// Not declared: a run no pre-flight decided (a nested sub-agent, the agent
// behind an agent-backed tool) keeps the pre-0049 inference: a caller token
// plus an App configuration is hybrid, otherwise agent. That is exactly what
// the deleted GITHUB_IDENTITY_DELEGATION flag gated: the charts set it only
// alongside the github identity provider and never wire a static PAT next to
// App credentials, so the two only ever coexist when the flag was on.
//
// A refusal is an *IdentityModeError.
func ResolveIdentityMode(in IdentityModeInputs) (IdentityMode, error) {
	declared := strings.TrimSpace(in.Declared)
	hasCallerToken := in.GithubToken != ""

	if declared == "" {
		if hasCallerToken && in.HasAppCredentials {
			return IdentityModeHybrid, nil
		}
		return IdentityModeAgent, nil
	}
	mode := IdentityMode(declared)
	switch mode {
	case IdentityModeAgent, IdentityModeDelegated, IdentityModeHybrid:
	default:
		names := make([]string, len(IdentityModes))
		for i, m := range IdentityModes {
			names[i] = string(m)
		}
		return "", &IdentityModeError{Message: fmt.Sprintf("%s=\"%s\" is not one of %s", identityModeField, declared, strings.Join(names, ", "))}
	}
	if (mode == IdentityModeDelegated || mode == IdentityModeHybrid) && !hasCallerToken {
		return "", &IdentityModeError{Message: fmt.Sprintf(
			"%s=%s acts as the caller, but this run was not given the caller's GITHUB_TOKEN; "+
				"refusing rather than running with the App's wider credential", identityModeField, declared)}
	}
	if mode == IdentityModeHybrid && !in.HasAppCredentials {
		return "", &IdentityModeError{Message: fmt.Sprintf(
			"%s=hybrid writes as the GitHub App, but this run has no GitHub App configuration", identityModeField)}
	}
	return mode, nil
}

// ReadsAsCaller reports whether a mode reads with the caller's own token.
func ReadsAsCaller(mode IdentityMode) bool {
	return mode == IdentityModeDelegated || mode == IdentityModeHybrid
}
