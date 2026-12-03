package server

import (
	"crypto/subtle"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Caller authentication and authorization for the broker.
//
// The broker holds every client's third-party credentials and will make
// outbound calls on behalf of whoever asks. That makes it a confused deputy by
// construction (docs/adr/0038 §3), and this file is the mitigation: it is not
// enough to know a caller is inside the cluster, because the question that
// matters is WHICH CREDENTIAL a given caller may cause to be used.
//
// Two caller classes, with deliberately different powers:
//
//   - The ORCHESTRATOR may probe and read on behalf of a user, and must supply
//     that user's delegated token. It can never cause a connection's service
//     credential to be used — which is the whole point, since a compromised
//     or confused orchestrator would otherwise be able to read every client's
//     entire corpus with the ingestion credential.
//   - A SYNC worker may list and fetch with the service credential, for
//     exactly ONE corpus: the one it was issued a token for. Ingestion
//     deliberately ignores permissions (docs/adr/0040), so that power is
//     scoped as narrowly as it can be.

// CallerKind is a caller class.
type CallerKind string

const (
	CallerOrchestrator CallerKind = "orchestrator"
	CallerSync         CallerKind = "sync"
)

// Caller is an authenticated caller.
type Caller struct {
	Kind CallerKind
	// Corpus is, for a sync caller, the single corpus it may act on.
	Corpus string
}

// UnauthorizedError is a 401.
type UnauthorizedError struct{ Message string }

func (e *UnauthorizedError) Error() string { return e.Message }

// ForbiddenError is a 403.
type ForbiddenError struct{ Message string }

func (e *ForbiddenError) Error() string { return e.Message }

// AuthConfig is the bearer tokens the broker recognizes.
type AuthConfig struct {
	// OrchestratorToken is the shared secret the orchestrator presents.
	OrchestratorToken string
	// SyncTokens maps a corpus name to its sync token. One token per corpus
	// rather than one for all of them, so a leaked sync credential reaches one
	// client's subset instead of every client's.
	SyncTokens map[string]string
}

// secretsMatch is a constant-time compare. (ConstantTimeCompare returns early
// on a length mismatch; a token's length is not the secret.)
func secretsMatch(presented, expected string) bool {
	return subtle.ConstantTimeCompare([]byte(presented), []byte(expected)) == 1
}

var bearerPrefix = regexp.MustCompile(`(?i)^Bearer\s+`)

// Authenticate identifies the caller from its Authorization header.
//
// Fails closed: an unrecognized or absent token is never treated as an
// anonymous caller with reduced powers, because "reduced powers" here still
// means "can spend somebody's credential".
func Authenticate(config AuthConfig, authorization string) (Caller, error) {
	token := strings.TrimSpace(bearerPrefix.ReplaceAllString(authorization, ""))
	if token == "" {
		return Caller{}, &UnauthorizedError{"missing bearer token"}
	}
	if config.OrchestratorToken != "" && secretsMatch(token, config.OrchestratorToken) {
		return Caller{Kind: CallerOrchestrator}, nil
	}
	// Every token is compared, in a fixed order, so which corpus matched does
	// not show in the timing.
	corpora := make([]string, 0, len(config.SyncTokens))
	for corpus := range config.SyncTokens {
		corpora = append(corpora, corpus)
	}
	sort.Strings(corpora)
	matched := ""
	for _, corpus := range corpora {
		if secretsMatch(token, config.SyncTokens[corpus]) && matched == "" {
			matched = corpus
		}
	}
	if matched != "" {
		return Caller{Kind: CallerSync, Corpus: matched}, nil
	}
	return Caller{}, &UnauthorizedError{"unrecognized bearer token"}
}

// Operation is what a request asks to do.
type Operation string

const (
	OpList  Operation = "list"
	OpFetch Operation = "fetch"
	OpProbe Operation = "probe"
)

// CredentialKind is which credential a request may spend.
type CredentialKind string

const (
	CredentialService   CredentialKind = "service"
	CredentialDelegated CredentialKind = "delegated"
)

// Authorize decides whether this caller may perform this operation on this
// corpus, and WHICH credential it may cause to be used.
//
// The returned credential kind is the load-bearing part. Authorization here is
// not just "may you call me" but "may you spend the service credential", and
// only a sync worker acting on its own corpus ever may.
func Authorize(caller Caller, op Operation, corpus, delegatedToken string) (CredentialKind, error) {
	if caller.Kind == CallerSync {
		if caller.Corpus != corpus {
			return "", &ForbiddenError{fmt.Sprintf("sync caller for %s may not act on %s", caller.Corpus, corpus)}
		}
		if op == OpProbe {
			// A probe answers "may this USER read it", and a sync worker has no user.
			return "", &ForbiddenError{"a sync caller cannot probe on behalf of a user"}
		}
		return CredentialService, nil
	}

	// Orchestrator.
	if op == OpList {
		// Listing is an ingestion operation and runs on the service
		// credential; letting the orchestrator drive it would hand a
		// request-path component the ability to enumerate a whole corpus with
		// the ingestion credential.
		return "", &ForbiddenError{"the orchestrator may not list; that is the sync worker's operation"}
	}
	if delegatedToken == "" {
		return "", &ForbiddenError{"the orchestrator must supply the calling user's delegated token; it may not use the service credential"}
	}
	return CredentialDelegated, nil
}
