package githubapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// AuthorizationError means the user's own token does not grant them write
// access to the target repo. It is distinct from transport/config failures so
// callers can render a specific "not authorized" message (errors.As).
type AuthorizationError struct {
	Message string
}

func (e *AuthorizationError) Error() string { return e.Message }

// CollaboratorPermission is GitHub's repo permission level for a user.
type CollaboratorPermission string

// The permission levels GitHub's collaborator-permission API reports.
const (
	PermissionAdmin    CollaboratorPermission = "admin"
	PermissionMaintain CollaboratorPermission = "maintain"
	PermissionWrite    CollaboratorPermission = "write"
	PermissionTriage   CollaboratorPermission = "triage"
	PermissionRead     CollaboratorPermission = "read"
	PermissionNone     CollaboratorPermission = "none"
)

// IsWritePermission reports whether permission is enough to push/commit:
// the bar for the dual-token authorization check.
func IsWritePermission(permission CollaboratorPermission) bool {
	switch permission {
	case PermissionAdmin, PermissionWrite, PermissionMaintain:
		return true
	}
	return false
}

// GithubUser is the account behind a token.
type GithubUser struct {
	Login string
	ID    int64
}

// FetchGithubUser looks up the login and numeric id for whichever token is
// passed (a user OAuth token or a PAT). The id is needed to build a precise
// `id+login@users.noreply.github.com` co-author trailer.
func FetchGithubUser(ctx context.Context, hc *http.Client, token, apiBaseURL string) (GithubUser, error) {
	res, err := do(ctx, hc, http.MethodGet, apiBaseURL+"/user", map[string]string{
		"Authorization": "Bearer " + token,
		"Accept":        acceptGitHubJSON,
	}, nil)
	if err != nil {
		return GithubUser{}, fmt.Errorf("failed to look up GitHub user: %w", err)
	}
	if !res.ok() {
		return GithubUser{}, fmt.Errorf("Failed to look up GitHub user: %d %s", res.status, res.body)
	}
	var body struct {
		Login string `json:"login"`
		ID    *int64 `json:"id"`
	}
	if err := json.Unmarshal(res.body, &body); err != nil || body.Login == "" || body.ID == nil {
		return GithubUser{}, fmt.Errorf("GitHub /user response was missing login/id")
	}
	return GithubUser{Login: body.Login, ID: *body.ID}, nil
}

// FetchCollaboratorPermission is GitHub's own answer to "what can this user
// do on this repo": the authorization signal for the dual-token pattern. It
// returns PermissionNone (rather than an error) on a 404, since a user with no
// access at all is an expected outcome here, not an exceptional one.
func FetchCollaboratorPermission(ctx context.Context, hc *http.Client, userToken, owner, repo, login, apiBaseURL string) (CollaboratorPermission, error) {
	res, err := do(ctx, hc, http.MethodGet, fmt.Sprintf("%s/repos/%s/%s/collaborators/%s/permission", apiBaseURL, owner, repo, login), map[string]string{
		"Authorization": "Bearer " + userToken,
		"Accept":        acceptGitHubJSON,
	}, nil)
	if err != nil {
		return "", fmt.Errorf("failed to check collaborator permission: %w", err)
	}
	if res.status == http.StatusNotFound {
		return PermissionNone, nil
	}
	if !res.ok() {
		return "", fmt.Errorf("Failed to check collaborator permission: %d %s", res.status, res.body)
	}
	var body struct {
		Permission string `json:"permission"`
	}
	if err := json.Unmarshal(res.body, &body); err != nil {
		return "", fmt.Errorf("decode collaborator permission: %w", err)
	}
	if body.Permission == "" {
		return PermissionNone, nil
	}
	return CollaboratorPermission(body.Permission), nil
}

// GrantCollaboratorAccess idempotently grants login the given permission
// ("pull", "triage", "push", "maintain" or "admin"; "" means "push") on
// owner/repo, using an installation token.
func GrantCollaboratorAccess(ctx context.Context, hc *http.Client, installToken, owner, repo, login, apiBaseURL, permission string) error {
	if permission == "" {
		permission = "push"
	}
	body, err := json.Marshal(map[string]string{"permission": permission})
	if err != nil {
		return err
	}
	res, err := do(ctx, hc, http.MethodPut, fmt.Sprintf("%s/repos/%s/%s/collaborators/%s", apiBaseURL, owner, repo, login), map[string]string{
		"Authorization": "Bearer " + installToken,
		"Accept":        acceptGitHubJSON,
		"Content-Type":  "application/json",
	}, body)
	if err != nil {
		return fmt.Errorf("failed to grant collaborator access: %w", err)
	}
	if !res.ok() {
		return fmt.Errorf("Failed to grant collaborator access: %d %s", res.status, res.body)
	}
	return nil
}

func splitRepo(repo string) (owner, name string, err error) {
	parts := strings.Split(repo, "/")
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("Expected \"owner/repo\", got: %s", repo)
	}
	return parts[0], parts[1], nil
}

// DelegatedWriteOptions are the inputs to ResolveDelegatedWriteToken.
type DelegatedWriteOptions struct {
	// UserToken is the initiating human's own OAuth token (from
	// identity-link). It is used only for the authorization check, never for
	// the write itself.
	UserToken string
	// Repo is "owner/repo" of an existing target repo.
	Repo         string
	GithubAPIURL string
	AppCreds     Credentials
	// KnownLogin is the caller's GitHub login when already known
	// (agent-orchestrator resolves it during the authorization pre-flight and
	// passes it as AGENT_ACTOR_LOGIN, docs/adr/0030 §5). Supplying it skips
	// the /user round trip. That call is not a nicety to drop: it is the one
	// that returned "401 Bad credentials" in production when this agent first
	// gained the `github` provider, and avoiding it is what lets the provider
	// be declared at all (docs/adr/0029). GithubID is then unknown (0), which
	// only costs the richer `id+login@` trailer form.
	KnownLogin string
	// Permissions is a per-permission ceiling for the minted write token (see
	// MintOptions.Permissions). A review run passes
	// {"contents": "read", "pull_requests": "write"} so the token cannot push,
	// even though the authorization check still proves the user's own write
	// access.
	Permissions map[string]string
	// Now defaults to time.Now().
	Now        time.Time
	HTTPClient *http.Client
}

// DelegatedWriteToken is the result of ResolveDelegatedWriteToken.
type DelegatedWriteToken struct {
	Token       string
	GithubLogin string
	// GithubID is 0 when unknown (KnownLogin was supplied).
	GithubID int64
}

// ResolveDelegatedWriteToken is the dual-token authorization+mint step for a
// known repo: it verifies the user's own token grants them
// write/maintain/admin on Repo via GitHub's collaborator-permission check,
// then (only if authorized) mints a fresh installation token scoped to just
// that repo for the actual write. It returns an *AuthorizationError if the
// user lacks write access; that is the caller's cue to refuse the write
// entirely rather than fall back to anything.
func ResolveDelegatedWriteToken(ctx context.Context, opts DelegatedWriteOptions) (DelegatedWriteToken, error) {
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}
	owner, name, err := splitRepo(opts.Repo)
	if err != nil {
		return DelegatedWriteToken{}, err
	}
	user := GithubUser{Login: opts.KnownLogin}
	if opts.KnownLogin == "" {
		user, err = FetchGithubUser(ctx, opts.HTTPClient, opts.UserToken, opts.GithubAPIURL)
		if err != nil {
			return DelegatedWriteToken{}, err
		}
	}
	permission, err := FetchCollaboratorPermission(ctx, opts.HTTPClient, opts.UserToken, owner, name, user.Login, opts.GithubAPIURL)
	if err != nil {
		return DelegatedWriteToken{}, err
	}
	if !IsWritePermission(permission) {
		return DelegatedWriteToken{}, &AuthorizationError{
			Message: fmt.Sprintf("%s does not have write access to %s (permission: %s)", user.Login, opts.Repo, permission),
		}
	}
	tok, err := MintInstallationToken(ctx, opts.HTTPClient, opts.AppCreds, opts.GithubAPIURL, now, MintOptions{
		Repositories: []string{name},
		Permissions:  opts.Permissions,
	})
	if err != nil {
		return DelegatedWriteToken{}, err
	}
	return DelegatedWriteToken{Token: tok.Token, GithubLogin: user.Login, GithubID: user.ID}, nil
}
