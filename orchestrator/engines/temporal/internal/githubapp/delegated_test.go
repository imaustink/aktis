package githubapp

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFetchGithubUser(t *testing.T) {
	ctx := context.Background()

	t.Run("returns the login and id on success", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"login":"octocat","id":42}`})
		got, err := FetchGithubUser(ctx, nil, "ghu_abc", gh.URL())
		require.NoError(t, err)
		assert.Equal(t, GithubUser{Login: "octocat", ID: 42}, got)
		req := gh.only(t)
		assert.Equal(t, "/user", req.Path)
		assert.Equal(t, "Bearer ghu_abc", req.Header.Get("Authorization"))
		assert.Equal(t, "application/vnd.github+json", req.Header.Get("Accept"))
	})

	t.Run("errors on a non-2xx response", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{401, "Bad credentials"})
		_, err := FetchGithubUser(ctx, nil, "bad", gh.URL())
		require.Error(t, err)
		assert.Regexp(t, `401.*Bad credentials`, err.Error())
	})

	t.Run("errors when login or id is missing", func(t *testing.T) {
		for _, body := range []string{`{"login":"octocat"}`, `{"id":42}`, `{"login":"octocat","id":"42"}`} {
			gh := newFakeGitHub(t, cannedResponse{200, body})
			_, err := FetchGithubUser(ctx, nil, "ghu_abc", gh.URL())
			require.ErrorContains(t, err, "missing login/id", body)
		}
	})
}

func TestFetchCollaboratorPermission(t *testing.T) {
	ctx := context.Background()

	t.Run("returns the permission on success", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"permission":"write"}`})
		got, err := FetchCollaboratorPermission(ctx, nil, "ghu_abc", "acme", "widgets", "octocat", gh.URL())
		require.NoError(t, err)
		assert.Equal(t, PermissionWrite, got)
		req := gh.only(t)
		assert.Equal(t, "/repos/acme/widgets/collaborators/octocat/permission", req.Path)
		assert.Equal(t, "Bearer ghu_abc", req.Header.Get("Authorization"))
	})

	t.Run("returns none on a 404 rather than erroring", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{404, "Not Found"})
		got, err := FetchCollaboratorPermission(ctx, nil, "ghu_abc", "acme", "widgets", "octocat", gh.URL())
		require.NoError(t, err)
		assert.Equal(t, PermissionNone, got)
	})

	t.Run("returns none when the body has no permission", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{}`})
		got, err := FetchCollaboratorPermission(ctx, nil, "ghu_abc", "acme", "widgets", "octocat", gh.URL())
		require.NoError(t, err)
		assert.Equal(t, PermissionNone, got)
	})

	t.Run("errors on other non-2xx responses", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{500, "boom"})
		_, err := FetchCollaboratorPermission(ctx, nil, "ghu_abc", "acme", "widgets", "octocat", gh.URL())
		require.Error(t, err)
		assert.Regexp(t, `500.*boom`, err.Error())
	})
}

func TestGrantCollaboratorAccess(t *testing.T) {
	ctx := context.Background()

	t.Run("PUTs the collaborator invite with the given permission", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{204, ""})
		require.NoError(t, GrantCollaboratorAccess(ctx, nil, "ghs_install", "acme", "widgets", "octocat", gh.URL(), "push"))
		req := gh.only(t)
		assert.Equal(t, "PUT", req.Method)
		assert.Equal(t, "/repos/acme/widgets/collaborators/octocat", req.Path)
		assert.Equal(t, "Bearer ghs_install", req.Header.Get("Authorization"))
		assert.Equal(t, "application/json", req.Header.Get("Content-Type"))
		assert.Equal(t, `{"permission":"push"}`, req.Body)
	})

	t.Run("defaults the permission to push", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{201, "{}"})
		require.NoError(t, GrantCollaboratorAccess(ctx, nil, "ghs_install", "acme", "widgets", "octocat", gh.URL(), ""))
		assert.Equal(t, `{"permission":"push"}`, gh.only(t).Body)
	})

	t.Run("errors on failure", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{403, "nope"})
		err := GrantCollaboratorAccess(ctx, nil, "ghs_install", "acme", "widgets", "octocat", gh.URL(), "push")
		require.Error(t, err)
		assert.Regexp(t, `403.*nope`, err.Error())
	})
}

func TestIsWritePermission(t *testing.T) {
	for _, p := range []CollaboratorPermission{PermissionAdmin, PermissionWrite, PermissionMaintain} {
		assert.True(t, IsWritePermission(p), p)
	}
	for _, p := range []CollaboratorPermission{PermissionRead, PermissionTriage, PermissionNone, "bogus"} {
		assert.False(t, IsWritePermission(p), p)
	}
}

func TestResolveDelegatedWriteToken(t *testing.T) {
	_, keyPEM := rsaKey(t)
	ctx := context.Background()
	opts := func(apiURL string) DelegatedWriteOptions {
		return DelegatedWriteOptions{
			UserToken:    "ghu_abc",
			Repo:         "acme/widgets",
			GithubAPIURL: apiURL,
			AppCreds:     Credentials{AppID: "1", PrivateKey: keyPEM, InstallationID: "999"},
			Now:          fixedNow,
		}
	}

	t.Run("mints a repo-scoped installation token when the user has write access", func(t *testing.T) {
		gh := newFakeGitHub(t,
			cannedResponse{200, `{"login":"octocat","id":42}`},
			cannedResponse{200, `{"permission":"write"}`},
			cannedResponse{201, `{"token":"ghs_scoped","expires_at":""}`},
		)
		got, err := ResolveDelegatedWriteToken(ctx, opts(gh.URL()))
		require.NoError(t, err)
		assert.Equal(t, DelegatedWriteToken{Token: "ghs_scoped", GithubLogin: "octocat", GithubID: 42}, got)
		reqs := gh.Requests()
		require.Len(t, reqs, 3)
		assert.Equal(t, "/user", reqs[0].Path)
		assert.Equal(t, "/repos/acme/widgets/collaborators/octocat/permission", reqs[1].Path)
		assert.Equal(t, "/app/installations/999/access_tokens", reqs[2].Path)
		assert.JSONEq(t, `{"repositories":["widgets"]}`, reqs[2].Body)
	})

	t.Run("skips the /user lookup when the login is already known, and passes a permission ceiling", func(t *testing.T) {
		gh := newFakeGitHub(t,
			cannedResponse{200, `{"permission":"admin"}`},
			cannedResponse{201, `{"token":"ghs_ro"}`},
		)
		o := opts(gh.URL())
		o.KnownLogin = "octocat"
		o.Permissions = map[string]string{"contents": "read", "pull_requests": "write"}
		got, err := ResolveDelegatedWriteToken(ctx, o)
		require.NoError(t, err)
		assert.Equal(t, DelegatedWriteToken{Token: "ghs_ro", GithubLogin: "octocat"}, got)
		reqs := gh.Requests()
		require.Len(t, reqs, 2)
		assert.Equal(t, "/repos/acme/widgets/collaborators/octocat/permission", reqs[0].Path)
		assert.JSONEq(t, `{"repositories":["widgets"],"permissions":{"contents":"read","pull_requests":"write"}}`, reqs[1].Body)
	})

	for name, second := range map[string]cannedResponse{
		"lacks write access":   {200, `{"permission":"read"}`},
		"has no access at all": {404, "Not Found"},
	} {
		t.Run("returns an AuthorizationError when the user "+name, func(t *testing.T) {
			gh := newFakeGitHub(t, cannedResponse{200, `{"login":"octocat","id":42}`}, second)
			_, err := ResolveDelegatedWriteToken(ctx, opts(gh.URL()))
			var authErr *AuthorizationError
			require.True(t, errors.As(err, &authErr), "got %v", err)
			assert.Contains(t, authErr.Error(), "octocat does not have write access to acme/widgets")
			assert.Len(t, gh.Requests(), 2, "never mints after a refused check")
		})
	}

	t.Run("rejects a repo that is not owner/repo", func(t *testing.T) {
		o := opts("http://unused.invalid")
		o.Repo = "widgets"
		_, err := ResolveDelegatedWriteToken(ctx, o)
		require.ErrorContains(t, err, `Expected "owner/repo"`)
	})
}
