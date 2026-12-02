package githubapp

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func form(t *testing.T, body string) url.Values {
	t.Helper()
	v, err := url.ParseQuery(body)
	require.NoError(t, err)
	return v
}

// The TS tests compute expiry with new Date(now + s*1000).toISOString().
const (
	expiresAt8h        = "2023-11-15T06:13:20.000Z" // fixedNow + 28_800s
	refreshExpiresAt6m = "2024-05-16T22:13:20.000Z" // fixedNow + 15_897_600s
)

func TestStartDeviceFlow(t *testing.T) {
	ctx := context.Background()

	t.Run("POSTs client_id/scope form-encoded and returns the device/user code pair", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"device_code":"devcode123","user_code":"ABCD-1234","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}`})
		got, err := StartDeviceFlow(ctx, nil, "client-id", "repo", gh.URL())
		require.NoError(t, err)
		assert.Equal(t, DeviceFlowStart{
			DeviceCode:          "devcode123",
			UserCode:            "ABCD-1234",
			VerificationURI:     "https://github.com/login/device",
			ExpiresInSeconds:    900,
			PollIntervalSeconds: 5,
		}, got)
		req := gh.only(t)
		assert.Equal(t, "POST", req.Method)
		assert.Equal(t, "/login/device/code", req.Path)
		assert.Equal(t, "application/json", req.Header.Get("Accept"))
		assert.Equal(t, "application/x-www-form-urlencoded", req.Header.Get("Content-Type"))
		f := form(t, req.Body)
		assert.Equal(t, "client-id", f.Get("client_id"))
		assert.Equal(t, "repo", f.Get("scope"))
	})

	t.Run("omits scope when empty", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"device_code":"d","user_code":"u","verification_uri":"v","expires_in":900,"interval":5}`})
		_, err := StartDeviceFlow(ctx, nil, "client-id", "", gh.URL())
		require.NoError(t, err)
		assert.NotContains(t, form(t, gh.only(t).Body), "scope")
	})

	t.Run("errors with response detail on a non-2xx response", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{400, "bad client_id"})
		_, err := StartDeviceFlow(ctx, nil, "bad-client", "", gh.URL())
		require.Error(t, err)
		assert.Regexp(t, `400.*bad client_id`, err.Error())
	})

	t.Run("errors when a required field is missing", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"device_code":"d","user_code":"u","verification_uri":"v","expires_in":900}`})
		_, err := StartDeviceFlow(ctx, nil, "client-id", "", gh.URL())
		require.ErrorContains(t, err, "missing required fields")
	})
}

func TestPollDeviceFlow(t *testing.T) {
	ctx := context.Background()

	t.Run("returns complete with computed expiresAt/refreshExpiresAt on success", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"access_token":"ghu_abc123","token_type":"bearer","scope":"repo","refresh_token":"ghr_refresh456","refresh_token_expires_in":15897600,"expires_in":28800}`})
		got, err := PollDeviceFlow(ctx, nil, "client-id", "devcode123", gh.URL(), fixedNow)
		require.NoError(t, err)
		assert.Equal(t, DevicePollResult{
			Status: DevicePollComplete,
			UserToken: UserToken{
				Token:            "ghu_abc123",
				RefreshToken:     "ghr_refresh456",
				ExpiresAt:        expiresAt8h,
				RefreshExpiresAt: refreshExpiresAt6m,
			},
		}, got)
		f := form(t, gh.only(t).Body)
		assert.Equal(t, "client-id", f.Get("client_id"))
		assert.Equal(t, "devcode123", f.Get("device_code"))
		assert.Equal(t, "urn:ietf:params:oauth:grant-type:device_code", f.Get("grant_type"))
		assert.Equal(t, "/login/oauth/access_token", gh.only(t).Path)
	})

	t.Run("leaves refresh fields empty when GitHub issues no refresh token", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"access_token":"ghu_abc123","expires_in":28800}`})
		got, err := PollDeviceFlow(ctx, nil, "client-id", "devcode123", gh.URL(), fixedNow)
		require.NoError(t, err)
		assert.Equal(t, UserToken{Token: "ghu_abc123", ExpiresAt: expiresAt8h}, got.UserToken)
	})

	cases := []struct {
		body string
		want DevicePollResult
	}{
		{`{"error":"authorization_pending"}`, DevicePollResult{Status: DevicePollPending}},
		{`{"error":"slow_down","interval":10}`, DevicePollResult{Status: DevicePollSlowDown, RetryAfterSeconds: 10}},
		{`{"error":"expired_token"}`, DevicePollResult{Status: DevicePollExpired}},
		{`{"error":"access_denied"}`, DevicePollResult{Status: DevicePollDenied}},
	}
	for _, tc := range cases {
		t.Run("maps "+tc.body, func(t *testing.T) {
			gh := newFakeGitHub(t, cannedResponse{200, tc.body})
			got, err := PollDeviceFlow(ctx, nil, "client-id", "devcode123", gh.URL(), fixedNow)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}

	t.Run("errors on slow_down without an interval, an unknown error, or a non-2xx", func(t *testing.T) {
		for body, want := range map[string]string{
			`{"error":"slow_down"}`:            "missing the interval field",
			`{"error":"unsupported_grant"}`:    "Unexpected GitHub device-flow error: unsupported_grant",
			`{"access_token":"ghu_no_expiry"}`: "missing required fields",
		} {
			gh := newFakeGitHub(t, cannedResponse{200, body})
			_, err := PollDeviceFlow(ctx, nil, "client-id", "devcode123", gh.URL(), fixedNow)
			require.ErrorContains(t, err, want)
		}
		gh := newFakeGitHub(t, cannedResponse{502, "bad gateway"})
		_, err := PollDeviceFlow(ctx, nil, "client-id", "devcode123", gh.URL(), fixedNow)
		require.ErrorContains(t, err, "502 bad gateway")
	})
}

func TestRefreshUserToken(t *testing.T) {
	ctx := context.Background()

	t.Run("POSTs the refresh_token grant and returns the rotated token pair", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"access_token":"ghu_newtoken","refresh_token":"ghr_newrefresh","refresh_token_expires_in":15897600,"expires_in":28800}`})
		got, err := RefreshUserToken(ctx, nil, "client-id", "client-secret", "ghr_oldrefresh", gh.URL(), fixedNow)
		require.NoError(t, err)
		assert.Equal(t, UserToken{Token: "ghu_newtoken", RefreshToken: "ghr_newrefresh", ExpiresAt: expiresAt8h, RefreshExpiresAt: refreshExpiresAt6m}, got)
		f := form(t, gh.only(t).Body)
		assert.Equal(t, "refresh_token", f.Get("grant_type"))
		assert.Equal(t, "ghr_oldrefresh", f.Get("refresh_token"))
		// GitHub REQUIRES the secret on this grant. Without it every refresh
		// failed, the caller read that as a dead link, and each GitHub link
		// expired ~8h after creation and re-prompted forever (docs/adr/0031).
		assert.Equal(t, "client-id", f.Get("client_id"))
		assert.Equal(t, "client-secret", f.Get("client_secret"))
	})

	t.Run("errors on an error response", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"error":"bad_refresh_token"}`})
		_, err := RefreshUserToken(ctx, nil, "client-id", "client-secret", "ghr_expired", gh.URL(), fixedNow)
		require.ErrorContains(t, err, "bad_refresh_token")
	})
}

func TestBuildAuthorizeURL(t *testing.T) {
	t.Run("includes client_id/redirect_uri/state/scope in the TS order and encoding", func(t *testing.T) {
		assert.Equal(t,
			"https://github.com/login/oauth/authorize?client_id=client-id&redirect_uri=https%3A%2F%2Fchat.example.com%2Fcallback&state=the-state&scope=repo",
			BuildAuthorizeURL("client-id", "https://chat.example.com/callback", "the-state", "repo", ""))
	})

	t.Run("omits scope entirely when empty", func(t *testing.T) {
		u := BuildAuthorizeURL("client-id", "https://chat.example.com/callback", "the-state", "", "")
		assert.Equal(t, "https://github.com/login/oauth/authorize?client_id=client-id&redirect_uri=https%3A%2F%2Fchat.example.com%2Fcallback&state=the-state", u)
		assert.NotContains(t, u, "scope")
	})

	t.Run("supports a custom githubBaseUrl", func(t *testing.T) {
		u := BuildAuthorizeURL("client-id", "https://chat.example.com/callback", "state", "", "https://github.example.com")
		assert.True(t, strings.HasPrefix(u, "https://github.example.com/login/oauth/authorize?"))
	})

	t.Run("encodes like URLSearchParams (space as +, keeps *-._, escapes ~)", func(t *testing.T) {
		u := BuildAuthorizeURL("id", "r", "a b*-._~!", "read:user repo", "")
		assert.True(t, strings.HasSuffix(u, "&state=a+b*-._%7E%21&scope=read%3Auser+repo"), u)
	})
}

func TestExchangeCodeForToken(t *testing.T) {
	ctx := context.Background()

	t.Run("POSTs the code grant and returns the computed token pair", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"access_token":"ghu_abc123","token_type":"bearer","scope":"repo","refresh_token":"ghr_refresh456","refresh_token_expires_in":15897600,"expires_in":28800}`})
		got, err := ExchangeCodeForToken(ctx, nil, "client-id", "client-secret", "the-code", "https://chat.example.com/callback", gh.URL(), fixedNow)
		require.NoError(t, err)
		assert.Equal(t, UserToken{Token: "ghu_abc123", RefreshToken: "ghr_refresh456", ExpiresAt: expiresAt8h, RefreshExpiresAt: refreshExpiresAt6m}, got)
		req := gh.only(t)
		assert.Equal(t, "POST", req.Method)
		assert.Equal(t, "/login/oauth/access_token", req.Path)
		f := form(t, req.Body)
		assert.Equal(t, "client-id", f.Get("client_id"))
		assert.Equal(t, "client-secret", f.Get("client_secret"))
		assert.Equal(t, "the-code", f.Get("code"))
		assert.Equal(t, "https://chat.example.com/callback", f.Get("redirect_uri"))
	})

	t.Run("errors with response detail on a non-2xx response", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{400, "bad code"})
		_, err := ExchangeCodeForToken(ctx, nil, "client-id", "client-secret", "bad-code", "https://chat.example.com/callback", gh.URL(), fixedNow)
		require.Error(t, err)
		assert.Regexp(t, `400.*bad code`, err.Error())
	})

	t.Run("errors when GitHub returns a 200 with an error field", func(t *testing.T) {
		gh := newFakeGitHub(t, cannedResponse{200, `{"error":"bad_verification_code","error_description":"The code passed is incorrect or expired."}`})
		_, err := ExchangeCodeForToken(ctx, nil, "client-id", "client-secret", "expired-code", "https://chat.example.com/callback", gh.URL(), fixedNow)
		require.Error(t, err)
		assert.Regexp(t, `bad_verification_code.*incorrect or expired`, err.Error())
	})
}
