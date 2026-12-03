package githubapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// UserToken is a GitHub user-to-server access token and its refresh token.
type UserToken struct {
	Token string
	// RefreshToken is "" when GitHub issued none (non-expiring user tokens).
	RefreshToken string
	// ExpiresAt is an ISO-8601 UTC timestamp with millisecond precision, the
	// format JavaScript's toISOString produced in the TS implementation.
	ExpiresAt string
	// RefreshExpiresAt is in the same format, or "" when GitHub did not say.
	RefreshExpiresAt string
}

// DeviceFlowStart is GitHub's answer to starting the device flow.
type DeviceFlowStart struct {
	DeviceCode          string
	UserCode            string
	VerificationURI     string
	ExpiresInSeconds    int
	PollIntervalSeconds int
}

// DevicePollStatus is the outcome of one device-flow poll.
type DevicePollStatus string

// The outcomes PollDeviceFlow reports.
const (
	DevicePollComplete DevicePollStatus = "complete"
	DevicePollPending  DevicePollStatus = "pending"
	DevicePollSlowDown DevicePollStatus = "slow_down"
	DevicePollExpired  DevicePollStatus = "expired"
	DevicePollDenied   DevicePollStatus = "denied"
)

// DevicePollResult is one device-flow poll. The embedded UserToken is set
// only when Status is DevicePollComplete; RetryAfterSeconds only when it is
// DevicePollSlowDown.
type DevicePollResult struct {
	Status DevicePollStatus
	UserToken
	RetryAfterSeconds int
}

// accessTokenResponse is GitHub's /login/oauth/access_token body, success
// and error fields alike (GitHub reports most failures as a 200 with error).
type accessTokenResponse struct {
	Error                 *string  `json:"error"`
	ErrorDescription      string   `json:"error_description"`
	Interval              float64  `json:"interval"`
	AccessToken           string   `json:"access_token"`
	RefreshToken          string   `json:"refresh_token"`
	RefreshTokenExpiresIn *float64 `json:"refresh_token_expires_in"`
	ExpiresIn             float64  `json:"expires_in"`
}

func (d accessTokenResponse) userToken(now time.Time) (UserToken, error) {
	if d.AccessToken == "" || d.ExpiresIn == 0 {
		return UserToken{}, errors.New("GitHub access-token response was missing required fields")
	}
	t := UserToken{
		Token:        d.AccessToken,
		RefreshToken: d.RefreshToken,
		ExpiresAt:    isoTime(secondsAfter(now, d.ExpiresIn)),
	}
	if d.RefreshTokenExpiresIn != nil {
		t.RefreshExpiresAt = isoTime(secondsAfter(now, *d.RefreshTokenExpiresIn))
	}
	return t, nil
}

func baseOrDefault(githubBaseURL string) string {
	if githubBaseURL == "" {
		return DefaultBaseURL
	}
	return githubBaseURL
}

var formHeaders = map[string]string{
	"Accept":       "application/json",
	"Content-Type": "application/x-www-form-urlencoded",
}

// postForm POSTs a form to GitHub's OAuth endpoints. failure prefixes a
// non-2xx error the way the TS messages did.
func postForm(ctx context.Context, hc *http.Client, endpoint string, form url.Values, failure string) (response, error) {
	res, err := do(ctx, hc, http.MethodPost, endpoint, formHeaders, []byte(form.Encode()))
	if err != nil {
		return response{}, fmt.Errorf("%s: %w", failure, err)
	}
	if !res.ok() {
		return response{}, fmt.Errorf("%s: %d %s", failure, res.status, res.body)
	}
	return res, nil
}

// StartDeviceFlow starts GitHub's OAuth Device Flow: it requests a
// device/user code pair a human uses at VerificationURI to authorize this App
// as themselves. Only the App's public client_id is needed: no client
// secret and no redirect URL, since the human confirms out-of-band in a
// browser. scope "" is omitted; githubBaseURL "" means DefaultBaseURL.
func StartDeviceFlow(ctx context.Context, hc *http.Client, clientID, scope, githubBaseURL string) (DeviceFlowStart, error) {
	form := url.Values{"client_id": {clientID}}
	if scope != "" {
		form.Set("scope", scope)
	}
	res, err := postForm(ctx, hc, baseOrDefault(githubBaseURL)+"/login/device/code", form, "Failed to start GitHub device flow")
	if err != nil {
		return DeviceFlowStart{}, err
	}
	var data struct {
		DeviceCode      string  `json:"device_code"`
		UserCode        string  `json:"user_code"`
		VerificationURI string  `json:"verification_uri"`
		ExpiresIn       float64 `json:"expires_in"`
		Interval        float64 `json:"interval"`
	}
	if err := json.Unmarshal(res.body, &data); err != nil {
		return DeviceFlowStart{}, fmt.Errorf("decode GitHub device-code response: %w", err)
	}
	if data.DeviceCode == "" || data.UserCode == "" || data.VerificationURI == "" || data.ExpiresIn == 0 || data.Interval == 0 {
		return DeviceFlowStart{}, errors.New("GitHub device-code response was missing required fields")
	}
	return DeviceFlowStart{
		DeviceCode:          data.DeviceCode,
		UserCode:            data.UserCode,
		VerificationURI:     data.VerificationURI,
		ExpiresInSeconds:    int(data.ExpiresIn),
		PollIntervalSeconds: int(data.Interval),
	}, nil
}

// PollDeviceFlow polls GitHub's token endpoint once for a pending
// device-flow authorization. GitHub signals "still waiting" and similar
// non-fatal states via a 200 with an error field rather than a non-2xx
// status, so those map to a DevicePollStatus instead of an error.
func PollDeviceFlow(ctx context.Context, hc *http.Client, clientID, deviceCode, githubBaseURL string, now time.Time) (DevicePollResult, error) {
	res, err := postForm(ctx, hc, baseOrDefault(githubBaseURL)+"/login/oauth/access_token", url.Values{
		"client_id":   {clientID},
		"device_code": {deviceCode},
		"grant_type":  {"urn:ietf:params:oauth:grant-type:device_code"},
	}, "Failed to poll GitHub device flow")
	if err != nil {
		return DevicePollResult{}, err
	}
	var data accessTokenResponse
	if err := json.Unmarshal(res.body, &data); err != nil {
		return DevicePollResult{}, fmt.Errorf("decode GitHub access-token response: %w", err)
	}
	if data.Error == nil {
		tok, err := data.userToken(now)
		if err != nil {
			return DevicePollResult{}, err
		}
		return DevicePollResult{Status: DevicePollComplete, UserToken: tok}, nil
	}
	switch *data.Error {
	case "authorization_pending":
		return DevicePollResult{Status: DevicePollPending}, nil
	case "slow_down":
		if data.Interval == 0 {
			return DevicePollResult{}, errors.New("GitHub slow_down response was missing the interval field")
		}
		return DevicePollResult{Status: DevicePollSlowDown, RetryAfterSeconds: int(data.Interval)}, nil
	case "expired_token":
		return DevicePollResult{Status: DevicePollExpired}, nil
	case "access_denied":
		return DevicePollResult{Status: DevicePollDenied}, nil
	default:
		return DevicePollResult{}, fmt.Errorf("Unexpected GitHub device-flow error: %s", *data.Error)
	}
}

// RefreshUserToken exchanges a still-valid refresh token for a new user
// access token. GitHub Apps issue expiring user tokens (~8h) alongside a
// refresh token (~6mo); the refresh token rotates on every use, so the new
// one must replace the old one.
//
// clientSecret is REQUIRED by GitHub for this grant, and omitting it was a
// real outage rather than a nicety: the call failed for every link, the
// caller read that as "the link is dead, make the human re-link", and so
// every GitHub link expired ~8h after creation and could never renew itself
// while its refresh token sat valid for another six months (docs/adr/0031).
func RefreshUserToken(ctx context.Context, hc *http.Client, clientID, clientSecret, refreshToken, githubBaseURL string, now time.Time) (UserToken, error) {
	res, err := postForm(ctx, hc, baseOrDefault(githubBaseURL)+"/login/oauth/access_token", url.Values{
		"client_id":     {clientID},
		"client_secret": {clientSecret},
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshToken},
	}, "Failed to refresh GitHub user token")
	if err != nil {
		return UserToken{}, err
	}
	var data accessTokenResponse
	if err := json.Unmarshal(res.body, &data); err != nil {
		return UserToken{}, fmt.Errorf("decode GitHub access-token response: %w", err)
	}
	if data.Error != nil && *data.Error != "" {
		return UserToken{}, fmt.Errorf("Failed to refresh GitHub user token: %s", *data.Error)
	}
	return data.userToken(now)
}

// BuildAuthorizeURL builds the URL a browser-based caller is redirected to in
// order to authorize this App via the standard OAuth authorization-code flow,
// the browser-friendly alternative to device flow's copy-a-code experience.
// scope "" is omitted entirely rather than emitted as an empty `scope=`.
// Parameters keep the TS order (client_id, redirect_uri, state, scope) and
// URLSearchParams' encoding, so the URL is byte-identical.
func BuildAuthorizeURL(clientID, redirectURI, state, scope, githubBaseURL string) string {
	var b strings.Builder
	b.WriteString(baseOrDefault(githubBaseURL))
	b.WriteString("/login/oauth/authorize?client_id=")
	b.WriteString(formEscape(clientID))
	b.WriteString("&redirect_uri=")
	b.WriteString(formEscape(redirectURI))
	b.WriteString("&state=")
	b.WriteString(formEscape(state))
	if scope != "" {
		b.WriteString("&scope=")
		b.WriteString(formEscape(scope))
	}
	return b.String()
}

// formEscape is the WHATWG application/x-www-form-urlencoded byte serializer
// (what URLSearchParams.toString uses): it keeps ASCII alphanumerics and
// `*-._`, turns space into `+` and percent-encodes everything else.
func formEscape(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '*', c == '-', c == '.', c == '_':
			b.WriteByte(c)
		case c == ' ':
			b.WriteByte('+')
		default:
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&15])
		}
	}
	return b.String()
}

// ExchangeCodeForToken exchanges the code GitHub redirected back with for a
// user access token. GitHub signals failure on this endpoint (e.g. an
// already-used or expired code) via a 200 with an error field rather than a
// non-2xx status, so that is checked explicitly as well.
func ExchangeCodeForToken(ctx context.Context, hc *http.Client, clientID, clientSecret, code, redirectURI, githubBaseURL string, now time.Time) (UserToken, error) {
	const failure = "Failed to exchange GitHub authorization code"
	res, err := postForm(ctx, hc, baseOrDefault(githubBaseURL)+"/login/oauth/access_token", url.Values{
		"client_id":     {clientID},
		"client_secret": {clientSecret},
		"code":          {code},
		"redirect_uri":  {redirectURI},
	}, failure)
	if err != nil {
		return UserToken{}, err
	}
	var data accessTokenResponse
	if err := json.Unmarshal(res.body, &data); err != nil {
		return UserToken{}, fmt.Errorf("decode GitHub access-token response: %w", err)
	}
	if data.Error != nil && *data.Error != "" {
		return UserToken{}, errors.New(strings.TrimSpace(fmt.Sprintf("%s: %s %s", failure, *data.Error, data.ErrorDescription)))
	}
	return data.userToken(now)
}
