package driver

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"time"
)

// ReplayWindow is how far a signed timestamp may be from now.
//
// A signature alone does not stop replay: a captured request stays valid
// forever without this, and replaying a change notification is a cheap way to
// make the broker spend a client's credential repeatedly. Five minutes is
// Slack's own recommendation and is generous for clock skew.
const ReplayWindow = 5 * time.Minute

// SignaturesMatch is a constant-time compare of two hex digests.
//
// A plain == leaks how much of a prefix matched through timing, which is
// enough to forge a signature byte by byte given enough attempts. (A length
// mismatch returns early; a digest's length is not a secret.)
func SignaturesMatch(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// HMACHex is the lower-case hex HMAC-SHA256 of payload under secret.
func HMACHex(secret, payload string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

// WithinReplayWindow reports whether a unix-seconds timestamp (as a provider
// sends it in a header) is inside ReplayWindow of now. Absent or unparseable
// is outside.
func WithinReplayWindow(timestampSeconds string, now time.Time) bool {
	value := strings.TrimSpace(timestampSeconds)
	if value == "" {
		return false
	}
	seconds, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsInf(seconds, 0) || math.IsNaN(seconds) {
		return false
	}
	deltaMs := math.Abs(float64(now.UnixMilli()) - seconds*1000)
	return deltaMs <= float64(ReplayWindow.Milliseconds())
}
