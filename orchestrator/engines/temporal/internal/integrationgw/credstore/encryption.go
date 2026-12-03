// Package credstore is the storage layer under every credential store in
// integration-gateway (identity links, Claude credentials, write-back grants,
// the Connections principal directory): AES-256-GCM field encryption and a
// durable, arbitrarily-keyed record backed by a Kubernetes Secret
// (docs/adr/0034).
//
// Both are byte-compatible with the TypeScript gateway's
// credential-store/field-encryption.ts and secret-record-store.ts: the same
// Secret names, labels and data keys, and the same `iv:authTag:ciphertext`
// packing, so credentials stored before the port still read.
//
// # Why encrypt at all, now that these live in Secrets
//
// A Kubernetes Secret is only as confidential as the cluster makes it: etcd
// encryption-at-rest is opt-in, and without it a backup of etcd is a backup of
// every Secret in plaintext. Encrypting the token fields under a key held only
// in this app's environment makes the durable copy useless on its own, so
// durability and confidentiality stay independent properties, and the threat
// model is unchanged from the Redis era rather than quietly relaxed by a
// storage migration.
package credstore

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// KeyBytes is the AES-256 key size.
const KeyBytes = 32

const (
	gcmIVBytes  = 12
	gcmTagBytes = 16
)

// ErrMalformedField is returned by DecryptField for a value that is not
// `iv:authTag:ciphertext`.
var ErrMalformedField = errors.New("malformed encrypted credential field")

// ParseKey decodes IDENTITY_LINK_ENCRYPTION_KEY into a 32-byte AES-256 key.
// It accepts base64 or hex; whichever decodes to exactly 32 bytes wins (base64
// first, as the TS did). Call it at startup so a misconfiguration fails the
// process immediately rather than the first time a user links.
//
// Base64 is decoded with Node's lenient rules (both alphabets, characters
// outside them skipped, stop at the first '='), so any key the TS gateway
// accepted decodes to the same bytes here.
func ParseKey(raw string) ([]byte, error) {
	if b := nodeBase64Decode(raw); len(b) == KeyBytes {
		return b, nil
	}
	if isHex(raw) {
		// Node's hex decoder drops a trailing odd nibble.
		if b, err := hex.DecodeString(raw[:len(raw)&^1]); err == nil && len(b) == KeyBytes {
			return b, nil
		}
	}
	return nil, fmt.Errorf("IDENTITY_LINK_ENCRYPTION_KEY must decode (base64 or hex) to exactly %d bytes for AES-256-GCM", KeyBytes)
}

// CheckKey is the guard every store constructor shares, so they all reject a
// bad key identically. label names the store in the error ("Identity-link").
func CheckKey(key []byte, label string) error {
	if len(key) != KeyBytes {
		return fmt.Errorf("%s encryption key must be exactly %d bytes", label, KeyBytes)
	}
	return nil
}

// EncryptField encrypts one secret string with AES-256-GCM under a fresh
// random 12-byte IV, packed as `base64(iv):base64(tag):base64(ciphertext)` so
// it drops into a Secret field (or a JSON blob) as an ordinary string.
func EncryptField(key []byte, plaintext string) (string, error) {
	gcm, err := newGCM(key, gcmIVBytes)
	if err != nil {
		return "", err
	}
	iv := make([]byte, gcmIVBytes)
	if _, err := rand.Read(iv); err != nil {
		return "", err
	}
	sealed := gcm.Seal(nil, iv, []byte(plaintext), nil)
	ct, tag := sealed[:len(sealed)-gcmTagBytes], sealed[len(sealed)-gcmTagBytes:]
	enc := base64.StdEncoding
	return enc.EncodeToString(iv) + ":" + enc.EncodeToString(tag) + ":" + enc.EncodeToString(ct), nil
}

// DecryptField reverses EncryptField. A tampered value, a wrong key or a
// truncated auth tag is an error, never partial plaintext.
func DecryptField(key []byte, packed string) (string, error) {
	parts := strings.Split(packed, ":")
	if len(parts) != 3 {
		return "", ErrMalformedField
	}
	iv, tag, ct := nodeBase64Decode(parts[0]), nodeBase64Decode(parts[1]), nodeBase64Decode(parts[2])
	// Only a full 16-byte tag is accepted. Node's setAuthTag also took
	// truncated tags (down to 4 bytes), which weakens forgery resistance; this
	// gateway only ever wrote 16-byte tags, so nothing legitimate is lost.
	if len(iv) == 0 || len(tag) != gcmTagBytes {
		return "", ErrMalformedField
	}
	gcm, err := newGCM(key, len(iv))
	if err != nil {
		return "", err
	}
	plain, err := gcm.Open(nil, iv, append(ct, tag...), nil)
	if err != nil {
		return "", fmt.Errorf("decrypt credential field: %w", err)
	}
	return string(plain), nil
}

func newGCM(key []byte, ivSize int) (cipher.AEAD, error) {
	if err := CheckKey(key, "Credential"); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if ivSize == gcmIVBytes {
		return cipher.NewGCM(block)
	}
	return cipher.NewGCMWithNonceSize(block, ivSize)
}

func isHex(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}

// nodeBase64Decode mirrors Buffer.from(s, "base64"): standard and URL-safe
// alphabets both accepted, any other character skipped, decoding stops at the
// first '=', and trailing bits that do not fill a byte are dropped.
func nodeBase64Decode(s string) []byte {
	out := make([]byte, 0, len(s)*3/4)
	var acc uint32
	var bits uint
	for i := 0; i < len(s); i++ {
		c := s[i]
		var v byte
		switch {
		case c >= 'A' && c <= 'Z':
			v = c - 'A'
		case c >= 'a' && c <= 'z':
			v = c - 'a' + 26
		case c >= '0' && c <= '9':
			v = c - '0' + 52
		case c == '+' || c == '-':
			v = 62
		case c == '/' || c == '_':
			v = 63
		case c == '=':
			return out
		default:
			continue
		}
		acc = acc<<6 | uint32(v)
		bits += 6
		if bits >= 8 {
			bits -= 8
			out = append(out, byte(acc>>bits))
			acc &= 1<<bits - 1
		}
	}
	return out
}
