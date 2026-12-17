/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha2

// EgressPocketIDPasskey is a Pocket ID passkey the egress proxy signs in
// with, so a browser in the agent pod arrives at a Pocket ID instance (the
// destination's origin) already signed in, without ever holding the passkey
// or a session (ADR 0065 §5).
//
// The proxy runs the WebAuthn login itself (GET /api/webauthn/login/start,
// an ES256 assertion with the passkey, POST /api/webauthn/login/finish),
// caches the session until shortly before its JWT expires (or Pocket ID
// answers 401), and sets the session cookie only on the requests a sign-in
// to an OIDC client needs: GET and POST /authorize, GET /api/users/me,
// GET /api/oidc/interactions/<id> and POST
// /api/oidc/interactions/<id>/complete. Nothing else on that origin gets it,
// so a run cannot enrol a passkey or mint an API key with it. The proxy also
// drops Pocket ID's session cookies from every request the pod sends there
// and from every response. The auth takes no header, scheme or
// prefix: it sets its own cookie.
type EgressPocketIDPasskey struct {
	// secretKeyRef is a Secret key, in the policy's namespace, holding the
	// passkey as Chrome's virtual authenticator exports it (JSON:
	// credentialId, privateKey (base64 PKCS#8, an ES256 P-256 key), rpId,
	// userHandle, and optionally signCount, backupEligibility, backupState).
	// +required
	SecretKeyRef SecretKeySelector `json:"secretKeyRef"`
}

// PocketIDPasskeyPlaceholder stands for a passkey's Secret key (namespace is
// the policy's). The proxy never takes it from a request: it only keeps the
// real passkey out of the pod should a secretEnv entry still reference it.
func PocketIDPasskeyPlaceholder(namespace string, ref SecretKeySelector) string {
	return EgressPlaceholderPrefix + "pocketidpasskey-" + placeholderDigest(namespace+"/"+ref.Name+"/"+ref.Key)
}
