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

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	aktisv1alpha2 "github.com/aktisai/orchestrator/controllers/core-controller/api/v1alpha2"
)

// claudeOAuthPlaceholder gives the pod the placeholder credentials file for a
// claudeOAuth auth (ADR 0065 §5): the real file's shape and non-secret fields
// (scopes, subscription type, rate-limit tier), placeholder tokens and a
// far-future expiry, under ClaudeCredentialsEnv and the IdentityProvider's
// envVar. The runtime writes it to ~/.claude/.credentials.json. ns is the
// policy's namespace.
func (r *AgentRunReconciler) claudeOAuthPlaceholder(ctx context.Context, run *aktisv1alpha2.AgentRun, rev *aktisv1alpha2.AgentRevision, ns string, c aktisv1alpha2.EgressClaudeOAuth, idpEnv func(string) (string, error), pod *egressPod) error {
	envs := []string{aktisv1alpha2.ClaudeCredentialsEnv}
	var ref *aktisv1alpha2.SecretKeySelector
	switch {
	case c.SecretKeyRef != nil:
		ref = c.SecretKeyRef
	case c.IdentityProvider != "":
		env, err := idpEnv(c.IdentityProvider)
		if err != nil {
			return err
		}
		if env != "" {
			envs = append(envs, env)
			refs := run.Spec.SecretEnv
			if w := rev.Spec.Runtime.Workload; w != nil {
				refs = append(append([]aktisv1alpha2.SecretEnvVar{}, refs...), w.SecretEnv...)
			}
			for _, e := range refs {
				if e.Name == env {
					ref = &aktisv1alpha2.SecretKeySelector{Name: e.SecretRef.Name, Key: e.SecretRef.Key}
					ns = run.Namespace
					break
				}
			}
		}
	}

	// The real file, only for its non-secret fields. Missing (the caller has
	// not linked it yet, say) still gets a placeholder file: the run fails on
	// the proxy's clear "no credential" answer rather than here.
	real := ""
	if ref != nil {
		var s corev1.Secret
		err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &s)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return fmt.Errorf("claudeOAuth credential Secret %s/%s: %w", ns, ref.Name, err)
		default:
			real = string(s.Data[ref.Key])
		}
	}
	file := ClaudePlaceholderCredentials(real, aktisv1alpha2.ClaudeOAuthPlaceholder(ns, c), aktisv1alpha2.ClaudeOAuthRefreshPlaceholder(ns, c))
	for _, env := range envs {
		if !pod.hasExtraEnv(env) {
			pod.extraEnv = append(pod.extraEnv, aktisv1alpha2.EnvVar{Name: env, Value: file})
		}
	}
	return nil
}

func (e *egressPod) hasExtraEnv(name string) bool {
	for _, x := range e.extraEnv {
		if x.Name == name {
			return true
		}
	}
	return false
}

// defaultClaudeScopes are Claude Code's login scopes, for a placeholder file
// whose real file could not be read.
var defaultClaudeScopes = []string{"user:inference", "user:profile", "user:sessions:claude_code"}

// ClaudePlaceholderCredentials is a `~/.claude/.credentials.json` with the
// real one's non-secret fields and the given placeholder tokens: everything
// under claudeAiOauth except token or secret fields, accessToken and
// refreshToken set to the placeholders, expiresAt far in the future. Other
// top-level entries (MCP servers' OAuth tokens, say) are dropped.
func ClaudePlaceholderCredentials(real, access, refresh string) string {
	inner := map[string]json.RawMessage{}
	var root map[string]json.RawMessage
	if json.Unmarshal([]byte(real), &root) == nil && root != nil {
		if raw, ok := root["claudeAiOauth"]; ok {
			_ = json.Unmarshal(raw, &inner)
		} else {
			inner = root
		}
	}
	out := map[string]any{}
	for k, v := range inner {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "token") || strings.Contains(lk, "secret") || lk == "expiresat" {
			continue
		}
		out[k] = v
	}
	if _, ok := out["scopes"]; !ok {
		out["scopes"] = defaultClaudeScopes
	}
	out["accessToken"] = access
	out["refreshToken"] = refresh
	out["expiresAt"] = aktisv1alpha2.ClaudePlaceholderExpiresAt
	b, _ := json.Marshal(map[string]any{"claudeAiOauth": out})
	return string(b)
}
