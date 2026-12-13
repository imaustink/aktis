package egressproxy

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"sort"
	"strings"
)

// authCandidate is one credential a destination may get, with where it is
// read from.
type authCandidate struct {
	auth egressAuth
	// namespace of the object the auth came from: Secret keys are read there.
	namespace   string
	placeholder string
}

// rule is one allowed origin and the credentials for it: auth[0] is the
// default, the rest are chosen by the placeholder a request presents.
type rule struct {
	origin origin
	auth   []authCandidate
	// from names where the rule came from, for logs ("implied", "policy:x").
	from string
}

// policy is everything one run may reach.
type policy struct {
	rules []rule
	// denied are origins no rule may allow: the bound MCP servers', which
	// the pod reaches only through the workflow (docs/adr/0065 §5).
	denied []origin
}

// defaultModelOrigins are the provider APIs a ModelConfig without an
// endpoint reaches.
var defaultModelOrigins = map[string]string{
	"anthropic": "https://api.anthropic.com",
	"openai":    "https://api.openai.com",
}

// resolvePolicy builds a run's policy: the origins its revision implies
// (spec.egress.origins, the model endpoint with its ModelConfig credential,
// the run's telemetry collector), plus every destination of the revision's
// EgressPolicies (spec.egress.policyRefs, the Agent's and the runtime's),
// less spec.egress.deniedOrigins, which win over whatever allows them.
func resolvePolicy(st Store, run *agentRun, rev *agentRevision) (*policy, []string) {
	var p policy
	var problems []string
	ns := run.Metadata.Namespace
	add := func(o string, from string, auth ...authCandidate) {
		parsed, err := parseOrigin(o)
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", from, err))
			return
		}
		p.rules = append(p.rules, rule{origin: parsed, auth: auth, from: from})
	}

	for _, o := range rev.Spec.Egress.DeniedOrigins {
		parsed, err := parseOrigin(o)
		if err != nil {
			problems = append(problems, fmt.Sprintf("denied origin: %v", err))
			continue
		}
		p.denied = append(p.denied, parsed)
	}
	for _, o := range rev.Spec.Egress.Origins {
		add(o, "implied")
	}
	if m := rev.Spec.Model; m != nil {
		endpoint := m.Endpoint
		if endpoint == "" {
			endpoint = defaultModelOrigins[m.Provider]
		}
		if endpoint != "" {
			o, err := originOf(endpoint)
			if err != nil {
				problems = append(problems, fmt.Sprintf("model endpoint: %v", err))
			} else {
				var auth []authCandidate
				if c := m.Credential; c != nil {
					a := modelAuth(m.Provider, c)
					credNS := m.ConfigRef.Namespace
					if credNS == "" {
						credNS = ns
					}
					auth = append(auth, authCandidate{auth: a, namespace: credNS, placeholder: placeholderFor(credNS, a)})
				}
				p.rules = append(p.rules, rule{origin: o, auth: auth, from: "model"})
			}
		}
	}
	if t := run.Spec.Telemetry; t != nil && t.OTLPEndpoint != "" {
		if o, err := originOf(t.OTLPEndpoint); err == nil {
			p.rules = append(p.rules, rule{origin: o, from: "telemetry"})
		}
	}

	for _, ref := range rev.Spec.Egress.PolicyRefs {
		pol, err := st.Policy(ns, ref.Name)
		if err != nil || pol == nil {
			problems = append(problems, fmt.Sprintf("EgressPolicy %s/%s not found", ns, ref.Name))
			continue
		}
		for _, d := range pol.Spec.Destinations {
			var auth []authCandidate
			if d.Auth != nil {
				auth = append(auth, authCandidate{auth: *d.Auth, namespace: pol.Metadata.Namespace, placeholder: placeholderFor(pol.Metadata.Namespace, *d.Auth)})
				for _, a := range d.AlternateAuth {
					auth = append(auth, authCandidate{auth: a, namespace: pol.Metadata.Namespace, placeholder: placeholderFor(pol.Metadata.Namespace, a)})
				}
			}
			add(d.Origin, "policy:"+ref.Name, auth...)
		}
	}
	return &p, problems
}

// modelAuth is how a ModelConfig credential is presented: Anthropic API
// keys as x-api-key, everything else (an Anthropic OAuth token from an
// IdentityProvider such as `claude`, any OpenAI-style key) as a bearer token.
func modelAuth(provider string, c *modelCredential) egressAuth {
	a := egressAuth{Header: "Authorization", Scheme: "bearer", SecretKeyRef: c.SecretKeyRef, IdentityProvider: c.IdentityProvider}
	if provider == "anthropic" && c.SecretKeyRef != nil {
		a.Header, a.Scheme = "x-api-key", "raw"
	}
	return a
}

// match finds the rule for scheme://host:port: the most specific matching
// origin; among equally specific ones, all their credentials, policy auth
// first. A denied origin matches nothing, whatever rule would allow it.
func (p *policy) match(scheme, host string, port int) *rule {
	for _, d := range p.denied {
		if d.matches(scheme, host, port) {
			return nil
		}
	}
	var hits []rule
	for _, r := range p.rules {
		if r.origin.matches(scheme, host, port) {
			hits = append(hits, r)
		}
	}
	if len(hits) == 0 {
		return nil
	}
	sort.SliceStable(hits, func(i, j int) bool { return hits[i].origin.specificity() > hits[j].origin.specificity() })
	best := hits[0]
	merged := rule{origin: best.origin, from: best.from}
	// Credentials from every equally specific rule; rules with auth from
	// policies come first so an explicit policy is the default.
	sort.SliceStable(hits, func(i, j int) bool {
		return strings.HasPrefix(hits[i].from, "policy:") && !strings.HasPrefix(hits[j].from, "policy:")
	})
	for _, h := range hits {
		if h.origin.specificity() != best.origin.specificity() {
			continue
		}
		merged.auth = append(merged.auth, h.auth...)
	}
	return &merged
}

// selectAuth picks the credential for a request: the candidate whose
// placeholder the request presents in that candidate's own header, else the
// first (default) one.
func (r *rule) selectAuth(h http.Header) *authCandidate {
	if len(r.auth) == 0 {
		return nil
	}
	for i := range r.auth {
		c := &r.auth[i]
		if c.placeholder != "" && presented(h.Values(c.auth.Header), c.auth.Scheme) == c.placeholder {
			return c
		}
	}
	// A client that brought a real credential of its own (Remote Control's
	// in-pod Claude login, say) keeps it: overwriting it, or adding the
	// policy's alongside, would act as someone it didn't ask to be. It
	// already holds that credential, so passing it through leaks nothing.
	if clientCredential(h, r.auth) {
		return nil
	}
	return &r.auth[0]
}

// clientCredential: the request carries a non-placeholder value in a header
// one of the rule's credentials would set, or in Authorization.
func clientCredential(h http.Header, auth []authCandidate) bool {
	headers := []string{"Authorization"}
	for _, c := range auth {
		headers = append(headers, c.auth.Header)
	}
	for _, name := range headers {
		vs := h.Values(name)
		if len(vs) == 0 || presented(vs, "") != "" {
			continue
		}
		for _, v := range vs {
			if strings.TrimSpace(v) != "" && !containsPlaceholder(v) {
				return true
			}
		}
	}
	return false
}

// presented is the credential a client put in a header, unwrapped from the
// scheme it would be in: "Bearer x" / "token x" (gh), Basic user:x (git).
func presented(values []string, scheme string) string {
	for _, v := range values {
		v = strings.TrimSpace(v)
		lower := strings.ToLower(v)
		switch {
		case strings.HasPrefix(lower, "basic "):
			raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(v[6:]))
			if err != nil {
				continue
			}
			if _, pass, ok := strings.Cut(string(raw), ":"); ok && containsPlaceholder(pass) {
				return pass
			}
		case strings.HasPrefix(lower, "bearer "):
			v = strings.TrimSpace(v[7:])
		case strings.HasPrefix(lower, "token "):
			v = strings.TrimSpace(v[6:])
		}
		if i := strings.Index(v, PlaceholderPrefix); i >= 0 {
			return v[i:]
		}
	}
	return ""
}

// headerValue formats a credential for a's header.
func headerValue(a egressAuth, credential string) string {
	switch a.Scheme {
	case "bearer":
		return "Bearer " + credential
	case "basic-x-access-token":
		return "Basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+credential))
	default:
		return a.Prefix + credential
	}
}
