package egressproxy

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Metrics are the proxy's Prometheus counters, in the text exposition format.
// Labels are low-cardinality on purpose (no host, no run): those are in the
// logs.
type Metrics struct {
	mu       sync.Mutex
	counters map[string]*atomic.Int64
	help     map[string]string
	tunnels  atomic.Int64
}

func NewMetrics() *Metrics {
	return &Metrics{counters: map[string]*atomic.Int64{}, help: map[string]string{
		"aktis_egress_requests_total":                     "Requests and tunnels by decision (allow, deny) and mode (tunnel, intercept, http).",
		"aktis_egress_auth_failures_total":                "Proxy authentication failures by reason.",
		"aktis_egress_credential_errors_total":            "Credentials the proxy could not produce, by source.",
		"aktis_egress_injections_total":                   "Requests a credential was injected into, by source.",
		"aktis_egress_github_tokens_minted_total":         "GitHub App installation tokens minted.",
		"aktis_egress_serviceaccount_tokens_minted_total": "Run pod ServiceAccount tokens minted (TokenRequest).",
		"aktis_egress_upstream_errors_total":              "Upstream dial or request failures by mode.",
		"aktis_egress_claude_refreshes_total":             "claudeOAuth login renewals by source (secret, gateway) and outcome.",
		"aktis_egress_claude_refreshes_answered_total":    "Claude Code refreshes the proxy answered itself with placeholders.",
		"aktis_egress_claude_repairs_stuck_total":         "Background write-backs of a refreshed claudeOAuth login still failing after many attempts.",
		"aktis_egress_claude_refused_total":               "claudeOAuth requests refused before forwarding, by reason.",
		"aktis_egress_pocketid_logins_total":              "pocketIDPasskey sign-ins to Pocket ID by outcome (ok, error).",
	}}
}

func (m *Metrics) inc(name string, labels ...string) {
	if m == nil {
		return
	}
	var b strings.Builder
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteString("{")
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, "%s=%q", labels[i], labels[i+1])
		}
		b.WriteString("}")
	}
	key := b.String()
	m.mu.Lock()
	c, ok := m.counters[key]
	if !ok {
		c = &atomic.Int64{}
		m.counters[key] = c
	}
	m.mu.Unlock()
	c.Add(1)
}

// Get reads a counter (tests).
func (m *Metrics) Get(key string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.counters[key]; ok {
		return c.Load()
	}
	return 0
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	m.write(w)
}

func (m *Metrics) write(w io.Writer) {
	m.mu.Lock()
	keys := make([]string, 0, len(m.counters))
	for k := range m.counters {
		keys = append(keys, k)
	}
	values := map[string]int64{}
	for _, k := range keys {
		values[k] = m.counters[k].Load()
	}
	m.mu.Unlock()
	sort.Strings(keys)
	names := make([]string, 0, len(m.help))
	for n := range m.help {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", n, m.help[n], n)
		for _, k := range keys {
			if k == n || strings.HasPrefix(k, n+"{") {
				fmt.Fprintf(w, "%s %d\n", k, values[k])
			}
		}
	}
	fmt.Fprintf(w, "# HELP aktis_egress_active_tunnels Open CONNECT tunnels and intercepted connections.\n# TYPE aktis_egress_active_tunnels gauge\naktis_egress_active_tunnels %d\n", m.tunnels.Load())
}
