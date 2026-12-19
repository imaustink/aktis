package egressproxy

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Config is the proxy's configuration.
type Config struct {
	// Namespace is where agent runs (and their pods, revisions, policies) live.
	Namespace string
	// Key is the HMAC key run credentials are derived from (core-controller
	// EgressRunToken).
	Key []byte
	// VerifySourceIP also requires a request to come from one of the run's
	// pods (defense in depth beside the credential).
	VerifySourceIP bool
	// UpstreamRoots verifies upstream TLS; nil means the system roots.
	UpstreamRoots *x509.CertPool
	// ClusterRoots verifies the upstream of a request that gets a
	// ServiceAccount token (the cluster's API server): the cluster CA, and
	// only it, so the token never goes anywhere else. Nil refuses those
	// requests.
	ClusterRoots *x509.CertPool
	// DialTimeout bounds upstream dials. Default 10s.
	DialTimeout time.Duration
	// AllowPrivateUpstreams turns off the private-address guard (tests).
	AllowPrivateUpstreams bool

	// ClaudeTokenURL and ClaudeClientID are where and as whom a claudeOAuth
	// login is refreshed. Default Claude Code's own (ClaudeTokenURL,
	// ClaudeClientID).
	ClaudeTokenURL string
	ClaudeClientID string
	// ClaudeCredentialURL, when set, is where a linked claudeOAuth login is
	// fetched from instead of the URL in the run's grant (the integration
	// gateway's in-cluster /claude-auth/api/credential).
	ClaudeCredentialURL string
	// Holder names this replica in a claudeOAuth Secret's refresh lease;
	// the proxy adds a per-process suffix, so a restarted container is a
	// different holder from the process it replaces.
	Holder string
}

// Server is the egress proxy.
type Server struct {
	cfg      Config
	store    Store
	ca       *CA
	creds    *credentials
	metrics  *Metrics
	log      *slog.Logger
	upstream *http.Transport
	// cluster is upstream verified with ClusterRoots (nil without them).
	cluster  *http.Transport
	sessions sessions
}

// NewServer builds the proxy. httpClient is used for GitHub App token mints.
func NewServer(cfg Config, st Store, ca *CA, metrics *Metrics, log *slog.Logger, httpClient *http.Client) *Server {
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	s := &Server{cfg: cfg, store: st, ca: ca, metrics: metrics, log: log}
	gh := newGitHubApps(st, httpClient)
	gh.minted = func() { metrics.inc("aktis_egress_github_tokens_minted_total") }
	sat := newServiceAccountTokens(st)
	sat.minted = func() { metrics.inc("aktis_egress_serviceaccount_tokens_minted_total") }
	s.creds = &credentials{store: st, github: gh, claude: newClaudeLogins(cfg, st, httpClient, metrics, log), serviceAccounts: sat, pocketID: newPocketIDLogins(st, metrics, log)}
	s.upstream = &http.Transport{
		Proxy:                 nil,
		DialContext:           s.dial,
		TLSClientConfig:       &tls.Config{RootCAs: cfg.UpstreamRoots, MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	if cfg.ClusterRoots != nil {
		s.cluster = s.upstream.Clone()
		s.cluster.TLSClientConfig = &tls.Config{RootCAs: cfg.ClusterRoots, MinVersion: tls.VersionTLS12}
	}
	return s
}

// runIdentity is an authenticated run.
type runIdentity struct {
	run *agentRun
	rev *agentRevision
	pol *policy
}

func (id *runIdentity) name() string { return id.run.Metadata.Name }

type ctxKey int

const allowPrivateKey ctxKey = 0

// ServeHTTP is the forward proxy: CONNECT for https, absolute-form requests
// for plain http.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, status, reason := s.authenticate(r)
	if id == nil {
		s.metrics.inc("aktis_egress_auth_failures_total", "reason", reason)
		s.log.Warn("proxy authentication failed", "reason", reason, "remote", r.RemoteAddr)
		if status == http.StatusProxyAuthRequired {
			w.Header().Set("Proxy-Authenticate", `Basic realm="aktis-egress"`)
		}
		http.Error(w, "aktis egress proxy: "+reason, status)
		return
	}
	if r.Method == http.MethodConnect {
		s.handleConnect(w, r, id)
		return
	}
	if r.URL.Scheme != "http" || r.URL.Host == "" {
		http.Error(w, "aktis egress proxy: send https through CONNECT; only absolute http:// URLs are proxied directly", http.StatusBadRequest)
		return
	}
	host, port, err := splitHostPort(r.URL.Host, "http")
	if err != nil {
		http.Error(w, "aktis egress proxy: bad host", http.StatusBadRequest)
		return
	}
	rl := id.pol.match("http", host, port)
	if rl == nil {
		s.deny(w, id, "http", host, port)
		return
	}
	s.metrics.inc("aktis_egress_requests_total", "decision", "allow", "mode", "http")
	s.forward(w, r, id, rl, &url.URL{Scheme: "http", Host: net.JoinHostPort(host, strconv.Itoa(port))}, "http")
}

// authenticate checks Proxy-Authorization (Basic run:token) and, optionally,
// that the request comes from the run's pod; then resolves the run's policy.
func (s *Server) authenticate(r *http.Request) (*runIdentity, int, string) {
	h := r.Header.Get("Proxy-Authorization")
	if h == "" {
		return nil, http.StatusProxyAuthRequired, "proxy credentials required"
	}
	if len(h) < 6 || !strings.EqualFold(h[:6], "basic ") {
		return nil, http.StatusProxyAuthRequired, "proxy credentials must be Basic"
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(h[6:]))
	if err != nil {
		return nil, http.StatusProxyAuthRequired, "malformed proxy credentials"
	}
	name, token, ok := strings.Cut(string(raw), ":")
	if !ok || name == "" {
		return nil, http.StatusProxyAuthRequired, "malformed proxy credentials"
	}
	if name, err = url.PathUnescape(name); err != nil {
		return nil, http.StatusProxyAuthRequired, "malformed proxy credentials"
	}
	if token, err = url.PathUnescape(token); err != nil {
		return nil, http.StatusProxyAuthRequired, "malformed proxy credentials"
	}
	want := RunToken(s.cfg.Key, s.cfg.Namespace, name)
	if !hmac.Equal([]byte(token), []byte(want)) {
		return nil, http.StatusProxyAuthRequired, "invalid proxy credentials"
	}
	run, err := s.store.AgentRun(s.cfg.Namespace, name)
	if err != nil {
		return nil, http.StatusForbidden, "run not found"
	}
	if run.Status.Phase == "Succeeded" || run.Status.Phase == "Failed" {
		return nil, http.StatusForbidden, "run has finished"
	}
	if s.cfg.VerifySourceIP && !s.fromRunPod(r, name) {
		return nil, http.StatusForbidden, "request does not come from the run's pod"
	}
	rev, err := s.store.Revision(s.cfg.Namespace, run.Spec.RevisionRef)
	if err != nil {
		return nil, http.StatusForbidden, "run's revision not found"
	}
	pol, problems := resolvePolicy(s.store, run, rev)
	for _, p := range problems {
		s.log.Warn("egress policy problem", "run", name, "problem", p)
	}
	return &runIdentity{run: run, rev: rev, pol: pol}, 0, ""
}

// fromRunPod checks the source IP against the run's pods. A pod that has
// just started may not be in the informer yet, so it is retried briefly.
func (s *Server) fromRunPod(r *http.Request, run string) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	src := net.ParseIP(host)
	for i := 0; i < 20; i++ {
		for _, ip := range s.store.PodIPs(s.cfg.Namespace, run) {
			if p := net.ParseIP(ip); p != nil && p.Equal(src) {
				return true
			}
		}
		select {
		case <-r.Context().Done():
			return false
		case <-time.After(100 * time.Millisecond):
		}
	}
	return false
}

// RunToken is a run's proxy password (core-controller EgressRunToken).
func RunToken(key []byte, namespace, name string) string {
	m := hmac.New(sha256.New, key)
	m.Write([]byte("aktis-egress:" + namespace + "/" + name))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

func (s *Server) deny(w http.ResponseWriter, id *runIdentity, scheme, host string, port int) {
	mode := map[string]string{"https": "tunnel", "http": "http"}[scheme]
	s.metrics.inc("aktis_egress_requests_total", "decision", "deny", "mode", mode)
	s.log.Info("egress denied", "run", id.name(), "origin", fmt.Sprintf("%s://%s:%d", scheme, host, port))
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Aktis-Egress", "denied")
	w.WriteHeader(http.StatusForbidden)
	fmt.Fprintf(w, "aktis egress proxy: %s://%s:%d is not allowed for run %s.\n"+
		"Agent pods reach only the origins their AgentRevision implies and those in their Agent's and AgentRuntime's EgressPolicies (docs/adr/0065 §5).\n", scheme, host, port, id.name())
}

func (s *Server) handleConnect(w http.ResponseWriter, r *http.Request, id *runIdentity) {
	host, port, err := splitHostPort(r.Host, "https")
	if err != nil {
		http.Error(w, "aktis egress proxy: bad CONNECT target", http.StatusBadRequest)
		return
	}
	// A CONNECT is usually TLS, but HTTP clients behind HTTPS_PROXY tunnel
	// plain http too (Node's fetch with NODE_USE_ENV_PROXY: undici's
	// ProxyAgent CONNECTs to host:80). So an allowed http:// origin is
	// tunnelled as well, and, when its rule injects a credential, served as
	// plain HTTP on the tunnel instead of TLS.
	scheme := "https"
	rl := id.pol.match("https", host, port)
	if rl == nil {
		if rl = id.pol.match("http", host, port); rl != nil {
			scheme = "http"
		}
	}
	if rl == nil {
		s.deny(w, id, "https", host, port)
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "aktis egress proxy: cannot hijack", http.StatusInternalServerError)
		return
	}
	ctx := context.WithValue(context.Background(), allowPrivateKey, rl.allowsPrivate())

	// A tunnel dials before answering, so an unreachable destination is a
	// 502 to the client instead of a dead tunnel.
	var upstream net.Conn
	if len(rl.auth) == 0 {
		dctx, cancel := context.WithTimeout(ctx, s.cfg.DialTimeout)
		upstream, err = s.dial(dctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		cancel()
		if err != nil {
			s.metrics.inc("aktis_egress_upstream_errors_total", "mode", "tunnel")
			s.log.Warn("egress upstream dial failed", "run", id.name(), "host", host, "port", port, "error", err.Error())
			http.Error(w, "aktis egress proxy: cannot reach "+host, http.StatusBadGateway)
			return
		}
	}

	conn, rw, err := hj.Hijack()
	if err != nil {
		if upstream != nil {
			upstream.Close()
		}
		return
	}
	client := &bufferedConn{Conn: conn, r: rw.Reader}
	sess := &session{conn: conn}
	if !s.sessions.add(sess) {
		// Shutting down: no new tunnels. The client retries on another replica.
		_, _ = conn.Write([]byte("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"))
		conn.Close()
		if upstream != nil {
			upstream.Close()
		}
		return
	}
	defer s.sessions.done(sess)
	if _, err := conn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		conn.Close()
		if upstream != nil {
			upstream.Close()
		}
		return
	}
	s.metrics.tunnels.Add(1)
	defer s.metrics.tunnels.Add(-1)

	if upstream != nil {
		s.metrics.inc("aktis_egress_requests_total", "decision", "allow", "mode", "tunnel")
		s.log.Info("egress tunnel", "run", id.name(), "host", host, "port", port, "rule", rl.from)
		pipe(client, upstream)
		return
	}
	s.metrics.inc("aktis_egress_requests_total", "decision", "allow", "mode", "intercept")
	s.intercept(ctx, client, sess, id, rl, scheme, host, port)
}

// intercept serves the client's requests over the one tunnelled connection,
// injecting the credential. For https it terminates the client's TLS with a
// leaf for host signed by the deployment CA; for an http rule the tunnel
// carries plain HTTP/1.1.
func (s *Server) intercept(ctx context.Context, conn net.Conn, sess *session, id *runIdentity, rl *rule, scheme, host string, port int) {
	served := conn
	if scheme == "https" {
		served = tls.Server(conn, &tls.Config{
			MinVersion: tls.VersionTLS12,
			NextProtos: []string{"http/1.1"},
			GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
				// Always the CONNECT host, whatever SNI says: the leaf must
				// match where the bytes actually go.
				return s.ca.leaf(host)
			},
		})
	}
	target := &url.URL{Scheme: scheme, Host: net.JoinHostPort(host, strconv.Itoa(port))}
	if (scheme == "https" && port == 443) || (scheme == "http" && port == 80) {
		target.Host = host
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqHost, _, err := splitHostPort(r.Host, scheme)
			if err != nil || !strings.EqualFold(strings.TrimSuffix(reqHost, "."), strings.TrimSuffix(host, ".")) {
				http.Error(w, "aktis egress proxy: Host does not match the CONNECT target", http.StatusMisdirectedRequest)
				return
			}
			s.forward(w, r.WithContext(context.WithValue(r.Context(), allowPrivateKey, ctx.Value(allowPrivateKey))), id, rl, target, "intercept")
		}),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelDebug),
	}
	s.sessions.setInner(sess, srv)
	_ = srv.Serve(newOneConnListener(served))
}

// forward sends one request upstream through the reverse proxy, with the
// rule's credential set.
func (s *Server) forward(w http.ResponseWriter, r *http.Request, id *runIdentity, rl *rule, target *url.URL, mode string) {
	if s.claudeIntercept(w, r, id, rl) {
		return
	}
	cand := rl.selectAuth(r.Header)
	if cand != nil && cand.auth.ClaudeOAuth != nil && !claudeInjects(cand, r) {
		// A claude.ai login replaces only its own placeholder; anything else
		// (Remote Control's session tokens) passes as sent.
		cand = nil
	}
	if cand != nil && cand.auth.ClaudeOAuth != nil && claudeMintsCredential(r) {
		// The login must not buy the pod a credential it would keep.
		s.metrics.inc("aktis_egress_claude_refused_total", "reason", "mints-credential")
		s.log.Warn("claudeOAuth: refused a request that would mint a credential with the login", "run", id.name(), "host", target.Hostname(), "method", r.Method, "path", r.URL.Path)
		http.Error(w, "aktis egress proxy: the claude.ai login is not injected into requests that mint credentials", http.StatusForbidden)
		return
	}
	// A Pocket ID passkey is no header credential: it is handled below on
	// every request to its origin, whichever candidate the request selects.
	pocket := rl.pocketIDCandidate()
	if cand != nil && cand.auth.PocketIDPasskey != nil {
		cand = nil
	}
	transport := s.upstream
	if cand != nil && cand.auth.ServiceAccountToken != nil {
		// A ServiceAccount token goes only to a server the cluster CA vouches
		// for, over TLS: never in clear, never to a publicly trusted host.
		if s.cluster == nil || target.Scheme != "https" {
			s.metrics.inc("aktis_egress_credential_errors_total", "source", cand.auth.sourceKind())
			s.log.Warn("egress credential unavailable", "run", id.name(), "host", target.Hostname(), "source", cand.auth.sourceKind(), "error", "no cluster CA or not https")
			http.Error(w, "aktis egress proxy: no credential for "+target.Hostname()+": serviceAccountToken needs an https origin and the proxy's cluster CA", http.StatusBadGateway)
			return
		}
		transport = s.cluster
	}
	var value string
	var modifyResponse func(*http.Response) error
	if cand != nil {
		v, err := s.creds.value(r.Context(), id.run, id.rev, cand)
		if err != nil {
			s.metrics.inc("aktis_egress_credential_errors_total", "source", cand.auth.sourceKind())
			var ce *credentialError
			msg := "credential unavailable"
			if errors.As(err, &ce) {
				msg = ce.msg
			}
			s.log.Warn("egress credential unavailable", "run", id.name(), "host", target.Hostname(), "source", cand.auth.sourceKind(), "error", msg)
			if ce != nil && ce.relink && cand.auth.ClaudeOAuth != nil {
				claudeLoggedOut(w, "the gateway could not renew the linked login")
				return
			}
			http.Error(w, "aktis egress proxy: no credential for "+target.Hostname()+": "+msg, http.StatusBadGateway)
			return
		}
		value = headerValue(cand.auth, v)
		if cand.auth.ClaudeOAuth != nil {
			modifyResponse = s.claudeResponse(claudeKey(id.run, cand), v, cand.placeholder)
		}
		s.metrics.inc("aktis_egress_injections_total", "source", cand.auth.sourceKind())
		s.log.Info("egress request", "run", id.name(), "host", target.Hostname(), "method", r.Method, "path", r.URL.Path, "auth", cand.auth.sourceKind(), "header", cand.auth.Header)
	} else if len(rl.auth) > 0 {
		s.metrics.inc("aktis_egress_client_credentials_total")
		s.log.Info("egress request", "run", id.name(), "host", target.Hostname(), "method", r.Method, "path", r.URL.Path, "auth", "client")
	} else if mode == "http" {
		s.log.Info("egress request", "run", id.name(), "host", target.Hostname(), "method", r.Method, "path", r.URL.Path)
	}
	if allow := r.Context().Value(allowPrivateKey); allow == nil {
		r = r.WithContext(context.WithValue(r.Context(), allowPrivateKey, rl.allowsPrivate()))
	}
	var pocketSession string
	if pocket != nil {
		var ok bool
		if pocketSession, modifyResponse, ok = s.pocketIDRequest(w, r, id, pocket, target, s.upstream, modifyResponse); !ok {
			return
		}
	}

	rp := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.Host = target.Host
			// The request URL itself must not carry a path prefix of its own.
			pr.Out.URL.Path, pr.Out.URL.RawPath = pr.In.URL.Path, pr.In.URL.RawPath
			if cand != nil {
				pr.Out.Header.Set(cand.auth.Header, value)
				if cand.auth.ClaudeOAuth != nil {
					// Let the transport negotiate compression and decode it,
					// so claudeResponse redacts plain bytes: a gzip or br
					// body the pod asked for would hide the token from it.
					pr.Out.Header.Del("Accept-Encoding")
				}
			}
			if pocket != nil {
				// Never the pod's own Pocket ID session; the proxy's only on
				// the paths that get it.
				stripPocketIDCookies(pr.Out.Header, pocketSession)
			}
			// Never forward a placeholder: drop any header still carrying one
			// (another candidate's header the client also filled, say).
			for k, vs := range pr.Out.Header {
				for _, v := range vs {
					if containsPlaceholder(v) {
						pr.Out.Header.Del(k)
						break
					}
				}
			}
		},
		Transport:      transport,
		ModifyResponse: modifyResponse,
		FlushInterval:  -1, // stream (SSE, chunked) as it arrives; Upgrade (WebSocket) is spliced
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			s.metrics.inc("aktis_egress_upstream_errors_total", "mode", mode)
			s.log.Warn("egress upstream request failed", "run", id.name(), "host", target.Hostname(), "error", err.Error())
			http.Error(w, "aktis egress proxy: upstream request failed", http.StatusBadGateway)
		},
		ErrorLog: slog.NewLogLogger(s.log.Handler(), slog.LevelDebug),
	}
	rp.ServeHTTP(w, r)
}

// allowsPrivate: a destination named by an exact host (or IP) may resolve to
// a private address (an in-cluster or LAN service an operator allowed on
// purpose); a wildcard may not, so `*.example.com` can't be pointed at the
// cluster by whoever controls that DNS.
func (r *rule) allowsPrivate() bool { return !r.origin.wildcard }

// dial connects upstream, refusing loopback, link-local (cloud metadata),
// unspecified and multicast addresses always, and private ones unless the
// rule allows them.
func (s *Server) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	allowPrivate, _ := ctx.Value(allowPrivateKey).(bool)
	d := &net.Dialer{Timeout: s.cfg.DialTimeout, KeepAlive: 30 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		if s.cfg.AllowPrivateUpstreams {
			return nil
		}
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return err
		}
		ip := net.ParseIP(host)
		if ip == nil {
			return fmt.Errorf("refusing non-IP address %q", host)
		}
		if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() {
			return fmt.Errorf("refusing to connect to %s", ip)
		}
		if ip.IsPrivate() && !allowPrivate {
			return fmt.Errorf("refusing to connect a wildcard origin to private address %s", ip)
		}
		return nil
	}}
	return d.DialContext(ctx, network, addr)
}

// pipe copies both ways until either side closes.
func pipe(a, b net.Conn) {
	var wg sync.WaitGroup
	wg.Add(2)
	cp := func(dst, src net.Conn) {
		defer wg.Done()
		_, _ = io.Copy(dst, src)
		if c, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = c.CloseWrite()
		} else {
			_ = dst.Close()
		}
	}
	go cp(a, b)
	go cp(b, a)
	wg.Wait()
	a.Close()
	b.Close()
}

// bufferedConn reads first from what the hijacked server had buffered.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

func (c *bufferedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return c.Conn.Close()
}

// oneConnListener hands out one connection, then blocks until it closes, so
// http.Server.Serve returns when the client goes away.
type oneConnListener struct {
	conn net.Conn
	once sync.Once
	done chan struct{}
}

func newOneConnListener(c net.Conn) *oneConnListener {
	l := &oneConnListener{done: make(chan struct{})}
	l.conn = &closeNotifyConn{Conn: c, onClose: func() { l.once.Do(func() { close(l.done) }) }}
	return l
}

func (l *oneConnListener) Accept() (net.Conn, error) {
	if c := l.conn; c != nil {
		l.conn = nil
		return c, nil
	}
	<-l.done
	return nil, net.ErrClosed
}

func (l *oneConnListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *oneConnListener) Addr() net.Addr { return &net.TCPAddr{} }

type closeNotifyConn struct {
	net.Conn
	onClose func()
}

func (c *closeNotifyConn) Close() error {
	err := c.Conn.Close()
	c.onClose()
	return err
}
