package egressproxy

import (
	"context"
	"net"
	"net/http"
	"sync"
)

// sessions tracks hijacked connections (CONNECT tunnels and intercepted
// sessions). http.Server.Shutdown neither sees nor waits for them, so without
// this every model stream and `git push` in flight would be cut the moment a
// proxy pod exits.
type sessions struct {
	mu       sync.Mutex
	live     map[*session]struct{}
	draining bool
	idle     chan struct{} // closed when draining and live is empty
}

type session struct {
	conn net.Conn
	// inner is an intercepted session's per-connection server: on drain its
	// keep-alives are turned off, which closes it once idle and after the
	// request in flight. A raw tunnel has none and is waited for as is.
	inner *http.Server
}

func (ss *sessions) add(s *session) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.draining {
		return false
	}
	if ss.live == nil {
		ss.live = map[*session]struct{}{}
	}
	ss.live[s] = struct{}{}
	return true
}

func (ss *sessions) setInner(s *session, srv *http.Server) {
	ss.mu.Lock()
	s.inner = srv
	draining := ss.draining
	ss.mu.Unlock()
	if draining {
		srv.SetKeepAlivesEnabled(false)
	}
}

func (ss *sessions) done(s *session) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	delete(ss.live, s)
	if ss.draining && len(ss.live) == 0 && ss.idle != nil {
		close(ss.idle)
		ss.idle = nil
	}
}

// Drain refuses new tunnels, lets intercepted sessions finish the request in
// flight, and waits for every hijacked connection to close. When ctx ends
// first, the rest are closed. Call it after http.Server.Shutdown.
func (s *Server) Drain(ctx context.Context) {
	ss := &s.sessions
	ss.mu.Lock()
	ss.draining = true
	if len(ss.live) == 0 {
		ss.mu.Unlock()
		return
	}
	idle := make(chan struct{})
	ss.idle = idle
	var inners []*http.Server
	for sess := range ss.live {
		if sess.inner != nil {
			inners = append(inners, sess.inner)
		}
	}
	ss.mu.Unlock()
	for _, srv := range inners {
		srv.SetKeepAlivesEnabled(false)
	}
	select {
	case <-idle:
	case <-ctx.Done():
		ss.mu.Lock()
		var conns []net.Conn
		for sess := range ss.live {
			conns = append(conns, sess.conn)
		}
		ss.mu.Unlock()
		s.log.Warn("egress proxy drain timed out; closing connections", "open", len(conns))
		for _, c := range conns {
			_ = c.Close()
		}
	}
}
