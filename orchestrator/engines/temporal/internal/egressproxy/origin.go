package egressproxy

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// origin is one allowed `scheme://host[:port]` (EgressPolicy destination
// origin): the host may start with a single `*.` wildcard label, which
// matches one or more labels.
type origin struct {
	scheme   string
	host     string // lowercase; without the "*." for a wildcard
	wildcard bool
	port     int
}

func defaultPort(scheme string) int {
	if scheme == "http" {
		return 80
	}
	return 443
}

// parseOrigin reads an origin. A trailing path of "/" is tolerated (an
// endpoint URL's origin, e.g. a ModelConfig endpoint); anything else is not.
func parseOrigin(s string) (origin, error) {
	u, err := url.Parse(strings.TrimSpace(s))
	if err != nil {
		return origin{}, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return origin{}, fmt.Errorf("origin %q: scheme must be http or https", s)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return origin{}, fmt.Errorf("origin %q: only scheme://host[:port]", s)
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return origin{}, fmt.Errorf("origin %q: no host", s)
	}
	o := origin{scheme: u.Scheme, host: host, port: defaultPort(u.Scheme)}
	if strings.HasPrefix(host, "*.") {
		o.wildcard = true
		o.host = host[2:]
		if o.host == "" || strings.Contains(o.host, "*") {
			return origin{}, fmt.Errorf("origin %q: one leading *. wildcard only", s)
		}
	} else if strings.Contains(host, "*") {
		return origin{}, fmt.Errorf("origin %q: one leading *. wildcard only", s)
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return origin{}, fmt.Errorf("origin %q: bad port", s)
		}
		o.port = n
	}
	return o, nil
}

// originOf is the origin of an endpoint URL (path ignored).
func originOf(endpoint string) (origin, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return origin{}, err
	}
	return parseOrigin(u.Scheme + "://" + u.Host)
}

// matches reports whether a request to scheme://host:port is to o.
func (o origin) matches(scheme, host string, port int) bool {
	if scheme != o.scheme || port != o.port {
		return false
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if !o.wildcard {
		return host == o.host
	}
	return strings.HasSuffix(host, "."+o.host) && len(host) > len(o.host)+1
}

// specificity orders matching origins: an exact host over a wildcard, a
// longer wildcard suffix over a shorter one.
func (o origin) specificity() int {
	if !o.wildcard {
		return 1 << 20
	}
	return len(o.host)
}

// isIPLiteral reports whether the origin names an IP address.
func (o origin) isIPLiteral() bool { return !o.wildcard && net.ParseIP(o.host) != nil }

func (o origin) String() string {
	h := o.host
	if o.wildcard {
		h = "*." + h
	}
	if strings.Contains(h, ":") {
		h = "[" + h + "]"
	}
	return fmt.Sprintf("%s://%s:%d", o.scheme, h, o.port)
}

// splitHostPort splits a CONNECT authority or a URL host, defaulting the port.
func splitHostPort(hostport, scheme string) (string, int, error) {
	host, p, err := net.SplitHostPort(hostport)
	if err != nil {
		// No port.
		if strings.Contains(err.Error(), "missing port") {
			return strings.Trim(hostport, "[]"), defaultPort(scheme), nil
		}
		return "", 0, err
	}
	n, err := strconv.Atoi(p)
	if err != nil || n < 1 || n > 65535 {
		return "", 0, fmt.Errorf("bad port %q", p)
	}
	return host, n, nil
}
