package httptransport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"
)

// LocalHTTPS says which names belong to the HTTPS proxy of a server on the same machine, and where that proxy listens. It comes
// from pbh (edgeports.LocalHTTPSEnv). A nil one has no names.
type LocalHTTPS struct {
	Address string
	names   map[string]bool
}

// LocalHTTPSDialTimeout bounds a connection to the proxy.
const LocalHTTPSDialTimeout = 3 * time.Second

// ParseLocalHTTPS reads "ADDRESS NAME...", the proxy's loopback address and the names; "" is no rule.
func ParseLocalHTTPS(value string) (*LocalHTTPS, error) {
	fields := strings.Fields(value)
	if len(fields) == 0 {
		return nil, nil
	}
	address, err := netip.ParseAddrPort(fields[0])
	if err != nil || !address.Addr().IsLoopback() || address.Port() == 0 {
		return nil, fmt.Errorf("local HTTPS: %q is not a loopback address with a port", fields[0])
	}
	if len(fields) == 1 {
		return nil, errors.New("local HTTPS: no names")
	}
	l := &LocalHTTPS{Address: address.String(), names: map[string]bool{}}
	for _, name := range fields[1:] {
		if !ValidHostname(name) {
			return nil, fmt.Errorf("local HTTPS: %q is not a lowercase host name", name)
		}
		l.names[name] = true
	}
	return l, nil
}

// Serves reports whether host is a name of this rule.
func (l *LocalHTTPS) Serves(host string) bool { return l != nil && l.names[host] }

// Dial is how an edge or relay reaches its control plane: a name of this rule is dialed at the proxy itself, not through port 443,
// which the edge opens only after it asked the control plane. Any other address is dialed as it is.
func (l *LocalHTTPS) Dial(ctx context.Context, network, address string) (net.Conn, error) {
	if host, _, err := net.SplitHostPort(address); err == nil && l.Serves(host) {
		return (&net.Dialer{Timeout: LocalHTTPSDialTimeout}).DialContext(ctx, "tcp", l.Address)
	}
	return DialIPv4First(ctx, network, address)
}

// ValidHostname reports whether host is a lowercase DNS name: labels of letters, digits and inner hyphens, and no address.
func ValidHostname(host string) bool {
	if len(host) == 0 || len(host) > 253 || net.ParseIP(host) != nil {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, char := range label {
			if char != '-' && (char < 'a' || char > 'z') && (char < '0' || char > '9') {
				return false
			}
		}
	}
	return true
}
