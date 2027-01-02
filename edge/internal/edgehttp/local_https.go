package edgehttp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/paperboat-oss/paperboat/shared/httptransport"
	"github.com/paperboat-oss/paperboat/shared/proxyprotocol"
	"github.com/paperboat-oss/paperboat/shared/safego"
)

// LocalHTTPS is the one rule of an edge that shares port 443 with a server on the same machine: connections for these
// exact names go, still encrypted, to that server's HTTPS proxy. The names come from pbh, not from the server, so they
// are served while the server restarts. The proxy learns the visitor's address from a PROXY protocol header.
type LocalHTTPS struct {
	rule *httptransport.LocalHTTPS

	mu      sync.Mutex
	open    map[net.Conn]struct{}
	stopped bool
}

// NewLocalHTTPS serves rule; nil is no rule.
func NewLocalHTTPS(rule *httptransport.LocalHTTPS) *LocalHTTPS {
	if rule == nil {
		return nil
	}
	return &LocalHTTPS{rule: rule, open: map[net.Conn]struct{}{}}
}

func (l *LocalHTTPS) serves(host string) bool { return l != nil && l.rule.Serves(host) }

// pass carries visitor, whose ClientHello it replays, until either side ends. It owns visitor, which track counted.
func (l *LocalHTTPS) pass(ctx context.Context, visitor net.Conn) error {
	defer l.untrack(visitor)
	defer visitor.Close()
	client, clientErr := netip.ParseAddrPort(visitor.RemoteAddr().String())
	target, targetErr := netip.ParseAddrPort(visitor.LocalAddr().String())
	if err := errors.Join(clientErr, targetErr); err != nil {
		return fmt.Errorf("local HTTPS: the visitor’s address: %w", err)
	}
	client = netip.AddrPortFrom(client.Addr().Unmap().WithZone(""), client.Port())
	target = netip.AddrPortFrom(target.Addr().Unmap().WithZone(""), target.Port())
	dialer := net.Dialer{Timeout: httptransport.LocalHTTPSDialTimeout}
	connection, err := dialer.DialContext(ctx, "tcp", l.rule.Address)
	if err != nil {
		return fmt.Errorf("local HTTPS: %w", err)
	}
	proxy := connection.(*net.TCPConn)
	defer proxy.Close()
	if _, err := proxy.Write(proxyprotocol.V2(proxyprotocol.Stream, client, target)); err != nil {
		return fmt.Errorf("local HTTPS: %w", err)
	}
	keepPublicTCPAlive(visitor)
	done := make(chan struct{})
	go func() {
		defer safego.Report()
		defer close(done)
		if _, err := io.Copy(proxy, visitor); err != nil {
			_ = proxy.Close() // the visitor is gone: the other direction ends too
			return
		}
		_ = proxy.CloseWrite()
	}()
	if _, err := io.Copy(visitor, proxy); err == nil {
		_ = visitor.(interface{ CloseWrite() error }).CloseWrite() // inspectClientHello took only such connections
	} else {
		_ = visitor.Close()
	}
	<-done
	return nil
}

// track counts an open connection; false once the edge stopped.
func (l *LocalHTTPS) track(conn net.Conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return false
	}
	l.open[conn] = struct{}{}
	return true
}

func (l *LocalHTTPS) untrack(conn net.Conn) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.open, conn)
}

// drain waits until the listener takes no more connections and the open ones ended, then or at ctx's end cuts what is left.
func (l *LocalHTTPS) drain(ctx context.Context, listenerDone <-chan struct{}) {
	if l == nil {
		return
	}
	defer l.stop()
	select {
	case <-listenerDone:
	case <-ctx.Done():
		return
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		l.mu.Lock()
		open := len(l.open)
		l.mu.Unlock()
		if open == 0 {
			return
		}
		select {
		case <-ctx.Done():
			slog.Warn("local https: connections still open at the end of the restart wait were cut", "reason", "drain_deadline", "open_connections", open)
			return
		case <-ticker.C:
		}
	}
}

// stop closes every open connection and refuses new ones.
func (l *LocalHTTPS) stop() {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopped = true
	for conn := range l.open {
		_ = conn.Close()
	}
}
