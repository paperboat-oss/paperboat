//go:build linux

package appcore

import (
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paperboat-oss/paperboat/shared/httptransport"
)

// serverConnections carries every request to the server. Requests share one HTTP/2 connection, which the account wait
// keeps in use, so closing the idle ones never leaves it: renew does.
type serverConnections struct {
	open    func() *http.Transport
	mu      sync.Mutex // one renewal at a time: the last one opens for what holds now
	current atomic.Pointer[http.Transport]
}

func newServerConnections(open func() *http.Transport) *serverConnections {
	s := &serverConnections{open: open}
	s.current.Store(open())
	return s
}

func (s *serverConnections) RoundTrip(request *http.Request) (*http.Response, error) {
	return s.current.Load().RoundTrip(request)
}

// renew gives the next requests new connections; those in flight end on the old ones.
func (s *serverConnections) renew() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current.Swap(s.open()).CloseIdleConnections()
}

// openConnections is a transport to the server for where the app is now. On screen, a connection that died silently is
// found by a ping within seconds. Off screen nothing is sent only to keep or test a connection, TCP's own keepalive
// included: every 15 s, it would keep the phone's mobile radio on for as long as the VPN is on. There the account wait
// finds a dead one, by the answer that does not come (accountEvents.run).
func (c *Core) openConnections() *http.Transport {
	t := &http.Transport{TLSClientConfig: c.tls.Clone(), Proxy: http.ProxyFromEnvironment, ForceAttemptHTTP2: true, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 15 * time.Second,
		DialContext: (&net.Dialer{KeepAlive: -1}).DialContext}
	if !c.background.Load() {
		health := httptransport.DevelopmentConfig()
		t.HTTP2 = &http.HTTP2Config{SendPingTimeout: health.HealthCheckInterval, PingTimeout: health.HealthCheckTimeout}
	}
	return t
}
