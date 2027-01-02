//go:build linux

package appcore

import (
	"net/http"
	"sync/atomic"
)

// serverConnections carries every request to the server. Requests share one HTTP/2 connection, which the account wait
// keeps in use, so closing the idle ones never leaves it: renew does.
type serverConnections struct {
	open    func() *http.Transport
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
func (s *serverConnections) renew() { s.current.Swap(s.open()).CloseIdleConnections() }
