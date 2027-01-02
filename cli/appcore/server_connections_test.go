//go:build linux

package appcore

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"
)

// On another network the next request takes a new connection, also while the account wait keeps the old one in use.
func TestAnotherNetworkLeavesTheOldServerConnection(t *testing.T) {
	c := testCore(t)
	waiting, release := make(chan string, 1), make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/wait" {
			waiting <- r.RemoteAddr
			<-release
		}
		_, _ = io.WriteString(w, r.RemoteAddr)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	c.connections.open = func() *http.Transport { return server.Client().Transport.(*http.Transport).Clone() }
	c.connections.renew()
	get := func(path string) string {
		response, err := c.http.Get(server.URL + path)
		if err != nil {
			t.Error(err)
			return ""
		}
		defer response.Body.Close()
		body, _ := io.ReadAll(response.Body)
		return string(body)
	}
	c.NetworkChanged("192.0.2.1", "", "wlan0", 100)
	waited := make(chan struct{})
	go func() { defer close(waited); get("/wait") }()
	t.Cleanup(func() { close(release); <-waited })
	var old string
	select {
	case old = <-waiting:
	case <-time.After(10 * time.Second):
		t.Fatal("the wait did not arrive")
	}
	if got := get("/"); got != old {
		t.Fatalf("a request came from %s beside the wait from %s; want one shared connection", got, old)
	}
	c.NetworkChanged("192.0.2.1", "", "rmnet0", 200)
	if got := get("/"); got == old {
		t.Error("a request on the new network still uses the old network's connection")
	}
}

// The account wait in flight is on the old network, where no answer may come: it is sent again on the new one.
func TestAnotherNetworkSendsTheAccountWaitAgain(t *testing.T) {
	c, p, s, _ := eventsCore(t)
	c.NetworkChanged("192.0.2.1", "", "wlan0", 100)
	startEvents(c)
	learn(t, s, p)
	s.next(t)
	c.NetworkChanged("192.0.2.1", "", "rmnet0", 200)
	s.next(t)
}

// On screen a connection that died without a word is found by a ping. Off screen, where the VPN holds the account wait for
// hours, nothing is sent only to test the connection: it would keep the phone's mobile radio on.
func TestServerConnectionsAreCheckedOnlyOnScreen(t *testing.T) {
	c := testCore(t)
	checked := func() bool {
		health := c.connections.current.Load().HTTP2
		return health != nil && health.SendPingTimeout > 0 && health.PingTimeout > 0
	}
	if !checked() {
		t.Error("no health check on screen")
	}
	call(t, c, "app.foreground", `{"foreground":false}`)
	if checked() {
		t.Error("the connection is pinged off screen")
	}
	c.NetworkChanged("192.0.2.1", "", "rmnet0", 200)
	if checked() {
		t.Error("the connection is pinged off screen after a network change")
	}
	call(t, c, "app.foreground", `{"foreground":true}`)
	if !checked() {
		t.Error("no health check back on screen")
	}
}

func TestServerConnectionsSendNoTCPKeepalive(t *testing.T) {
	c := testCore(t)
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	dial := c.connections.current.Load().DialContext
	if dial == nil {
		t.Fatal("Go's own dialer is used, which sends a keepalive every 15 s")
	}
	conn, err := dial(t.Context(), "tcp", server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var on int
	if controlErr := raw.Control(func(fd uintptr) { on, err = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_KEEPALIVE) }); controlErr != nil || err != nil {
		t.Fatal(controlErr, err)
	}
	if on != 0 {
		t.Error("the connection sends TCP keepalives")
	}
}

// The server answers every wait in time, so one without an answer says that its connection is dead.
func TestAnUnansweredWaitLeavesItsConnection(t *testing.T) {
	before := waitRequestTimeout
	waitRequestTimeout = 50 * time.Millisecond
	t.Cleanup(func() { waitRequestTimeout = before })
	c, _, s, _ := eventsCore(t)
	old := c.connections.current.Load()
	events := startEvents(c)
	t.Cleanup(events.stop) // before the timeout is put back
	s.next(t)
	s.next(t)
	if c.connections.current.Load() == old {
		t.Error("the next wait goes into the connection that did not answer")
	}
}
