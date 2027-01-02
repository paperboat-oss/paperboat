//go:build linux

package appcore

import (
	"io"
	"net/http"
	"net/http/httptest"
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

// A connection that died without a word is found out as on every other client (shared/httptransport tests how).
func TestServerConnectionsAreHealthChecked(t *testing.T) {
	health := testCore(t).connections.open().HTTP2
	if health == nil || health.SendPingTimeout <= 0 || health.PingTimeout <= 0 {
		t.Fatalf("HTTP/2 health check = %+v, want one", health)
	}
}
