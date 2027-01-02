//go:build linux || darwin

package machineguard

import (
	"context"
	"os/user"
	"testing"
	"time"
)

// pacDaemon is a daemon's connection to g with userPAC registered. lose ends it and returns once the guard has noticed.
func pacDaemon(t *testing.T, g *guardServer) (client *Client, lose func()) {
	t.Helper()
	near, far := unixPair(t)
	server := &unixControlConn{far}
	g.mu.Lock()
	g.connections[server] = ""
	g.mu.Unlock()
	served := make(chan struct{})
	g.wg.Add(1)
	go func() { defer close(served); g.serveConnection(context.Background(), server) }()
	client = &Client{conn: near}
	if err := client.SetLeasePAC(t.Context(), userPAC); err != nil {
		t.Fatal(err)
	}
	return client, func() { _ = client.Close(); <-served }
}

func pacGuard(t *testing.T) *guardServer {
	t.Helper()
	me, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	return &guardServer{cfg: Config{StateDir: t.TempDir(), LoginUser: func() string { return me.Username }}, names: map[controlConn]map[string]string{},
		connections: map[controlConn]string{}, failures: make(chan error, 1), pacChanged: make(chan struct{}, 1)}
}

func announcedWithin(g *guardServer, wait time.Duration) bool {
	select {
	case <-g.pacChanged:
		return true
	case <-time.After(wait):
		return false
	}
}

// Another user of the computer can take the proxy's port of a daemon that is gone: open browsers must leave it at once.
func TestOpenBrowsersAreToldThatTheDaemonIsGone(t *testing.T) {
	g := pacGuard(t)
	_, lose := pacDaemon(t, g)
	if !announcedWithin(g, time.Second) {
		t.Fatal("the first PAC was not announced")
	}
	lose()
	if !announcedWithin(g, time.Second) {
		t.Fatal("open browsers keep the port of the daemon that is gone")
	}
}

// An update: the daemon hands over, and the next one registers the same PAC a moment later. Browsers are never told of the time
// between, and are told after it if no daemon came.
func TestAnUpdateDoesNotTurnBrowsersAway(t *testing.T) {
	wait := pacHandoverWait
	pacHandoverWait = 500 * time.Millisecond
	t.Cleanup(func() { pacHandoverWait = wait })
	g := pacGuard(t)
	handOver := func(client *Client, lose func()) {
		t.Helper()
		if !announcedWithin(g, time.Second) {
			t.Fatal("the registered PAC was not announced")
		}
		if err := client.HandOverLeasePAC(t.Context()); err != nil {
			t.Fatal(err)
		}
		lose()
		if announcedWithin(g, 100*time.Millisecond) {
			t.Fatal("an update turns open browsers away")
		}
	}
	handOver(pacDaemon(t, g))
	client, lose := pacDaemon(t, g) // what a browser opened in between was served is out of date: one announcement
	if !announcedWithin(g, time.Second) {
		t.Fatal("the next daemon's PAC was not announced")
	}
	if announcedWithin(g, 2*pacHandoverWait) {
		t.Fatal("browsers were told again although the next daemon is there")
	}
	g.tellBrowsers()
	handOver(client, lose)
	if !announcedWithin(g, 10*pacHandoverWait) {
		t.Fatal("no daemon came and open browsers keep the port")
	}
}

// A daemon notices on a connection of its own that the guard ends.
func TestWaitClosedEndsWithTheGuardOrTheCaller(t *testing.T) {
	for _, name := range []string{"guard", "caller"} {
		near, far := unixPair(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); (&Client{conn: near}).WaitClosed(ctx) }()
		select {
		case <-done:
			t.Fatalf("%s: returned while the guard is there", name)
		case <-time.After(100 * time.Millisecond):
		}
		if name == "guard" {
			_ = far.Close()
		} else {
			cancel()
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: still waiting", name)
		}
	}
}
