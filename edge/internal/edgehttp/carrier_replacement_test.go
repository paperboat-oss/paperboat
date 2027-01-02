package edgehttp

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/edge/internal/datacarrier"
	"github.com/paperboat-oss/paperboat/shared/connectorprotocol"
)

// silentCarrier is a connection whose machine is gone without a word: open at the edge, and nothing is ever answered.
func silentCarrier(t *testing.T, identity datacarrier.Identity) *datacarrier.Server {
	t.Helper()
	local, remote := net.Pipe()
	config := datacarrier.DefaultConfig()
	config.Identity = identity
	config.Authorize = datacarrier.AuthorizerFunc(func(context.Context, datacarrier.Identity, datacarrier.StreamOpen) error { return nil })
	server, err := datacarrier.NewServer(context.Background(), remote, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(); _ = local.Close() })
	return server
}

func pinnedIdentity() datacarrier.Identity {
	return replicaIdentity("host_pinned", "connector_pinned", "session_pinned", 3)
}

func attachPinned(t *testing.T, routes *DataCarrierRouteRegistry, servers ...*datacarrier.Server) {
	t.Helper()
	rule := replicaRule()
	for _, server := range servers {
		if err := routes.AttachReplica(server, "key", "thumb", replicaState(rule, 3, rule.AssignmentID, "region_01", time.Millisecond, 8)); err != nil {
			t.Fatal(err)
		}
	}
}

// The newest connection ends while an older one is dead but still open here: a web request waits for the machine to dial
// anew instead of hanging on the dead one.
func TestWebRequestWaitsForTheRedialWhenOnlyADeadConnectionIsLeft(t *testing.T) {
	identity := testEdgeLeaseIdentity(1, 1)
	dead := silentCarrier(t, identity)
	live, _ := testEdgeLeaseCarrierPair(t, identity)
	carriers, routes, rule := temporaryTunnel(t, live, "app.tunnels.example.test", "public")
	attach := func(server *datacarrier.Server) {
		if err := carriers.AttachReplica(server, "key", "thumb", replicaState(rule, 1, rule.AssignmentID, "region_01", time.Millisecond, 8)); err != nil {
			t.Fatal(err)
		}
	}
	attach(dead)
	transport, err := NewDataCarrierRouteTransport(DataCarrierRouteTransportConfig{Registry: carriers, ResponseHeaderTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := NewGatewayWithTransports(Config{TunnelBaseDomain: "tunnels.example.test", RuntimeBaseDomain: "runtime.example.test", MaxHeaderBytes: 4096, Routes: routes}, "127.0.0.1:1", transport)
	if err != nil {
		t.Fatal(err)
	}
	_ = live.Close()
	_ = carriers.Detach(live) // as its handler does
	answer := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "https://app.tunnels.example.test/", nil))
		answer <- response
	}()
	select {
	case got := <-answer:
		t.Fatalf("the request did not wait for the redial: %d", got.Code)
	case <-time.After(3 * carrierReattachPoll):
	}
	redialed, machine := testEdgeLeaseCarrierPair(t, identity)
	attach(redialed)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, _, err := machine.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("the waiting request did not reach the redialed connection: %v", err)
	}
	if _, err := http.ReadRequest(bufio.NewReader(stream)); err != nil {
		t.Fatal(err)
	}
	_, _ = io.WriteString(stream, carrierOK)
	_ = stream.Close()
	if got := <-answer; got.Code != http.StatusOK || got.Body.String() != "ok" {
		t.Fatalf("the waiting request got %d %q", got.Code, got.Body)
	}
	if serverDone(dead) {
		t.Fatal("the silent connection was closed: a stalled machine would lose its open streams")
	}
}

// Of three connections the newest ends and the next one is dead: the oldest, which answers, serves.
func TestTunnelSkipsTheDeadOneOfThreeConnections(t *testing.T) {
	routes, err := NewDataCarrierRouteRegistry(DataCarrierRouteRegistryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer routes.Close()
	oldest, _ := testEdgeLeaseCarrierPair(t, pinnedIdentity())
	dead := silentCarrier(t, pinnedIdentity())
	newest, _ := testEdgeLeaseCarrierPair(t, pinnedIdentity())
	attachPinned(t, routes, newest, dead, oldest)
	_ = newest.Close()
	_ = routes.Detach(newest)
	waitFor(t, "the oldest connection to serve", func() bool {
		entry, err := routes.entryFor(replicaRule(), "request_three")
		if err == nil && entry.server == dead {
			t.Fatal("the dead connection serves")
		}
		return err == nil && entry.server == oldest
	})
}

// The runtime route takes its other connections by when they connected, not by when they attached.
func TestLeaseRouteTakesItsConnectionsByAge(t *testing.T) {
	registry, err := NewRuntimeRouteRegistry(RuntimeRouteRegistryConfig{BaseDomain: "tunnels.example.test", ProcessEpoch: "edge_epoch_1"})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	servers := make([]*datacarrier.Server, maxStandbys+2) // oldest first
	for i := range servers {
		servers[i], _ = testEdgeLeaseCarrierPair(t, testEdgeLeaseIdentity(1, 1))
	}
	newest := len(servers) - 1
	route := failoverRoute(servers[newest], 7)
	attach := func(i int) {
		route.Server = servers[i]
		if err := registry.Attach(route); err != nil {
			t.Fatal(err)
		}
	}
	for i := newest; i >= 1; i-- {
		attach(i)
	}
	if got := registry.candidates(route.Hostname); len(got) != 2 || got[0].route.Server != servers[newest] || got[1].route.Server != servers[newest-1] {
		t.Fatal("a request is not retried on the next newest connection")
	}
	attach(0) // one too many: the oldest goes
	registry.mu.RLock()
	for _, standby := range registry.standby[route.RouteID] {
		if standby.route.Server == servers[0] {
			t.Error("the oldest connection was kept over the limit")
		}
	}
	if got := len(registry.standby[route.RouteID]); got != maxStandbys {
		t.Errorf("%d standbys, want %d", got, maxStandbys)
	}
	registry.mu.RUnlock()
	_ = servers[newest].Close()
	waitFor(t, "the next newest connection to serve", func() bool {
		got, ok := registry.Lookup(route.Hostname)
		return ok && got.Server != servers[newest]
	})
	if got, _ := registry.Lookup(route.Hostname); got.Server != servers[newest-1] {
		t.Fatal("an older connection serves than the next newest")
	}
}

// A session keeps the serving connection and maxStandbys others; one more closes the oldest, never the serving one.
func TestTunnelSessionClosesItsOldestConnectionOverTheLimit(t *testing.T) {
	routes, err := NewDataCarrierRouteRegistry(DataCarrierRouteRegistryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer routes.Close()
	servers := make([]*datacarrier.Server, maxStandbys+2) // oldest first
	for i := range servers {
		servers[i], _ = testEdgeLeaseCarrierPair(t, pinnedIdentity())
	}
	newest := servers[len(servers)-1]
	attachPinned(t, routes, newest)
	attachPinned(t, routes, servers[:maxStandbys]...) // the ninth connection is within the limit
	for i, server := range servers {
		if serverDone(server) {
			t.Fatalf("connection %d was closed within the limit", i)
		}
	}
	attachPinned(t, routes, servers[maxStandbys])
	for i, server := range servers {
		if serverDone(server) != (i == 0) {
			t.Errorf("connection %d: closed=%t", i, serverDone(server))
		}
	}
	if entry, err := routes.entryFor(replicaRule(), "request_limit"); err != nil || entry.server != newest {
		t.Fatalf("the newest connection does not serve (%v)", err)
	}
}

func TestPublicUDPStaysOnTheLiveConnection(t *testing.T) {
	n, port := newTCPNode(t, true, nil), freePublicPort(t)
	dead := silentCarrier(t, pinnedIdentity())
	udpHolder(t, n, port, echoAnswer)
	attachPinned(t, n.routes, dead)
	if err := n.p.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	c := udpClient(t, port)
	waitFor(t, "an answer next to the dead connection", func() bool { return ask(t, c, []byte("hello"), 200*time.Millisecond) != nil })
	_ = dead.Close()
	_ = n.routes.Detach(dead)
	waitFor(t, "an answer after the dead connection ended", func() bool { return ask(t, c, []byte("again"), 200*time.Millisecond) != nil })
}

func TestPublicTLSStaysOnTheLiveConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	routes, err := NewDataCarrierRouteRegistry(DataCarrierRouteRegistryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer routes.Close()
	dead := silentCarrier(t, pinnedIdentity())
	live, machine := testEdgeLeaseCarrierPair(t, pinnedIdentity())
	attachPinned(t, routes, live, dead)
	decision := publicTCPDecision(time.Now().UTC(), 443)
	decision.Binding.Protocol, decision.Binding.ListenerID = "tls", "listener_tls_443"
	authority := &tlsAuthorityFixture{}
	authority.set(decision)
	manager := newTestSharedTLSListener(t, listener, authority, routes, func(string) bool { return false }, "")
	defer manager.Close()
	visit := func(when string) {
		visitor, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer visitor.Close()
		go func() {
			_ = tls.Client(visitor, &tls.Config{ServerName: decision.Binding.Hostname, InsecureSkipVerify: true}).Handshake() // only its first message matters
		}()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		stream, open, err := machine.AcceptStream(ctx)
		if err != nil || open.RouteID != decision.Binding.RouteID {
			t.Errorf("%s: a TLS visitor did not reach the machine: %v", when, err)
			return
		}
		_ = stream.Close()
	}
	visit("while the edge still holds the dead connection")
	_ = dead.Close()
	_ = routes.Detach(dead)
	visit("after the dead connection ended")
}

// A visitor's open stream stays on the connection it began on when a newer one takes the tunnel over.
func TestOpenStreamSurvivesAReplacedConnection(t *testing.T) {
	retryOnPortInUse(t, 1, func(ports []uint16) error {
		n := newTCPNode(t, true, nil)
		older, olderMachine := testEdgeLeaseCarrierPair(t, pinnedIdentity())
		attachPinned(t, n.routes, older)
		decision := publicTCPDecision(time.Now().UTC(), ports[0])
		decision.Binding.Entry = "test"
		n.authority.set(decision)
		if err := n.reconcileOrClose(t.Context()); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		visit := func(machine *testCarrierClient) (net.Conn, *testCarrierStream) {
			visitor, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(ports[0]))))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = visitor.Close() })
			stream, _, err := machine.AcceptStream(ctx)
			if err != nil {
				t.Fatalf("the visitor did not reach the expected connection: %v", err)
			}
			if _, err := connectorprotocol.ReadIngressDecision(stream, time.Now().UTC()); err != nil {
				t.Fatal(err)
			}
			return visitor, stream
		}
		carries := func(when string, from io.Writer, to io.Reader) {
			t.Helper()
			if _, err := io.WriteString(from, when); err != nil {
				t.Fatalf("%s: %v", when, err)
			}
			got := make([]byte, len(when))
			if _, err := io.ReadFull(to, got); err != nil || string(got) != when {
				t.Fatalf("%s: %q %v", when, got, err)
			}
		}
		visitor, stream := visit(olderMachine)
		carries("before", visitor, stream)
		newer, newerMachine := testEdgeLeaseCarrierPair(t, pinnedIdentity())
		attachPinned(t, n.routes, newer)
		visit(newerMachine)
		carries("to the machine after", visitor, stream)
		carries("to the visitor after", stream, visitor)
		return nil
	})
}

// Connections attach, renew, detach and end while requests look them up and open streams: the newest serves throughout.
// The race detector also watches a request read the state a renewal writes.
func TestTunnelConnectionsChangeInParallel(t *testing.T) {
	routes, err := NewDataCarrierRouteRegistry(DataCarrierRouteRegistryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer routes.Close()
	rule := replicaRule()
	rule.AccessMode = "public"
	state := replicaState(rule, 3, rule.AssignmentID, "region_01", time.Millisecond, 8)
	older := make([]*datacarrier.Server, 6)
	for i := range older {
		older[i], _ = testEdgeLeaseCarrierPair(t, pinnedIdentity())
	}
	newest, machine := testEdgeLeaseCarrierPair(t, pinnedIdentity())
	attachPinned(t, routes, newest)
	finished := make(chan struct{})
	go func() {
		for {
			stream, _, err := machine.AcceptStream(context.Background())
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, stream) // closing at once could reset the edge's write of the stream's first line
			_ = stream.Close()
			finished <- struct{}{}
		}
	}()
	const rounds = 100
	var work sync.WaitGroup
	for _, server := range older {
		work.Go(func() {
			for range rounds {
				if err := routes.AttachReplica(server, "key", "thumb", state); err != nil {
					t.Errorf("attach: %v", err)
				}
				_ = routes.UpdateReplicaState(server, state)
				_ = routes.Detach(server)
			}
			_ = routes.AttachReplica(server, "key", "thumb", state)
			_ = server.Close()
		})
	}
	work.Go(func() {
		for range rounds {
			if err := routes.UpdateReplicaState(newest, state); err != nil {
				t.Errorf("renew: %v", err)
			}
		}
	})
	work.Go(func() {
		for range rounds {
			if entry, err := routes.entryFor(rule, "request_lookup"); err != nil || entry.server != newest {
				t.Errorf("the newest connection does not serve (%v)", err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			stream, _, err := routes.openWithTimeout(ctx, ctx, rule, "request_open", "", nil)
			if err != nil {
				t.Errorf("open: %v", err)
			} else {
				_ = stream.Close()
				select {
				case <-finished:
				case <-ctx.Done():
					t.Error("the machine did not see the stream end")
				}
			}
			cancel()
		}
	})
	work.Wait()
	waitFor(t, "the ended connections to leave", func() bool {
		routes.mu.RLock()
		defer routes.mu.RUnlock()
		return len(routes.carriers[carrierRouteIdentityKey(pinnedIdentity())]) == 1
	})
}
