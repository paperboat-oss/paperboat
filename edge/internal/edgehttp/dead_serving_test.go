package edgehttp

import (
	"bufio"
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/edge/internal/control"
	"github.com/paperboat-oss/paperboat/edge/internal/datacarrier"
	"github.com/paperboat-oss/paperboat/edge/internal/route"
	"github.com/paperboat-oss/paperboat/shared/connectorprotocol"
	"github.com/paperboat-oss/paperboat/shared/nodemesh"
	"github.com/paperboat-oss/paperboat/shared/udpflow"
)

// mortalLink is a machine's end of its connection, which can die without a word or stall for a while.
type mortalLink struct {
	net.Conn
	dead  atomic.Bool
	stall sync.RWMutex // held: nothing passes, and nothing is lost
}

func (l *mortalLink) Read(p []byte) (int, error) {
	for {
		n, err := l.Conn.Read(p)
		l.stall.RLock()
		dead := l.dead.Load()
		l.stall.RUnlock()
		if err != nil || !dead {
			return n, err
		}
	}
}

func (l *mortalLink) Write(p []byte) (int, error) {
	l.stall.RLock()
	defer l.stall.RUnlock()
	if l.dead.Load() {
		return len(p), nil
	}
	return l.Conn.Write(p)
}

func mortalMachine(t *testing.T, identity datacarrier.Identity) (*datacarrier.Server, *testCarrierClient, *mortalLink) {
	t.Helper()
	near, far := net.Pipe()
	link := &mortalLink{Conn: near}
	config := datacarrier.DefaultConfig()
	config.Identity = identity
	config.Authorize = datacarrier.AuthorizerFunc(func(context.Context, datacarrier.Identity, datacarrier.StreamOpen) error { return nil })
	server, err := datacarrier.NewServer(context.Background(), far, config)
	if err != nil {
		t.Fatal(err)
	}
	machine, err := newTestCarrierClient(context.Background(), link, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = machine.Close(); _ = server.Close() })
	return server, machine, link
}

// unansweredVisitor sends one visitor to server and returns once a live machine would have answered long ago.
func unansweredVisitor(t *testing.T, server *datacarrier.Server) {
	t.Helper()
	id := server.Identity()
	if _, err := server.OpenStream(t.Context(), connectorprotocol.StreamOpen{Protocol: connectorprotocol.ProtocolName, Version: connectorprotocol.ProtocolVersion, AccountID: id.AccountID, TunnelID: id.TunnelID, ConnectorID: id.ConnectorID, SessionID: id.SessionID, ProcessGeneration: id.ProcessGeneration, Generation: id.Generation, RouteID: "route_replica", RequestID: "request_unanswered", Kind: "http"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond)
}

// deadMachine is a connection whose machine is gone without a word, as a first visitor has just found.
func deadMachine(t *testing.T, identity datacarrier.Identity) *datacarrier.Server {
	t.Helper()
	server, _, link := mortalMachine(t, identity)
	link.dead.Store(true)
	unansweredVisitor(t, server)
	return server
}

func otherIdentity() datacarrier.Identity {
	return replicaIdentity("host_other", "connector_other", "session_other", 3)
}

func publicReplicaRule() route.RouteRule {
	rule := replicaRule()
	rule.AccessMode = "public"
	return rule
}

func attachReplica(t *testing.T, routes *DataCarrierRouteRegistry, server *datacarrier.Server, latency time.Duration) {
	t.Helper()
	rule := publicReplicaRule()
	if err := routes.AttachReplica(server, "key", "thumb", replicaState(rule, 3, rule.AssignmentID, "region_01", latency, 8)); err != nil {
		t.Fatal(err)
	}
}

func newTunnelRoutes(t *testing.T) *DataCarrierRouteRegistry {
	t.Helper()
	routes, err := NewDataCarrierRouteRegistry(DataCarrierRouteRegistryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = routes.Close() })
	return routes
}

// webVisitor opens a web visitor's stream and returns the connection it went to.
func webVisitor(ctx context.Context, routes *DataCarrierRouteRegistry) (*datacarrier.Server, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stream, entry, err := routes.openWithTimeout(ctx, context.Background(), publicReplicaRule(), "request_visitor", "", nil)
	if err != nil {
		return nil, err
	}
	_ = stream.Close()
	return entry.server, nil
}

// A tunnel on two machines, the nearer one dead: its visitors go to the other one.
func TestWebVisitorsLeaveTheDeadMachine(t *testing.T) {
	t.Parallel()
	routes := newTunnelRoutes(t)
	dead := deadMachine(t, pinnedIdentity())
	live, _ := testEdgeLeaseCarrierPair(t, otherIdentity())
	attachReplica(t, routes, dead, time.Millisecond)
	attachReplica(t, routes, live, time.Second)
	for range 3 {
		if got, err := webVisitor(t.Context(), routes); err != nil || got != live {
			t.Fatalf("a visitor went to the dead machine (%v)", err)
		}
	}
	if serverDone(dead) {
		t.Fatal("the silent connection was closed: a stalled machine would lose its open streams")
	}
}

// The newest connection of a machine is dead and an older one lives: the older one serves.
func TestWebVisitorsGoToTheLiveOlderConnection(t *testing.T) {
	t.Parallel()
	routes := newTunnelRoutes(t)
	live, _ := testEdgeLeaseCarrierPair(t, pinnedIdentity())
	dead := deadMachine(t, pinnedIdentity())
	attachReplica(t, routes, live, time.Millisecond)
	attachReplica(t, routes, dead, time.Millisecond)
	if got, err := webVisitor(t.Context(), routes); err != nil || got != live {
		t.Fatalf("a visitor did not reach the live older connection (%v)", err)
	}
}

// waitsForTheRedial runs visit against a dead connection and then attaches the machine's new one, which visit has to reach.
func waitsForTheRedial(t *testing.T, routes *DataCarrierRouteRegistry, visit func() error) *testCarrierClient {
	t.Helper()
	visited := make(chan error, 1)
	go func() { visited <- visit() }()
	select {
	case err := <-visited:
		t.Fatalf("the visitor did not wait for the redial: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	redialed, machine := testEdgeLeaseCarrierPair(t, pinnedIdentity())
	attachReplica(t, routes, redialed, time.Millisecond)
	if err := <-visited; err != nil {
		t.Fatalf("the waiting visitor: %v", err)
	}
	return machine
}

func TestWebVisitorWaitsForTheRedialOfADeadConnection(t *testing.T) {
	t.Parallel()
	routes := newTunnelRoutes(t)
	dead := deadMachine(t, pinnedIdentity())
	attachReplica(t, routes, dead, time.Millisecond)
	waitsForTheRedial(t, routes, func() error { _, err := webVisitor(t.Context(), routes); return err })
}

func TestInspectorWaitsForTheRedialOfADeadConnection(t *testing.T) {
	t.Parallel()
	routes, rule, identity := newTunnelRoutes(t), replicaRule(), pinnedIdentity()
	attachReplica(t, routes, deadMachine(t, identity), time.Millisecond)
	waitsForTheRedial(t, routes, func() error {
		stream, err := routes.openInspectorStream(t.Context(), control.InspectorCarrier{AccountID: identity.AccountID, MachineID: identity.HostID, TunnelID: identity.TunnelID, ConnectorID: identity.ConnectorID, SessionID: identity.SessionID, ProcessGeneration: identity.ProcessGeneration, Generation: identity.Generation,
			RouteID: rule.RouteID, AssignmentID: rule.AssignmentID, AssignmentGeneration: rule.AssignmentGeneration, RouteGeneration: rule.RouteGeneration, ConfigContentHash: rule.ConfigContentHash}, "request_inspect")
		if err == nil {
			_ = stream.Close()
		}
		return err
	})
}

// A machine that stalls for some seconds and comes back keeps its open streams, and serves the visitor who waited.
func TestStalledMachineKeepsItsStreamsAndServesTheWaitingVisitor(t *testing.T) {
	t.Parallel()
	routes := newTunnelRoutes(t)
	server, machine, link := mortalMachine(t, pinnedIdentity())
	attachReplica(t, routes, server, time.Millisecond)
	open, _, err := routes.openWithTimeout(t.Context(), t.Context(), publicReplicaRule(), "request_open", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	held, _, err := machine.AcceptStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	link.stall.Lock()
	unansweredVisitor(t, server)
	visited := make(chan error, 1)
	go func() {
		got, err := webVisitor(t.Context(), routes)
		if err == nil && got != server {
			err = ErrDataCarrierRouteUnavailable
		}
		visited <- err
	}()
	time.Sleep(time.Second)
	link.stall.Unlock()
	if err := <-visited; err != nil {
		t.Fatalf("the visitor who waited out the stall: %v", err)
	}
	if _, err := io.WriteString(open, "after"); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 5)
	if _, err := io.ReadFull(held, got); err != nil || string(got) != "after" {
		t.Fatalf("the stream that was open over the stall: %q %v", got, err)
	}
}

func decisionFor(d connectorprotocol.IngressDecision, identity datacarrier.Identity, assignment uint64) connectorprotocol.IngressDecision {
	d.Binding.HostID, d.ConnectorID, d.SessionID, d.AssignmentGeneration = identity.HostID, identity.ConnectorID, identity.SessionID, assignment
	return d
}

func visitTCP(t *testing.T, port uint16) {
	t.Helper()
	visitor, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = visitor.Close() })
}

// tcpTunnel listens on a public port of a tunnel whose newest assignment is on a dead connection.
func tcpTunnel(t *testing.T, prepare func(n *tcpNode, port uint16, dead connectorprotocol.IngressDecision)) (*tcpNode, uint16) {
	t.Helper()
	dead := deadMachine(t, pinnedIdentity())
	var n *tcpNode
	var port uint16
	retryOnPortInUse(t, 1, func(ports []uint16) error {
		n, port = newTCPNode(t, true, nil), ports[0]
		attachReplica(t, n.routes, dead, time.Millisecond)
		prepare(n, port, decisionFor(publicTCPDecision(time.Now().UTC(), port), pinnedIdentity(), 2))
		return n.reconcileOrClose(t.Context())
	})
	return n, port
}

func TestPublicTCPVisitorsLeaveTheDeadMachine(t *testing.T) {
	t.Parallel()
	live, machine := testEdgeLeaseCarrierPair(t, otherIdentity())
	_, port := tcpTunnel(t, func(n *tcpNode, _ uint16, dead connectorprotocol.IngressDecision) {
		attachReplica(t, n.routes, live, time.Millisecond)
		n.authority.set(dead, decisionFor(dead, otherIdentity(), 1))
	})
	visitTCP(t, port)
	readStreamOpen(t, machine)
}

func TestPublicTCPVisitorWaitsForTheRedialOfADeadConnection(t *testing.T) {
	t.Parallel()
	n, port := tcpTunnel(t, func(n *tcpNode, _ uint16, dead connectorprotocol.IngressDecision) { n.authority.set(dead) })
	visitTCP(t, port)
	time.Sleep(300 * time.Millisecond)
	redialed, machine := testEdgeLeaseCarrierPair(t, pinnedIdentity())
	attachReplica(t, n.routes, redialed, time.Millisecond)
	readStreamOpen(t, machine)
}

// The machine's connection here is dead and another edge holds the port too: the visitor goes there.
func TestPublicTCPVisitorOfADeadConnectionGoesToTheOtherEdge(t *testing.T) {
	t.Parallel()
	next := newTCPNode(t, false, nil)
	var machine *testCarrierClient
	tunnel := func(n *tcpNode, port uint16, dead connectorprotocol.IngressDecision) {
		n.authority.set(dead)
		machine, _ = tcpHolder(t, next, port)
		n.p.SetForwarding(ForwardHooks{Forwarder: &directory{t: t, holders: map[string][]*tcpNode{nodemesh.TCPKey(testPort(port)): {next}}}})
	}
	_, port := tcpTunnel(t, tunnel)
	visitTCP(t, port)
	readStreamOpen(t, machine)
}

// serveUDPAs is a machine whose UDP service answers every packet with name.
func serveUDPAs(machine *testCarrierClient, name string) {
	for {
		stream, open, err := machine.AcceptStream(context.Background())
		if err != nil {
			return
		}
		var mu sync.Mutex
		var channel *udpflow.Channel
		mu.Lock()
		channel, err = udpflow.Accept(stream, nil, udpflow.IDOf(open.RequestID), func(client netip.AddrPort, _ []byte) {
			mu.Lock()
			defer mu.Unlock()
			channel.Send(client, []byte(name))
		}, nil)
		mu.Unlock()
		if err != nil {
			return
		}
	}
}

// The machine that serves a UDP tunnel dies while clients send: another machine of the tunnel takes over.
func TestPublicUDPLeavesTheMachineThatDies(t *testing.T) {
	t.Parallel()
	n, port := newTCPNode(t, true, nil), freePublicPort(t)
	first, firstMachine, link := mortalMachine(t, pinnedIdentity())
	second, secondMachine := testEdgeLeaseCarrierPair(t, otherIdentity())
	attachReplica(t, n.routes, first, time.Millisecond)
	attachReplica(t, n.routes, second, time.Millisecond)
	go serveUDPAs(firstMachine, "first")
	go serveUDPAs(secondMachine, "second")
	decide := func() { // a decision lives for seconds, and the server renews it
		n.authority.set(decisionFor(udpDecision(port), pinnedIdentity(), 2), decisionFor(udpDecision(port), otherIdentity(), 1))
	}
	decide()
	if err := n.p.reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	c := udpClient(t, port)
	waitFor(t, "the first machine's answer", func() bool { return string(ask(t, c, []byte("hello"), 200*time.Millisecond)) == "first" })
	link.dead.Store(true)
	died := time.Now()
	for string(ask(t, c, []byte("again"), 200*time.Millisecond)) != "second" {
		decide()
		if time.Since(died) > 20*time.Second {
			t.Fatal("the clients of the dead machine were not taken to the other one")
		}
	}
	t.Logf("taken over after %s", time.Since(died).Round(100*time.Millisecond))
}

// The newest connection of a machine's own route is dead and an older one lives: requests go to the older one.
func TestRuntimeRequestsGoToTheLiveOlderConnection(t *testing.T) {
	t.Parallel()
	e := newRuntimeEdge(t)
	live, _ := namedMachine(t, "live")
	dead := deadMachine(t, e.route.Identity)
	e.attach(t, live)
	e.attach(t, dead)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if got, err := e.get(ctx); err != nil || got != "live" {
		t.Fatalf("the request got %q %v", got, err)
	}
}

func TestRuntimeRequestWaitsForTheRedialOfADeadConnection(t *testing.T) {
	t.Parallel()
	e := newRuntimeEdge(t)
	e.attach(t, deadMachine(t, e.route.Identity))
	redialed, _ := namedMachine(t, "redialed")
	time.AfterFunc(300*time.Millisecond, func() {
		route := e.route
		route.Server = redialed
		_ = e.registry.Attach(route)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if got, err := e.get(ctx); err != nil || got != "redialed" {
		t.Fatalf("the request got %q %v", got, err)
	}
}

// A POST that waits while the connections are asked reaches one machine, once.
func TestWaitingPostIsSentOnce(t *testing.T) {
	t.Parallel()
	routes := newTunnelRoutes(t)
	stalled, stalledMachine, link := mortalMachine(t, pinnedIdentity())
	link.stall.Lock()
	unansweredVisitor(t, stalled)
	live, machine := testEdgeLeaseCarrierPair(t, otherIdentity())
	attachReplica(t, routes, stalled, time.Millisecond)
	attachReplica(t, routes, live, time.Second)
	var posts atomic.Int64
	for _, end := range []*testCarrierClient{stalledMachine, machine} {
		go func() {
			for {
				stream, _, err := end.AcceptStream(context.Background())
				if err != nil {
					return
				}
				go func() {
					if _, err := http.ReadRequest(bufio.NewReader(stream)); err == nil {
						posts.Add(1)
						_, _ = io.WriteString(stream, carrierOK)
					}
					_ = stream.Close()
				}()
			}
		}()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, entry, err := routes.openWithTimeout(ctx, ctx, publicReplicaRule(), "request_post", "", nil)
	if err != nil || entry.server != live {
		link.stall.Unlock()
		t.Fatalf("the POST did not go to the machine that answers (%v)", err)
	}
	if _, err := io.WriteString(stream, "POST / HTTP/1.1\r\nHost: app.example.test\r\nContent-Length: 0\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(stream), nil)
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("the POST: %v", err)
	}
	link.stall.Unlock()
	time.Sleep(200 * time.Millisecond)
	if got := posts.Load(); got != 1 {
		t.Fatalf("the POST was sent %d times", got)
	}
}

// The newest connection is only slow to answer and an older one answers at once: the newest still gets the visitor. The older
// one can belong to the worker that pb update replaced.
func TestASlowAnswerDoesNotGiveTheVisitorToAnOlderConnection(t *testing.T) {
	t.Parallel()
	slow := func(t *testing.T, server *datacarrier.Server, link *mortalLink) {
		link.stall.Lock()
		unansweredVisitor(t, server)
		time.AfterFunc(300*time.Millisecond, link.stall.Unlock)
	}
	t.Run("tunnel", func(t *testing.T) {
		t.Parallel()
		routes := newTunnelRoutes(t)
		older, _ := testEdgeLeaseCarrierPair(t, pinnedIdentity())
		newest, _, link := mortalMachine(t, pinnedIdentity())
		attachReplica(t, routes, older, time.Millisecond)
		attachReplica(t, routes, newest, time.Millisecond)
		slow(t, newest, link)
		if got, err := webVisitor(t.Context(), routes); err != nil || got != newest {
			t.Fatalf("the visitor went to the older connection (%v)", err)
		}
	})
	t.Run("runtime", func(t *testing.T) {
		t.Parallel()
		e := newRuntimeEdge(t)
		older, _ := namedMachine(t, "older")
		newest, machine, link := mortalMachine(t, e.route.Identity)
		go answerStreams(machine, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "newest") })
		e.attach(t, older)
		e.attach(t, newest)
		slow(t, newest, link)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if got, err := e.get(ctx); err != nil || got != "newest" {
			t.Fatalf("the request got %q %v", got, err)
		}
	})
}

// The serving connection ends, and the next newest is dead: nothing vouches for that one, so the older one that answers gets
// the request at once and does not wait until the dead one had its time.
func TestRuntimeOlderConnectionServesAtOnceAfterTheServingOneEnded(t *testing.T) {
	t.Parallel()
	e := newRuntimeEdge(t)
	older, _ := namedMachine(t, "older")
	dead, _, link := mortalMachine(t, e.route.Identity)
	link.dead.Store(true)
	newest, _ := namedMachine(t, "newest")
	for _, server := range []*datacarrier.Server{older, dead, newest} {
		e.attach(t, server)
	}
	_ = newest.Close()
	<-newest.Done()
	began := time.Now()
	got, err := e.get(t.Context())
	if took := time.Since(began); err != nil || got != "older" || took >= datacarrier.AnswerWait {
		t.Fatalf("the request got %q %v after %s", got, err, took)
	}
}

// What sends new visitors to another edge: the machine was asked and answers on no connection here. A live one, however quiet,
// and one that dials anew meanwhile do not; a question that may not wait is only asked.
func TestNameIsSilentOnlyWhenItsMachineDoesNotAnswerHere(t *testing.T) {
	t.Parallel()
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	tunnel := func(t *testing.T, server *datacarrier.Server) (func(context.Context) bool, func(*datacarrier.Server)) {
		carriers, routes, rule := temporaryTunnel(t, server, "app.tunnels.example.test", "public")
		return func(ctx context.Context) bool { return carriers.Silent(ctx, rule.Hostname, routes) }, func(redialed *datacarrier.Server) {
			if err := carriers.AttachReplica(redialed, "key", "thumb", replicaState(rule, 1, rule.AssignmentID, "region_01", time.Millisecond, 8)); err != nil {
				t.Error(err)
			}
		}
	}
	runtime := func(t *testing.T, server *datacarrier.Server) (func(context.Context) bool, func(*datacarrier.Server)) {
		e := newRuntimeEdge(t)
		e.attach(t, server)
		return func(ctx context.Context) bool { return e.registry.Silent(ctx, e.route.Hostname) }, func(redialed *datacarrier.Server) { e.attach(t, redialed) }
	}
	for name, start := range map[string]func(*testing.T, *datacarrier.Server) (func(context.Context) bool, func(*datacarrier.Server)){"tunnel": tunnel, "runtime": runtime} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			live, _ := testEdgeLeaseCarrierPair(t, testEdgeLeaseIdentity(1, 1))
			if silent, _ := start(t, live); silent(t.Context()) {
				t.Error("a live machine is silent")
			}
			silent, _ := start(t, deadMachine(t, testEdgeLeaseIdentity(1, 1)))
			if silent(ended) {
				t.Error("silent before the machine had time to answer")
			}
			if !silent(t.Context()) || !silent(ended) {
				t.Error("a dead machine is not silent")
			}
			silent, redial := start(t, deadMachine(t, testEdgeLeaseIdentity(1, 1)))
			time.AfterFunc(200*time.Millisecond, func() {
				redialed, _ := testEdgeLeaseCarrierPair(t, testEdgeLeaseIdentity(1, 1))
				redial(redialed)
			})
			if silent(t.Context()) {
				t.Error("a machine that dialed anew is silent")
			}
		})
	}
}

// A TLS visitor of a name whose machine does not answer here goes to another edge that holds the name, and stays without one.
func TestSharedTLSVisitorOfASilentNameGoesToAnotherEdge(t *testing.T) {
	for name, held := range map[string]bool{"held elsewhere": true, "held only here": false} {
		t.Run(name, func(t *testing.T) {
			raw, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			here := func(string) bool { return true }
			shared := newSharedTLSListener(raw, &takedownAuthority{}, newTunnelRoutes(t), here, "", here, nil)
			defer shared.Close()
			shared.silent = func(context.Context, string) bool { return true }
			dir := &startingDir{seed: make(chan struct{})}
			close(dir.seed)
			dir.holds.Store(held)
			shared.SetForwarding(ForwardHooks{Forwarder: dir})
			go func() {
				visitor, err := tls.Dial("tcp", raw.Addr().String(), &tls.Config{ServerName: "app.example.test", InsecureSkipVerify: true})
				if err == nil {
					_ = visitor.Close()
				}
			}()
			if held {
				waitFor(t, "the visitor to be passed on", func() bool { return dir.forwarded.Load() == 1 })
				return
			}
			visitor, err := shared.Accept()
			if err != nil || dir.forwarded.Load() != 0 {
				t.Fatalf("the visitor was not served here: %v", err)
			}
			_ = visitor.Close()
		})
	}
}

// A machine's own route whose machine is out of reach answers 503 after one wait, however the wait ends. A 404 would say that
// what was asked for does not exist: the server reads it as "the file is gone from the machine's Inbox".
func TestRequestToAnUnreachableMachineIsNotNotFound(t *testing.T) {
	t.Parallel()
	attached := func(ends time.Duration) func(*testing.T, *runtimeEdge) {
		return func(t *testing.T, e *runtimeEdge) {
			dead := deadMachine(t, e.route.Identity)
			e.attach(t, dead)
			if ends != 0 {
				time.AfterFunc(ends, func() { _ = dead.Close() })
			}
		}
	}
	// lose attaches a connection that ends, redial one that stays.
	lose := func(t *testing.T, e *runtimeEdge) {
		only, _ := namedMachine(t, "only")
		e.attach(t, only)
		_ = only.Close()
		waitFor(t, "the ended connection to leave", func() bool { _, ok := e.registry.Lookup(e.route.Hostname); return !ok })
	}
	redial := func(t *testing.T, e *runtimeEdge) *datacarrier.Server {
		live, _ := namedMachine(t, "live")
		e.attach(t, live)
		return live
	}
	withdraw := func(t *testing.T, e *runtimeEdge, servers ...*datacarrier.Server) {
		for _, server := range servers {
			if err := e.detach(server); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, test := range map[string]struct {
		prepare func(*testing.T, *runtimeEdge)
		want    int
		atMost  time.Duration
	}{
		"dead connection": {attached(0), http.StatusServiceUnavailable, carrierReattachWait + 3*time.Second},
		"dead connection that ends during the wait": {attached(300 * time.Millisecond), http.StatusServiceUnavailable, carrierReattachWait + 3*time.Second},
		"connection that just ended":                {lose, http.StatusServiceUnavailable, carrierReattachWait + 3*time.Second},
		"connection that ended and is not taken off yet": {func(t *testing.T, e *runtimeEdge) {
			ended, _ := namedMachine(t, "ended")
			_ = ended.Close()
			entry := &runtimeRouteEntry{route: e.route, host: e.route.Hostname, done: make(chan struct{})}
			entry.route.Server = ended
			e.registry.byRoute[e.route.RouteID], e.registry.byHost[entry.host] = entry, entry
		}, http.StatusServiceUnavailable, carrierReattachWait + 3*time.Second},
		"connection lost again after the redial": {func(t *testing.T, e *runtimeEdge) {
			lose(t, e)
			lose(t, e)
		}, http.StatusServiceUnavailable, carrierReattachWait + 3*time.Second},
		"withdrawn route": {func(t *testing.T, e *runtimeEdge) { withdraw(t, e, redial(t, e)) }, http.StatusNotFound, carrierReattachWait / 2},
		"route withdrawn after a redial": {func(t *testing.T, e *runtimeEdge) {
			lose(t, e)
			withdraw(t, e, redial(t, e))
		}, http.StatusNotFound, carrierReattachWait / 2},
		"route gone from the server's list after a redial": {func(t *testing.T, e *runtimeEdge) {
			lose(t, e)
			redial(t, e)
			if err := e.registry.Detach(e.route.RouteID, e.route.Identity, e.route.Revision); err != nil {
				t.Fatal(err)
			}
		}, http.StatusNotFound, carrierReattachWait / 2},
		"route withdrawn from two connections after a redial": {func(t *testing.T, e *runtimeEdge) {
			lose(t, e)
			older, newer := redial(t, e), redial(t, e)
			withdraw(t, e, newer, older)
		}, http.StatusNotFound, carrierReattachWait / 2},
		"name that never was here": {func(*testing.T, *runtimeEdge) {}, http.StatusNotFound, carrierReattachWait / 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newRuntimeEdge(t)
			policy, err := New(Config{TunnelBaseDomain: "tunnels.example.test", RuntimeBaseDomain: "runtime.example.test", MaxHeaderBytes: 4096,
				Routes: NewRuntimeRouteMatcher(e.registry), RouteGrace: func() time.Duration { return 0 }, RuntimeCarrierTransport: e.transport}, http.NotFoundHandler())
			if err != nil {
				t.Fatal(err)
			}
			test.prepare(t, e)
			request := httptest.NewRequest(http.MethodGet, "https://"+e.route.Hostname+"/v1/inbox/file_1", nil)
			recorder, began := httptest.NewRecorder(), time.Now()
			policy.ServeHTTP(recorder, request)
			if waited := time.Since(began); recorder.Code != test.want || waited > test.atMost {
				t.Fatalf("answered %d after %s, want %d within %s", recorder.Code, waited, test.want, test.atMost)
			}
		})
	}
}

// A visitor who looked for the name just before the redial attached asks only afterwards whether it was lost: the route
// is live by then, and the visitor must be served.
func TestVisitorWhoLookedJustBeforeTheRedialIsServed(t *testing.T) {
	lost := func(t *testing.T) (*runtimeEdge, RuntimeRoute) {
		e := newRuntimeEdge(t)
		only, _ := namedMachine(t, "only")
		e.attach(t, only)
		_ = only.Close()
		waitFor(t, "the ended connection to leave", func() bool { _, ok := e.registry.Lookup(e.route.Hostname); return !ok })
		redialed := e.route
		redialed.Server, _ = namedMachine(t, "redialed")
		return e, redialed
	}
	t.Run("request", func(t *testing.T) {
		e, redialed := lost(t)
		if _, ok := e.registry.Lookup(e.route.Hostname); ok {
			t.Fatal("the name is served before the redial")
		}
		if err := e.registry.Attach(redialed); err != nil {
			t.Fatal(err)
		}
		if !e.registry.JustLost(e.route.Hostname) {
			t.Fatal("the request is answered not found while its route is live")
		}
	})
	t.Run("TLS connection", func(t *testing.T) {
		e, redialed := lost(t)
		raw, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		looked := func(host string) bool {
			_, ok := e.registry.Lookup(host)
			if err := e.registry.Attach(redialed); err != nil { // the redial comes right after the look
				t.Errorf("attach: %v", err)
			}
			return ok
		}
		shared := newSharedTLSListener(raw, &takedownAuthority{}, newTunnelRoutes(t), func(string) bool { return false }, "", looked, nil)
		defer shared.Close()
		shared.justLost = e.registry.JustLost
		go func() {
			visitor, err := tls.Dial("tcp", raw.Addr().String(), &tls.Config{ServerName: e.route.Hostname, InsecureSkipVerify: true})
			if err == nil {
				_ = visitor.Close()
			}
		}()
		accepted := make(chan net.Conn, 1)
		go func() {
			if visitor, err := shared.Accept(); err == nil {
				accepted <- visitor
			}
		}()
		select {
		case visitor := <-accepted:
			_ = visitor.Close()
		case <-time.After(5 * time.Second):
			t.Fatal("the visitor did not reach the HTTP layer")
		}
	})
}

// A new TLS connection for a machine that just lost its connection here goes to the HTTP layer, and to another edge when one
// holds the name by now.
func TestSharedTLSVisitorOfAJustLostNameIsNotNotFound(t *testing.T) {
	for name, held := range map[string]bool{"held elsewhere": true, "held nowhere": false} {
		t.Run(name, func(t *testing.T) {
			raw, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			here := func(string) bool { return false }
			shared := newSharedTLSListener(raw, &takedownAuthority{}, newTunnelRoutes(t), here, "", here, nil)
			defer shared.Close()
			shared.justLost = func(string) bool { return true }
			dir := &startingDir{seed: make(chan struct{})}
			close(dir.seed)
			dir.holds.Store(held)
			shared.SetForwarding(ForwardHooks{Forwarder: dir})
			go func() {
				visitor, err := tls.Dial("tcp", raw.Addr().String(), &tls.Config{ServerName: "machine.runtime.example.test", InsecureSkipVerify: true})
				if err == nil {
					_ = visitor.Close()
				}
			}()
			if held {
				waitFor(t, "the visitor to be passed on", func() bool { return dir.forwarded.Load() == 1 })
				return
			}
			accepted := make(chan net.Conn, 1)
			go func() {
				if visitor, err := shared.Accept(); err == nil {
					accepted <- visitor
				}
			}()
			select {
			case visitor := <-accepted:
				_ = visitor.Close()
			case <-time.After(5 * time.Second):
				t.Fatal("the visitor did not reach the HTTP layer")
			}
		})
	}
}
