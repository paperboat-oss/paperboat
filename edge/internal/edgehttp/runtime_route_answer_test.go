package edgehttp

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	yamux "github.com/libp2p/go-yamux/v5"
	"github.com/paperboat-oss/paperboat/edge/internal/control"
	"github.com/paperboat-oss/paperboat/edge/internal/datacarrier"
	"github.com/paperboat-oss/paperboat/shared/connectorprotocol"
	runtimewire "github.com/paperboat-oss/paperboat/shared/runtimeattachment"
	"github.com/paperboat-oss/paperboat/shared/terminalend"
)

// runtimeEdge is a runtime route registry with its transport; all its connections hold the same admission, as after a redial.
type runtimeEdge struct {
	registry  *RuntimeRouteRegistry
	transport *RuntimeRouteTransport
	route     RuntimeRoute
}

func newRuntimeEdge(t *testing.T) *runtimeEdge {
	t.Helper()
	registry, err := NewRuntimeRouteRegistry(RuntimeRouteRegistryConfig{BaseDomain: "runtime.example.test", ProcessEpoch: "edge_epoch_1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	transport, err := NewRuntimeRouteTransport(RuntimeRouteTransportConfig{Registry: registry})
	if err != nil {
		t.Fatal(err)
	}
	return &runtimeEdge{registry: registry, transport: transport, route: RuntimeRoute{RouteID: "runtime_browser", Hostname: "machine.runtime.example.test", Kind: runtimewire.RouteKind, EdgeProcessEpoch: "edge_epoch_1", Revision: 1, AttachmentGeneration: 1, Identity: testEdgeLeaseIdentity(1, 1), ExpiresAt: time.Now().Add(time.Hour)}}
}

func (e *runtimeEdge) attach(t *testing.T, server *datacarrier.Server) {
	t.Helper()
	route := e.route
	route.Server = server
	if err := e.registry.Attach(route); err != nil {
		t.Fatalf("attach: %v", err)
	}
}

func (e *runtimeEdge) detach(server *datacarrier.Server) error {
	return e.registry.DetachAdmission(datacarrier.ExpectedAdmission{RouteID: e.route.RouteID, AttachmentGeneration: e.route.AttachmentGeneration, Identity: e.route.Identity, RouteRevision: e.route.Revision, EdgeProcessEpoch: e.route.EdgeProcessEpoch, RouteKind: e.route.Kind}, server)
}

func (e *runtimeEdge) serves(server *datacarrier.Server) func() bool {
	return func() bool { got, ok := e.registry.Lookup(e.route.Hostname); return ok && got.Server == server }
}

func (e *runtimeEdge) get(ctx context.Context) (string, error) {
	request := httptest.NewRequest(http.MethodGet, "https://"+e.route.Hostname+"/", nil).WithContext(ctx)
	response, err := e.transport.RoundTrip(request)
	if err != nil {
		return "", err
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	return string(body), err
}

// answerStreams is the machine of client: it serves every request with handler.
func answerStreams(client *testCarrierClient, handler http.HandlerFunc) {
	for {
		stream, _, err := client.AcceptStream(context.Background())
		if err != nil {
			return
		}
		go func() { _ = serveTestHTTPStream(context.Background(), stream, handler, 4096, time.Second) }()
	}
}

func namedMachine(t *testing.T, name string) (*datacarrier.Server, *testCarrierClient) {
	t.Helper()
	server, client := testEdgeLeaseCarrierPair(t, testEdgeLeaseIdentity(1, 1))
	go answerStreams(client, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, name) })
	return server, client
}

func hostLeaves(t *testing.T, e *runtimeEdge, server *datacarrier.Server, client *testCarrierClient) {
	t.Helper()
	id := e.route.Identity
	goaway, err := client.OpenStream(t.Context(), connectorprotocol.StreamOpen{Protocol: connectorprotocol.ProtocolName, Version: connectorprotocol.ProtocolVersion, AccountID: id.AccountID, TunnelID: id.TunnelID, ConnectorID: id.ConnectorID, SessionID: id.SessionID, ProcessGeneration: id.ProcessGeneration, Generation: id.Generation, RouteID: e.route.RouteID, RequestID: "request_goaway", Kind: connectorprotocol.Goaway})
	if err != nil {
		t.Fatal(err)
	}
	if err := connectorprotocol.WriteGoawayNotice(goaway, connectorprotocol.GoawayHostDraining, time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-server.Draining():
	case <-time.After(5 * time.Second):
		t.Fatal("the connection does not drain")
	}
}

// The only connection ends: a request waits for the redial.
func TestRuntimeRequestWaitsForTheRedialOfItsOnlyConnection(t *testing.T) {
	e := newRuntimeEdge(t)
	only, _ := namedMachine(t, "only")
	e.attach(t, only)
	_ = only.Close()
	waitFor(t, "the ended connection to leave", func() bool { _, ok := e.registry.Lookup(e.route.Hostname); return !ok })
	redialed, _ := namedMachine(t, "redialed")
	time.AfterFunc(3*carrierReattachPoll, func() {
		route := e.route
		route.Server = redialed
		_ = e.registry.Attach(route)
	})
	if got, err := e.get(t.Context()); err != nil || got != "redialed" {
		t.Fatalf("the request got %q %v", got, err)
	}
}

// A withdrawn route answers at once: no redial brings it back.
func TestRuntimeRequestDoesNotWaitForAWithdrawnRoute(t *testing.T) {
	e := newRuntimeEdge(t)
	only, _ := namedMachine(t, "only")
	e.attach(t, only)
	if err := e.detach(only); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := e.get(t.Context()); !errors.Is(err, ErrRuntimeRouteRegistryUnavailable) {
		t.Fatalf("a request to a withdrawn route: %v", err)
	}
	if waited := time.Since(start); waited > carrierReattachWait/2 {
		t.Fatalf("a request to a withdrawn route waited %s", waited)
	}
}

// A GET that the new worker's connection drops is answered by the old worker, which still serves while it leaves.
func TestRuntimeGetIsRetriedOnTheLeavingConnection(t *testing.T) {
	e := newRuntimeEdge(t)
	old, oldMachine := namedMachine(t, "old")
	e.attach(t, old)
	hostLeaves(t, e, old, oldMachine)
	newer, newerMachine := testEdgeLeaseCarrierPair(t, e.route.Identity)
	go answerStreams(newerMachine, func(http.ResponseWriter, *http.Request) { _ = newerMachine.Close() })
	e.attach(t, newer)
	if got, err := e.get(t.Context()); err != nil || got != "old" {
		t.Fatalf("the request got %q %v", got, err)
	}
}

// While the serving host leaves, requests go on and move to the connection that stays.
func TestRuntimeRequestsMoveOffALeavingConnection(t *testing.T) {
	e := newRuntimeEdge(t)
	staying, _ := namedMachine(t, "staying")
	leaving, leavingMachine := namedMachine(t, "leaving")
	e.attach(t, staying)
	e.attach(t, leaving)
	hostLeaves(t, e, leaving, leavingMachine)
	waitFor(t, "an answer of the connection that stays", func() bool {
		got, err := e.get(t.Context())
		if err != nil {
			t.Fatalf("a request failed while the host leaves: %v", err)
		}
		return got == "staying"
	})
}

// terminalEdge is the whole edge handler over a runtimeEdge: browser terminals reach the machine on its connections.
type terminalEdge struct {
	*runtimeEdge
	hub *BrowserTerminalHub
	url string
}

func newTerminalEdge(t *testing.T) *terminalEdge {
	t.Helper()
	e := &terminalEdge{runtimeEdge: newRuntimeEdge(t), hub: NewBrowserTerminalHub()}
	t.Cleanup(func() { _ = e.hub.Close() })
	if err := e.hub.ActivateRoute(e.route.RouteID, BrowserTerminalRouteFence{Identity: e.route.Identity, Revision: 1, AttachmentGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	var attachments atomic.Int64
	policy, err := New(Config{
		TunnelBaseDomain: "tunnels.example.test", RuntimeBaseDomain: "runtime.example.test", MaxHeaderBytes: 4096,
		Routes: NewRuntimeRouteMatcher(e.registry), RuntimeCarrierTransport: e.transport, BrowserTerminalHub: e.hub,
		BrowserTerminal: browserTerminalAdmissionFunc(func(context.Context, string, string, string) (control.BrowserTerminalAdmission, error) {
			return control.BrowserTerminalAdmission{Credential: "host-credential", TerminalSessionID: "term_1", AttachmentID: "attach_" + strconv.FormatInt(attachments.Add(1), 10),
				Closed: make(chan struct{}), Close: func() {}, EndReason: func() terminalend.Reason { return "" }}, nil
		}),
	}, http.NotFoundHandler())
	if err != nil {
		t.Fatal(err)
	}
	edge := httptest.NewServer(policy)
	t.Cleanup(edge.Close)
	e.url = "ws" + strings.TrimPrefix(edge.URL, "http")
	return e
}

// open dials a browser terminal and returns it once a machine accepted it, with the name of that machine.
func (e *terminalEdge) open(t *testing.T, accepted <-chan string) (*websocket.Conn, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	browser, _, err := websocket.Dial(ctx, e.url+"/v1/browser-terminal", &websocket.DialOptions{
		Host: e.route.Hostname, HTTPHeader: http.Header{"Origin": {"https://dashboard.example.test"}}, CompressionMode: websocket.CompressionDisabled,
		Subprotocols: []string{browserTerminalSubprotocol, runtimeHostTestTicket},
	})
	if err != nil {
		t.Errorf("the browser terminal was refused: %v", err)
		return nil, ""
	}
	t.Cleanup(func() { _ = browser.CloseNow() })
	select {
	case name := <-accepted:
		return browser, name
	case <-ctx.Done():
		t.Error("the browser terminal reached no machine")
		return nil, ""
	}
}

// terminals is a machine that accepts browser terminals and says so with its name.
func terminals(name string, accepted chan<- string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		connection, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true, Subprotocols: []string{browserTerminalSubprotocol}})
		if err != nil {
			return
		}
		defer connection.CloseNow()
		accepted <- name
		_, _, _ = connection.Read(r.Context())
	}
}

func (e *terminalEdge) shows(t *testing.T, publisher *BrowserTerminalPublisher, record string, browsers ...*websocket.Conn) {
	t.Helper()
	if err := publisher.Publish([]byte(record)); err != nil {
		t.Fatal(err)
	}
	for i, browser := range browsers {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, payload, err := browser.Read(ctx)
		cancel()
		if err != nil || string(payload) != "\x01"+record {
			t.Fatalf("terminal %d read %q, %v; want %q", i, payload, err, record)
		}
	}
}

// The newest connection ends while an older one is dead but still open here: a terminal opened now waits for the machine to
// dial anew, works, and stays when the dead connection ends at last.
func TestTerminalWaitsForTheRedialWhenOnlyADeadConnectionIsLeft(t *testing.T) {
	e := newTerminalEdge(t)
	accepted := make(chan string, 4)
	dead := silentCarrier(t, e.route.Identity)
	newest, _ := namedMachine(t, "newest")
	e.attach(t, dead)
	e.attach(t, newest)
	_ = newest.Close()
	waitFor(t, "the route to stay attached here", e.serves(dead)) // the control plane is told of it, and the name resolves
	type opened struct {
		browser *websocket.Conn
		machine string
	}
	terminal := make(chan opened, 1)
	go func() {
		browser, machine := e.open(t, accepted)
		terminal <- opened{browser, machine}
	}()
	select {
	case got := <-terminal:
		t.Fatalf("the terminal did not wait for the redial: %q", got.machine)
	case <-time.After(3 * carrierReattachPoll):
	}
	redialed, machine := testEdgeLeaseCarrierPair(t, e.route.Identity)
	go answerStreams(machine, terminals("redialed", accepted))
	e.attach(t, redialed)
	got := <-terminal
	if got.machine != "redialed" {
		t.Fatal("the waiting terminal did not reach the redialed connection")
	}
	publisher := registerWhenSubscribed(t, t.Context(), e.hub, BrowserTerminalSessionKey{RouteID: e.route.RouteID, TerminalSessionID: "term_1", ProcessGeneration: 1}, e.route.Identity)
	e.shows(t, publisher, "first", got.browser)
	if serverDone(dead) {
		t.Fatal("the silent connection was closed: a stalled machine would lose its open streams")
	}
	_ = dead.Close()
	time.Sleep(3 * carrierReattachPoll) // what hung on the dead connection would end now
	e.shows(t, publisher, "second", got.browser)
}

// countedSession is a connection's multiplexer that counts the pings the edge asks for.
type countedSession struct {
	*yamux.Session
	pings atomic.Int32
}

func (s *countedSession) OpenStream(ctx context.Context) (datacarrier.StreamLink, error) {
	stream, err := s.Session.OpenStream(ctx)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

func (s *countedSession) AcceptStream(context.Context) (datacarrier.StreamLink, error) {
	stream, err := s.Session.AcceptStream()
	if err != nil {
		return nil, err
	}
	return stream, nil
}

func (s *countedSession) Ping(context.Context) error {
	s.pings.Add(1)
	_, err := s.Session.Ping()
	return err
}

// The newest connection ends and the older one lives: a terminal opens there after one ping, and the terminal that was open on
// it all along goes on.
func TestTerminalOpensOnTheLiveOlderConnection(t *testing.T) {
	e := newTerminalEdge(t)
	accepted := make(chan string, 4)
	local, remote := net.Pipe()
	config := datacarrier.DefaultConfig()
	config.Identity = e.route.Identity
	config.Authorize = datacarrier.AuthorizerFunc(func(context.Context, datacarrier.Identity, datacarrier.StreamOpen) error { return nil })
	multiplexer, err := yamux.Server(remote, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	session := &countedSession{Session: multiplexer}
	older, err := datacarrier.NewServerWithSession(t.Context(), session, config)
	if err != nil {
		t.Fatal(err)
	}
	machine, err := newTestCarrierClient(context.Background(), local, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = machine.Close(); _ = older.Close() })
	go answerStreams(machine, terminals("older", accepted))
	e.attach(t, older)
	held, _ := e.open(t, accepted)
	if held == nil {
		t.FailNow()
	}
	newest, _ := namedMachine(t, "newest")
	e.attach(t, newest)
	_ = newest.Close()
	waitFor(t, "the older connection to serve", e.serves(older))
	start := time.Now()
	fresh, name := e.open(t, accepted)
	if name != "older" {
		t.Fatal("the terminal did not reach the older connection")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("the terminal took %s to open on a live connection", took)
	}
	if got := session.pings.Load(); got != 1 {
		t.Errorf("the older connection was pinged %d times, want once", got)
	}
	key := BrowserTerminalSessionKey{RouteID: e.route.RouteID, TerminalSessionID: "term_1", ProcessGeneration: 1}
	publisher := registerWhenSubscribed(t, t.Context(), e.hub, key, e.route.Identity)
	waitFor(t, "both terminals to join", func() bool {
		e.hub.mu.Lock()
		defer e.hub.mu.Unlock()
		return len(e.hub.sessions[key].subscribers) == 2
	})
	e.shows(t, publisher, "record", held, fresh)
}

// Of three connections the newest ends and the next one is dead: the oldest, which answers, serves.
func TestRuntimeRouteSkipsTheDeadOneOfThreeConnections(t *testing.T) {
	e := newRuntimeEdge(t)
	oldest, _ := namedMachine(t, "oldest")
	dead := silentCarrier(t, e.route.Identity)
	newest, _ := namedMachine(t, "newest")
	for _, server := range []*datacarrier.Server{oldest, dead, newest} {
		e.attach(t, server)
	}
	_ = newest.Close()
	<-newest.Done()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if got, err := e.get(ctx); err != nil || got != "oldest" {
		t.Fatalf("the request got %q %v", got, err)
	}
}

// The serving connection ends again and again while dead ones attach, renew and detach: no request fails or hangs as long as
// one older connection lives.
func TestRuntimeServingConnectionEndsWhileOthersChange(t *testing.T) {
	e := newRuntimeEdge(t)
	var silent []*datacarrier.Server
	for range 4 { // they have to stay open throughout: a silentCarrier ends at its write limit, and an ended one is refused
		server, _, link := mortalMachine(t, e.route.Identity)
		link.dead.Store(true)
		silent = append(silent, server)
	}
	steady, _ := namedMachine(t, "steady")
	e.attach(t, steady)
	stop := make(chan struct{})
	var changes sync.WaitGroup
	for _, server := range silent {
		changes.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				route := e.route
				route.Server = server
				for range 2 { // the second one renews
					route.ExpiresAt = route.ExpiresAt.Add(time.Second)
					if err := e.registry.Attach(route); err != nil {
						t.Errorf("attach: %v", err)
					}
				}
				if err := e.detach(server); err != nil {
					t.Errorf("detach: %v", err)
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
	for range 20 {
		dead := silentCarrier(t, e.route.Identity)
		e.attach(t, dead)
		newest, machine := testEdgeLeaseCarrierPair(t, e.route.Identity)
		go answerStreams(machine, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }) // it ends with its requests open
		e.attach(t, newest)
		var requests sync.WaitGroup
		for range 3 {
			requests.Go(func() {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if got, err := e.get(ctx); err != nil || got != "steady" {
					t.Errorf("a request got %q %v", got, err)
				}
			})
		}
		_ = newest.Close()
		requests.Wait()
		_ = dead.Close()
		waitFor(t, "the older connection to serve again", e.serves(steady))
		if t.Failed() {
			break
		}
	}
	close(stop)
	changes.Wait()
}
