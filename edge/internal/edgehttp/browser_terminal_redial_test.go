package edgehttp

import (
	"context"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/edge/internal/datacarrier"
	"github.com/paperboat-oss/paperboat/shared/connectorprotocol"
)

// The machine dialed anew while its dead connection still holds the terminal's output: the new one takes it, so what was opened
// on it shows output, and a browser from before gets a fresh start. The older connection takes nothing back.
func TestTerminalOutputMovesToTheNewerConnection(t *testing.T) {
	hub := NewBrowserTerminalHub()
	defer hub.Close()
	identity := testEdgeLeaseIdentity(1, 1)
	fence := BrowserTerminalRouteFence{Identity: identity, Revision: 1, AttachmentGeneration: 1}
	key := BrowserTerminalSessionKey{RouteID: "route_publisher", TerminalSessionID: "term_publisher", ProcessGeneration: identity.ProcessGeneration}
	if err := hub.ActivateRoute(key.RouteID, fence); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	connect := func() (*datacarrier.Server, *testCarrierClient) {
		server, client := testEdgeLeaseCarrierPair(t, identity)
		go func() { _ = hub.ServeCarrier(ctx, server) }()
		return server, client
	}
	publish := func(client *testCarrierClient) *testCarrierStream {
		t.Helper()
		stream, err := client.OpenStream(ctx, connectorprotocol.StreamOpen{Protocol: connectorprotocol.ProtocolName, Version: connectorprotocol.ProtocolVersion, AccountID: identity.AccountID, TunnelID: identity.TunnelID, ConnectorID: identity.ConnectorID, SessionID: identity.SessionID, ProcessGeneration: identity.ProcessGeneration, Generation: identity.Generation, RouteID: key.RouteID, RequestID: key.TerminalSessionID, Kind: datacarrier.BrowserTerminalOutputStream})
		if err != nil {
			t.Fatal(err)
		}
		return stream
	}
	join := func(name string) *BrowserTerminalSubscription {
		t.Helper()
		subscription, err := hub.Subscribe(key, fence, name)
		if err != nil {
			t.Fatal(err)
		}
		return subscription
	}
	write := func(stream *testCarrierStream, record string) error {
		_, err := stream.Write(append([]byte{0, 0, 0, byte(len(record))}, record...))
		return err
	}
	reads := func(subscription *BrowserTerminalSubscription, want string) {
		t.Helper()
		readCtx, stop := context.WithTimeout(ctx, 3*time.Second)
		defer stop()
		if got, err := subscription.Next(readCtx); err != nil || string(got) != want {
			t.Fatalf("the browser read %q %v, want %q", got, err, want)
		}
	}
	refused := func(stream *testCarrierStream, what string) {
		t.Helper()
		_ = stream.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := stream.Read(make([]byte, 1)); err == nil || isTimeout(err) {
			t.Fatalf("%s was not ended: %v", what, err)
		}
	}

	before := join("browser_before")
	_, deadMachine := connect()
	dead := publish(deadMachine)
	if err := write(dead, "one"); err != nil {
		t.Fatal(err)
	}
	reads(before, "one") // from here on nothing comes on this connection, and nothing ends it

	_, machine := connect()
	after := join("browser_after")
	current := publish(machine)
	if err := write(current, "two"); err != nil {
		t.Fatal(err)
	}
	reads(after, "two")
	select {
	case <-before.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("a browser of the dead connection stays without output")
	}
	refused(dead, "the older connection's output")
	refused(publish(deadMachine), "the older connection's late output")
	if err := write(current, "three"); err != nil {
		t.Fatal(err)
	}
	reads(after, "three")
}

// RegisterPublisher registers a publisher that stands for no connection: it replaces none and none replaces it.
func (h *BrowserTerminalHub) RegisterPublisher(key BrowserTerminalSessionKey, identity datacarrier.Identity) (*BrowserTerminalPublisher, error) {
	return h.registerPublisher(key, identity, nil)
}
