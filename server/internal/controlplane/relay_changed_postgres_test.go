package controlplane

import (
	"context"
	"testing"
	"time"
)

// A relay that starts and one that turns ready end the relay lists the servers reuse: a machine whose relay restarted asks at once.
func TestARelayThatStartsOrTurnsReadyIsAnnounced(t *testing.T) {
	f := newMeshFixture(t, "changed")
	relay := f.node("r", "relay", "ready", true, f.region, 0, "observation='{}'::jsonb")
	s := NewEdgeService(f.store, "unused")
	conn, err := f.store.Pool().Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Hijack().Close(context.Background()) }()
	if _, err := conn.Exec(t.Context(), `LISTEN machine_events; SELECT 1`); err != nil {
		t.Fatal(err)
	}
	announced := func(when string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		for {
			notice, err := conn.Conn().WaitForNotification(ctx)
			if err != nil {
				t.Fatalf("%s: no announcement: %v", when, err)
			}
			if notice.Payload == "policy:relays" {
				return
			}
		}
	}
	if _, err := s.StartRelayNode(t.Context(), relayNodeStart{NodeID: relay, ExpectedGeneration: 1, ProcessEpoch: "epoch_again"}); err != nil {
		t.Fatal(err)
	}
	announced("the relay starts")
	if _, err := s.ObserveRelayNode(t.Context(), relayNodeObservation{NodeID: relay, Generation: 2, ProcessEpoch: "epoch_again", Ready: true}); err != nil {
		t.Fatal(err)
	}
	announced("the relay turns ready")
}
