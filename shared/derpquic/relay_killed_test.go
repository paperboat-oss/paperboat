package derpquic

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"tailscale.com/types/key"
)

// A relay that was killed says nothing to its connections. Its next process, on the same address, ends them with its first answer: of a
// client that sends at once, of one at rest with its next keepalive, at most 15 s later.
func TestTheNextProcessOfAKilledRelayEndsItsConnections(t *testing.T) {
	for name, c := range map[string]struct {
		sends bool
		limit time.Duration
	}{"sending": {true, 2 * time.Second}, "at rest": {false, 17 * time.Second}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			s, address, stop := f.start("127.0.0.1:0")
			cert, peer := certificate(t), key.NewNode().Public()
			client := f.client(address, cert, f.grant(key.NewNode().Public(), cert, "a"))
			connect(t, client)
			ended := client.observed.Load().conn.Context()

			s.mu.Lock()
			socket := s.transport.Conn
			s.mu.Unlock()
			_ = socket.(net.PacketConn).Close() // before the relay ends: its goodbye never leaves
			stop()
			f.start(address)

			began := time.Now()
			resend := time.NewTicker(20 * time.Millisecond)
			defer resend.Stop()
			for ended.Err() == nil {
				if time.Since(began) > c.limit {
					t.Fatalf("the connection to the killed process still counts as alive after %s", c.limit)
				}
				if <-resend.C; c.sends && ended.Err() == nil {
					_ = client.Send(peer, []byte("typed"))
				}
			}
			var reset *quic.StatelessResetError
			if err := context.Cause(ended); !errors.As(err, &reset) {
				t.Fatalf("the connection ended with %v, want the relay's reset", err)
			}
			t.Logf("ended after %s", time.Since(began).Round(time.Millisecond))
			ctx, cancel := context.WithTimeout(t.Context(), waitBound)
			defer cancel()
			if err := client.Connect(ctx); err != nil {
				t.Fatalf("redial: %v", err)
			}
		})
	}
}

func TestTheResetKeyIsOneRelaysForGood(t *testing.T) {
	derive := func(private any, node string) quic.StatelessResetKey {
		t.Helper()
		k, err := statelessResetKey(private, node)
		if err != nil {
			t.Fatal(err)
		}
		return *k
	}
	one, two := certificate(t).PrivateKey, certificate(t).PrivateKey
	first := derive(one, "relay")
	if first != derive(one, "relay") || first == derive(two, "relay") || first == derive(one, "other") {
		t.Fatal("the reset key must be the same for one relay after a restart and differ from every other relay's")
	}
}
