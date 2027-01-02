package mesh

import (
	"context"
	"testing"
	"time"

	"tailscale.com/envknob"
	"tailscale.com/tailcfg"
)

// reached is how long dials, one after the other, take until the machine answers one, and whether it did within this time.
func (p *updatedPair) reached(within time.Duration) (time.Duration, bool) {
	p.t.Helper()
	began := time.Now()
	var buffer [64]byte
	for time.Since(began) < within {
		c := p.dial()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		_, err := c.Write([]byte("who"))
		if err == nil {
			_, err = c.Read(buffer[:])
		}
		_ = c.Close()
		if err == nil {
			return time.Since(began).Round(10 * time.Millisecond), true
		}
	}
	return time.Since(began).Round(10 * time.Millisecond), false
}

// silentlyMoved is a computer that reached the machine on relay 1, and the machine on relay 2 only since. The computer is connected to
// both relays, and both work.
func silentlyMoved(t *testing.T, ttl time.Duration) (*updatedPair, *Server) {
	t.Helper()
	envknob.Setenv("TS_DEBUG_ALWAYS_USE_DERP", "true")
	t.Cleanup(func() { envknob.Setenv("TS_DEBUG_ALWAYS_USE_DERP", "") })
	p := newUpdatedPair(t)
	p.client.lb.mu.Lock()
	p.client.lb.routeTTL = ttl
	p.client.lb.mu.Unlock()
	if err := p.client.PrepareRelay(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	host := p.process(1, "host")
	p.expect(host, 1)
	if took, ok := p.reached(5 * time.Second); !ok {
		t.Fatalf("before the move: no answer in %s", took)
	}
	p.moves(host, 2)
	return p, host
}

// What the engine alone does, without the sweep of regional recovery, when a machine changes its relay while the old one works.
func TestASilentMoveWithoutTheSweep(t *testing.T) {
	const bound = 8 * time.Second
	for name, c := range map[string]struct {
		ttl   time.Duration
		after func(*testing.T, *updatedPair, *Server)
		want  bool
	}{
		"the new home arrives": {want: true, after: func(_ *testing.T, p *updatedPair, host *Server) { p.expect(host, 2) }},
		"nothing arrives":      {after: func(*testing.T, *updatedPair, *Server) {}},
		"nothing arrives and the route runs out": {ttl: 2 * time.Second, after: func(*testing.T, *updatedPair, *Server) {
			time.Sleep(3 * time.Second)
		}},
		"the home is right and an older answer says otherwise, until it runs out": {ttl: 4 * time.Second, want: true, after: func(t *testing.T, p *updatedPair, host *Server) {
			p.expect(host, 2)
			if err := p.client.SetPeerRelayRegion(p.hostKey.Public(), 1); err != nil {
				t.Fatal(err)
			}
		}},
		"the machine asks for the computer": {want: true, after: func(t *testing.T, p *updatedPair, host *Server) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := host.awaitMeow(ctx, p.clientKey.Public(), nil); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			p, host := silentlyMoved(t, c.ttl)
			c.after(t, p, host)
			took, ok := p.reached(bound)
			t.Logf("MEASURED engine alone, %s: reached=%v after %s, expected on relay %d", name, ok, took, p.client.lb.peerDERPRegion(p.hostKey.Public()))
			if ok != c.want {
				t.Errorf("reached: %v, want %v", ok, c.want)
			}
		})
	}
}

// The machine keeps sending on an open stream after its move, but asks nothing: what arrives on the other relay does not say where to
// send.
func TestASilentMoveUnderAnOpenStream(t *testing.T) {
	for name, home := range map[string]tailcfg.DERPRegionID{"the new home arrives": 2, "nothing arrives": 1} {
		t.Run(name, func(t *testing.T) {
			envknob.Setenv("TS_DEBUG_ALWAYS_USE_DERP", "true")
			t.Cleanup(func() { envknob.Setenv("TS_DEBUG_ALWAYS_USE_DERP", "") })
			p := newUpdatedPair(t)
			if err := p.client.PrepareRelay(t.Context(), 2); err != nil {
				t.Fatal(err)
			}
			host := p.process(1, "host")
			p.expect(host, 1)
			stream := p.dial()
			p.answers("before the move", stream, "host", 5*time.Second)
			if _, err := stream.Write([]byte("go on")); err != nil {
				t.Fatal(err)
			}
			p.moves(host, 2)
			p.expect(host, home)
			time.Sleep(time.Second)
			heard := 0
			var buffer [64]byte
			for began := time.Now(); time.Since(began) < 3*time.Second; {
				_ = stream.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
				if _, err := stream.Read(buffer[:]); err == nil {
					heard++
				}
			}
			took, ok := p.reached(5 * time.Second)
			t.Logf("MEASURED open stream, %s: %d packets of the machine in 3s after the move; a new dial reached=%v after %s, expected on relay %d", name, heard, ok, took,
				p.client.lb.peerDERPRegion(p.hostKey.Public()))
		})
	}
}
