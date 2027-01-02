package native_test

import (
	"crypto/ed25519"
	"fmt"
	"testing"
	"time"

	"tailscale.com/envknob"
)

const (
	commandLimit = 20 * time.Second // of a command that brings no deadline (native.Owner.Dial)
	noticed      = 5 * time.Second  // a command that takes longer than this counts as not working
)

// commandTook is how long one command takes, from its dial to the answer.
func commandTook(m *updatedMachine) (time.Duration, error) {
	began := time.Now()
	stream, err := m.open(commandLimit)
	if err == nil {
		err = m.answers(stream, noticed)
		_ = stream.Close()
	}
	return time.Since(began).Round(10 * time.Millisecond), err
}

// measured runs commands until one works, at most three, and reports each. The first one must work at once.
func measured(t *testing.T, what string, m *updatedMachine, renew func()) {
	t.Helper()
	for i := range 3 {
		renew()
		took, err := commandTook(m)
		t.Logf("MEASURED %s: command %d took %s, error: %v; the computer's relay is %q", what, i+1, took, err, m.clientAuthority.RegionalStatus().NodeID)
		if i == 0 && (err != nil || took > noticed) {
			t.Errorf("%s: the first command took %s: %v", what, took, err)
		}
		if err == nil {
			return
		}
	}
}

// One machine changes its relay while both relays work, and the computer remembers the old one.
func TestNativeCommandAfterASilentMove(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	for name, c := range map[string]struct {
		rest  time.Duration // after the last command, before the move: the computer stops looking at the machine after 2 minutes
		told  bool          // the computer gets the new home
		steer bool          // the machine has both relays and changes its home; its idle connection to the old one ends by itself
	}{
		"the new home arrives":                            {told: true},
		"nothing arrives":                                 {},
		"nothing arrives, long after the last command":    {rest: 130 * time.Second},
		"nothing arrives, the nearest relay is another":   {rest: 130 * time.Second, steer: true},
		"the new home arrives, long after a last command": {rest: 130 * time.Second, told: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("IN_TS_TEST", "true")
			envknob.SetenvForTest(t, "TS_DEBUG_ALWAYS_USE_DERP", "true")
			pub, signer, _ := ed25519.GenerateKey(nil)
			roots, _, relays, nodes := outageRelays(t, pub)
			m := newUpdatedMachine(t, pub, signer, roots, nodes("home-relay", "other-relay"))
			m.home, m.endpoints = "home-relay", []string{"192.0.2.10:41641"} // an address that never answers
			on := []string{"home-relay"}
			if c.steer {
				on = []string{"home-relay", "other-relay"}
			}
			machine, _ := m.serve(1, nodes(on...))
			generation := uint64(1)
			renew := func() { // the grants last a minute
				t.Helper()
				generation++
				m.issued = time.Now().UTC().Truncate(time.Second)
				m.tell(machine, generation, nodes(on...))
				m.tell(m.clientAuthority, generation, nodes("home-relay", "other-relay"))
			}
			wait := func(d time.Duration) {
				t.Helper()
				for until := time.Now().Add(d); time.Now().Before(until); time.Sleep(min(20*time.Second, max(0, time.Until(until)))) {
					renew()
				}
			}
			renew()
			if took, err := commandTook(m); err != nil {
				t.Fatalf("before the move, after %s: %v", took, err)
			}
			if was := machine.HomeRelay().NodeID; was != "home-relay" {
				t.Fatalf("fixture: the machine's home is %q", was)
			}
			wait(c.rest)
			if c.steer {
				probed := []string{"home-relay", "other-relay"}
				for range 3 {
					machine.SteerHome(t.Context(), time.Now(), probed, map[string]time.Duration{"home-relay": 90 * time.Millisecond, "other-relay": 10 * time.Millisecond})
				}
				if is := machine.HomeRelay().NodeID; is != "other-relay" {
					t.Fatalf("fixture: the machine's home is %q", is)
				}
				wait(80 * time.Second) // a connection without packets ends after 60 to 75 s
			} else {
				on = []string{"other-relay"}
			}
			if c.told {
				m.home = "other-relay"
			}
			renew()
			time.Sleep(3 * time.Second) // until the machine is connected there
			t.Logf("connections: %d on the old relay, %d on the new one", relays["home-relay"].Snapshot().Connections, relays["other-relay"].Snapshot().Connections)
			measured(t, name, m, renew)
		})
	}
}

// Several machines change their relay together while both relays work, as after a workspace setting, and the computer, which used all
// of them, gets no new home of any.
func TestNativeCommandsAfterSeveralMachinesMovedSilently(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	home, other := []string{"home-relay"}, []string{"other-relay"}
	setup := func(t *testing.T) ([]*updatedMachine, func()) {
		_, terminals, _, renew := outageFleet(t, 3, home, home, home)
		for i, m := range terminals {
			if took, err := commandTook(m); err != nil {
				t.Fatalf("before the move: machine %d after %s: %v", i+1, took, err)
			}
		}
		moved := func() { renew(other, other, other) }
		moved()
		time.Sleep(3 * time.Second)
		return terminals, moved
	}
	t.Run("one after the other", func(t *testing.T) {
		terminals, renew := setup(t)
		for i, m := range terminals {
			measured(t, fmt.Sprintf("machine %d of 3", i+1), m, renew)
		}
	})
	t.Run("all at once", func(t *testing.T) {
		terminals, _ := setup(t)
		type result struct {
			machine int
			took    time.Duration
			err     error
		}
		results := make(chan result, len(terminals))
		for i, m := range terminals {
			go func() { took, err := commandTook(m); results <- result{i + 1, took, err} }()
		}
		for range terminals {
			r := <-results
			t.Logf("MEASURED all at once: machine %d took %s, error: %v", r.machine, r.took, r.err)
			if r.err != nil || r.took > noticed {
				t.Errorf("all at once: machine %d took %s: %v", r.machine, r.took, r.err)
			}
		}
	})
}

// A terminal is open to a machine that changes its relay while both relays work, and the computer gets no new home. Regional recovery
// looks at the pair used last: this machine or another one.
func TestNativeOpenTerminalDuringASilentMove(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	home, other := []string{"home-relay"}, []string{"other-relay"}
	for name, last := range map[string]int{"this machine was used last": 0, "another machine was used last": 1} {
		t.Run(name, func(t *testing.T) {
			client, terminals, _, renew := outageFleet(t, 2, home, home)
			stream, err := terminals[0].open(commandLimit)
			if err != nil {
				t.Fatal(err)
			}
			if err := terminals[0].answers(stream, noticed); err != nil {
				t.Fatal(err)
			}
			if last == 1 {
				if took, err := commandTook(terminals[1]); err != nil {
					t.Fatalf("the other machine after %s: %v", took, err)
				}
			}
			time.Sleep(4 * time.Second) // one look at the pair
			renew(other, home)
			moved := time.Now()
			back := make(chan error, 1)
			go func() { // a key pressed now: does its echo come?
				_ = stream.SetDeadline(moved.Add(140 * time.Second))
				time.Sleep(2 * time.Second)
				if _, err := stream.Write([]byte("k")); err != nil {
					back <- err
					return
				}
				_, err := stream.Read(make([]byte, 1))
				back <- err
			}()
			renewal := time.NewTicker(20 * time.Second)
			defer renewal.Stop()
			for {
				select {
				case err := <-back:
					took := time.Since(moved).Round(100 * time.Millisecond)
					t.Logf("MEASURED open terminal, %s: the echo of a key pressed 2s after the move came after %s, error: %v; the computer's relay is %q", name, took, err, client.RegionalStatus().NodeID)
					if err != nil || took > 2*time.Second+noticed {
						t.Errorf("the open terminal stood still for %s: %v", took, err)
					}
					return
				case <-renewal.C:
					renew(other, home)
				}
			}
		})
	}
}
