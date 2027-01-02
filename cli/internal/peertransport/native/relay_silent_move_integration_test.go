package native_test

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/tailnet"

	"tailscale.com/envknob"
	"tailscale.com/types/key"
	"tailscale.com/wgengine/magicsock"
)

const (
	commandLimit = 20 * time.Second // of a command that brings no deadline (native.Owner.Dial)
	noticed      = 5 * time.Second  // a command that takes longer than this counts as not working
)

const (
	settled = 8 * time.Second   // a first look at the relays is over: it takes up to 5 s, and the next one sees a move
	rested  = 130 * time.Second // both ends have stopped looking at each other, 2 minutes after the last command
)

// onOther waits until a machine's home is the other relay. Without it a machine that has not moved yet passes for one that is found.
func onOther(t *testing.T, machine *tailnet.Authority) {
	t.Helper()
	for began := time.Now(); machine.HomeRelay().NodeID != "other-relay"; time.Sleep(50 * time.Millisecond) {
		if time.Since(began) > 15*time.Second {
			t.Fatalf("fixture: the machine has not moved, its home is %q", machine.HomeRelay().NodeID)
		}
	}
}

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
		"the new home arrives":                            {rest: settled, told: true},
		"nothing arrives":                                 {rest: settled},
		"nothing arrives, long after the last command":    {rest: rested},
		"nothing arrives, the nearest relay is another":   {rest: rested, steer: true},
		"the new home arrives, long after a last command": {rest: rested, told: true},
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
			onOther(t, machine)
			time.Sleep(time.Second) // until it is connected there
			t.Logf("connections: %d on the old relay, %d on the new one", relays["home-relay"].Snapshot().Connections, relays["other-relay"].Snapshot().Connections)
			measured(t, name, m, renew)
		})
	}
}

// machineLine counts the session packets a machine sends through each relay, and can make what it sends through the old one late.
type machineLine struct {
	sockets     map[string]*droppingPacketConn
	late        atomic.Int64 // nanoseconds
	home, other atomic.Int64
}

type machineCarrier struct {
	magicsock.DERPCarrier
	line *machineLine
}

func (l *machineLine) wrap(c magicsock.DERPCarrier) magicsock.DERPCarrier {
	return machineCarrier{c, l}
}

// through reports whether the carrier is connected to this relay, by the port the relay sees.
func (c machineCarrier) through(relay string) bool {
	local, err := c.LocalAddr()
	if err != nil {
		return false
	}
	socket := c.line.sockets[relay]
	socket.mu.Lock()
	defer socket.mu.Unlock()
	return socket.sources[fmt.Sprintf("127.0.0.1:%d", local.Port())]
}

func (c machineCarrier) send(k key.NodePublic, p []byte, send func(key.NodePublic, []byte) error) error {
	home := c.through("home-relay")
	if len(p) >= 4 && binary.LittleEndian.Uint32(p) == 4 {
		if home {
			c.line.home.Add(1)
		} else if c.through("other-relay") {
			c.line.other.Add(1)
		}
	}
	if late := time.Duration(c.line.late.Load()); home && late > 0 {
		p = bytes.Clone(p)
		time.AfterFunc(late, func() { _ = send(k, p) })
		return nil
	}
	return send(k, p)
}

func (c machineCarrier) Send(k key.NodePublic, p []byte) error {
	return c.send(k, p, c.DERPCarrier.Send)
}

func (c machineCarrier) SendControl(k key.NodePublic, p []byte) error {
	return c.send(k, p, c.DERPCarrier.(magicsock.DERPControlSender).SendControl)
}

// rest keeps the grants alive for this long, and nobody runs a command.
func (f *fleet) rest(t *testing.T, d time.Duration, relays ...[]string) {
	t.Helper()
	for until := time.Now().Add(d); time.Now().Before(until); time.Sleep(min(20*time.Second, max(0, time.Until(until)))) {
		f.renew(relays...)
	}
}

// used runs a command on each machine in this order, and waits until the computer has chosen the old relay with the first one.
func (f *fleet) used(t *testing.T, order ...int) {
	t.Helper()
	for i, m := range order {
		if took, err := commandTook(f.terminals[m]); err != nil {
			t.Fatalf("before the move: machine %s after %s: %v", machineName(m), took, err)
		}
		for began := time.Now(); i == 0 && f.client.RegionalStatus().NodeID != "home-relay"; time.Sleep(50 * time.Millisecond) {
			if time.Since(began) > 15*time.Second {
				t.Fatalf("fixture: the computer's relay is %q", f.client.RegionalStatus().NodeID)
			}
		}
	}
}

// move tells everybody the relays and waits until these machines are on the other relay only, with no connection to the old one left.
func (f *fleet) move(t *testing.T, machines []int, relays ...[]string) {
	t.Helper()
	f.renew(relays...)
	for _, m := range machines {
		onOther(t, f.terminals[m].served)
	}
	stay := len(f.terminals) - len(machines)
	for began := time.Now(); ; time.Sleep(50 * time.Millisecond) {
		old, next := f.relays["home-relay"].Snapshot().Connections, f.relays["other-relay"].Snapshot().Connections
		if old <= stay+1 && next >= len(f.terminals) { // the computer may be on each too
			t.Logf("moved: %d connections on the old relay, %d on the new one", old, next)
			break
		}
		if time.Since(began) > 15*time.Second {
			t.Fatalf("fixture: %d connections on the old relay and %d on the new one", old, next)
		}
	}
	for _, line := range f.lines {
		line.home.Store(0)
		line.other.Store(0)
	}
}

func machineName(i int) string { return string(rune('B' + i)) }

// command runs one command and reports it; it must work within limit.
func (f *fleet) command(t *testing.T, what string, m int, limit time.Duration) {
	t.Helper()
	took, err := commandTook(f.terminals[m])
	t.Logf("MEASURED %s, machine %s: %s, error: %v; the computer's relay is %q; the machine sent %d packets through the old relay and %d through the new one since the move", what, machineName(m), took, err,
		f.client.RegionalStatus().NodeID, f.lines[m].home.Load(), f.lines[m].other.Load())
	if err != nil || took > limit {
		t.Errorf("%s, machine %s: %s: %v", what, machineName(m), took, err)
	}
}

// movedOnly checks that a machine which answered did so through the new relay.
func (f *fleet) movedOnly(t *testing.T, m int) {
	t.Helper()
	if home := f.lines[m].home.Load(); home != 0 {
		t.Errorf("fixture: machine %s sent %d packets through the relay it has left", machineName(m), home)
	}
}

var onHome, onOtherOnly, onBoth = []string{"home-relay"}, []string{"other-relay"}, []string{"home-relay", "other-relay"}

// Three machines rest and then change their relay together, as after a workspace setting, while both relays work.
func TestNativeThreeRestedMachinesMoved(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	all := []int{0, 1, 2}
	for name, c := range map[string]struct{ told, together bool }{
		"no new home":                  {},
		"the new homes arrive":         {told: true},
		"no new home, all at one time": {together: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFleet(t, 3, true, onHome, onHome, onHome)
			f.used(t, all...)
			f.rest(t, rested, onHome, onHome, onHome)
			if c.told {
				f.homes = []string{"other-relay", "other-relay", "other-relay"}
			}
			f.move(t, all, onOtherOnly, onOtherOnly, onOtherOnly)
			again := func() { t.Helper(); f.renew(onOtherOnly, onOtherOnly, onOtherOnly) }
			if c.together {
				var done sync.WaitGroup
				for _, m := range all {
					done.Go(func() { f.command(t, name, m, noticed) })
				}
				done.Wait()
			} else {
				for _, m := range all {
					f.command(t, name, m, noticed)
					again()
				}
			}
			again()
			f.command(t, name+", second command", 1, noticed)
			if !c.told { // what corrects it in the end
				f.homes = []string{"other-relay", "other-relay", "other-relay"}
				again()
				f.command(t, name+", and now the homes arrive", 1, noticed)
			}
			for _, m := range all {
				f.movedOnly(t, m)
			}
		})
	}
}

// One machine changes its relay, and two stay on the old one, where they answer late. They are connected to the new relay as well and
// answer there at once. They stay where they are, for both directions: this is what any cure for a machine that has moved must leave alone.
func TestNativeSlowMachinesStayWhenAnotherMoved(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	f := newFleet(t, 3, true, onHome, onBoth, onBoth)
	f.lines[1].late.Store(int64(400 * time.Millisecond))
	f.lines[2].late.Store(int64(time.Second))
	f.used(t, 2, 1, 0) // the slowest first: the computer learns how long an answer can take
	f.rest(t, rested, onHome, onBoth, onBoth)
	for _, m := range []int{1, 2} {
		if other := f.lines[m].other.Load(); other != 0 {
			t.Fatalf("fixture: machine %s left the old relay before anything moved: %d packets through the new one", machineName(m), other)
		}
	}
	f.move(t, []int{0}, onOtherOnly, onBoth, onBoth)
	again := func() { t.Helper(); f.renew(onOtherOnly, onBoth, onBoth) }
	f.command(t, "B moved, C and D are late", 0, noticed)
	for round := range 3 {
		for _, m := range []int{1, 2} {
			again()
			f.command(t, fmt.Sprintf("B moved, C and D are late, round %d", round+1), m, commandLimit)
		}
		time.Sleep(settled) // the sweep looks at the machine used last
	}
	f.movedOnly(t, 0)
	for _, m := range []int{1, 2} {
		if home, other := f.lines[m].home.Load(), f.lines[m].other.Load(); home == 0 || other != 0 {
			t.Errorf("machine %s did not stay: %d packets through the old relay, %d through the new one", machineName(m), home, other)
		}
	}
}

// A terminal to C is open through the rest and the move of three machines, and commands go to all of them.
func TestNativeOpenTerminalWhileThreeMachinesMove(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	f := newFleet(t, 3, true, onHome, onHome, onHome)
	f.used(t, 0)
	terminal, err := f.terminals[1].open(commandLimit)
	if err != nil {
		t.Fatal(err)
	}
	f.used(t, 0, 2)
	type echo struct {
		sent time.Time
		took time.Duration
		err  error
	}
	echoes := make(chan echo, 1000)
	go func() { // a key every half second, and its echo
		defer close(echoes)
		for one := make([]byte, 1); t.Context().Err() == nil; time.Sleep(500 * time.Millisecond) {
			sent := time.Now()
			_ = terminal.SetDeadline(sent.Add(150 * time.Second))
			_, err := terminal.Write([]byte("k"))
			if err == nil {
				_, err = terminal.Read(one)
			}
			echoes <- echo{sent, time.Since(sent), err}
			if err != nil {
				return
			}
		}
	}()
	f.rest(t, rested, onHome, onHome, onHome)
	began := time.Now()
	f.move(t, []int{0, 1, 2}, onOtherOnly, onOtherOnly, onOtherOnly)
	again := func() { t.Helper(); f.renew(onOtherOnly, onOtherOnly, onOtherOnly) }
	for _, m := range []int{0, 1, 2, 1} {
		f.command(t, "a terminal to C is open", m, noticed)
		again()
	}
	f.rest(t, 10*time.Second, onOtherOnly, onOtherOnly, onOtherOnly)
	ended := time.Now()
	_ = terminal.SetDeadline(ended.Add(noticed))
	time.Sleep(noticed + time.Second)
	var longest, before time.Duration
	var last time.Time
	var failed error
	for len(echoes) > 0 {
		e, ok := <-echoes
		if !ok {
			break
		}
		if e.sent.Add(e.took).Before(began) {
			before = max(before, e.took)
			continue
		}
		longest, failed = max(longest, e.took), e.err
		if e.err == nil {
			last = e.sent
		}
	}
	t.Logf("MEASURED open terminal to C: longest wait for an echo %s before the move and %s since; the last key that came back was pressed %s after the move; error: %v; C sent %d packets through the new relay", before.Round(time.Millisecond), longest.Round(time.Millisecond), last.Sub(began).Round(time.Millisecond), failed, f.lines[1].other.Load())
	if longest > noticed || last.Before(ended.Add(-noticed)) {
		t.Errorf("the terminal stood still for %s: %v", longest, failed)
	}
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
			time.Sleep(settled)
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
					onOther(t, terminals[0].served)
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
