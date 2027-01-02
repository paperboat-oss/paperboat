package tailnet

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/api"
	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/mesh"
	"github.com/paperboat-oss/paperboat/shared/peernetwork"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
)

// The engine reports its normalized candidates from its first configuration request (so peers reach it directly at
// once), then only when they change.
func TestEndpointsAreReportedFromTheFirstRequest(t *testing.T) {
	a, c, signer, _ := networkTestAuthority(t)
	engine := &mesh.Server{Key: key.NewNode(), LocalAddr: netip.MustParseAddr("fd7a:115c:a1e0::30"), AllowedPeers: map[key.NodePublic]netip.Addr{}, Logf: func(string, ...any) {}}
	if err := engine.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	deadline := time.Now().Add(10 * time.Second)
	for len(engine.LocalEndpoints()) == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if len(engine.LocalEndpoints()) == 0 {
		t.Fatal("the engine found no local endpoint")
	}
	a.mu.Lock()
	a.clientEngine = engine
	a.mu.Unlock()
	t.Cleanup(func() { a.mu.Lock(); a.clientEngine = nil; a.mu.Unlock() })
	var mu sync.Mutex
	var seen []api.PeerNetworkConfigurationRequest
	client := networkAPIFunc{requests: func(r api.PeerNetworkConfigurationRequest) {
		mu.Lock()
		seen = append(seen, r)
		mu.Unlock()
	}, configuration: func(context.Context, string) (string, error) {
		c.Generation++
		c.IssuedAt = time.Now().Unix()
		c.ExpiresAt = c.IssuedAt + 60
		c.Peers[0].Scopes[0].ExpiresAt = c.ExpiresAt
		return networkToken(t, signer, c), nil
	}}
	for range 3 {
		if err := a.Refresh(t.Context(), client); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if seen[0].Endpoints == nil || len(*seen[0].Endpoints) == 0 || !peernetwork.ValidPeerEndpoints(*seen[0].Endpoints) {
		t.Fatalf("the first request reported %v, want the engine's normalized candidates", seen[0].Endpoints)
	}
	if seen[1].Endpoints != nil || seen[2].Endpoints != nil {
		t.Fatalf("an unchanged set was reported again: %v %v", seen[1].Endpoints, seen[2].Endpoints)
	}
	// The engine's candidates are gone: say so explicitly, so peers stop dialing the stale ones.
	a.mu.Lock()
	a.clientEngine = nil
	a.mu.Unlock()
	if due := a.endpointReportDue(); due == nil || len(*due) != 0 {
		t.Fatalf("a machine without candidates reports %v, want an explicit empty set", due)
	}
}

// Before the first non-empty report, a changed endpoint set renews at once (urgent), with no debounce timer.
func TestEndpointChangesScheduleOneReport(t *testing.T) {
	a, _, _, _ := networkTestAuthority(t)
	a.endpointsChanged()
	if a.reportTimer != nil {
		t.Fatal("a startup endpoint change waited for the debounce")
	}
	a.endpointsReported([]string{"192.0.2.1:1234"})
	a.endpointsChanged()
	first := a.reportTimer
	a.endpointsChanged()
	if first == nil || a.reportTimer != first {
		t.Fatal("changes while a report is pending scheduled another one")
	}
	first.Stop()
}

// The first report goes out even with no candidate: a machine whose candidates are gone says so.
func TestTheFirstEndpointReportIsSentEvenWhenEmpty(t *testing.T) {
	a, _, _, _ := networkTestAuthority(t)
	if due := a.endpointReportDue(); due == nil || len(*due) != 0 {
		t.Fatalf("first report %v, want an explicit empty set", due)
	}
	a.endpointsReported([]string{})
	if due := a.endpointReportDue(); due != nil {
		t.Fatalf("an unchanged empty set was reported again: %v", *due)
	}
}

func TestStartupEndpointChangesDoNotWaitForSteadyStateBudget(t *testing.T) {
	a, _, _, _ := networkTestAuthority(t)
	a.endpointsReported(nil)
	a.endpointsChanged()
	select {
	case <-a.refreshUrgent:
	default:
		t.Fatal("startup endpoint change waited for steady-state debounce and renewal budget")
	}
	a.endpointsReported([]string{"192.0.2.1:1234"})
	a.endpointsChanged()
	if a.reportTimer == nil {
		t.Fatal("steady-state endpoint changes lost bounded debounce")
	}
	a.reportTimer.Stop()
}

func TestAuthorityDropClearsThePreviousEngineEndpointBudget(t *testing.T) {
	a, _, _, _ := networkTestAuthority(t)
	a.endpointsReported([]string{"192.0.2.1:1234"})
	a.mu.Lock()
	a.dropLocked()
	a.mu.Unlock()
	a.endpointsChanged()
	defer func() {
		if a.reportTimer != nil {
			a.reportTimer.Stop()
		}
	}()
	select {
	case <-a.refreshUrgent:
	default:
		t.Fatal("replacement engine inherited the previous engine's endpoint budget")
	}
}

// Waking a peer re-learns this machine's endpoints, and a transfer that retries its wake every few seconds does
// not run a netcheck each time.
func TestReSTUNIsSpacedAndNeedsAnEngine(t *testing.T) {
	a, _, _, _ := networkTestAuthority(t)
	a.ReSTUN("wake-peer")
	if !a.lastReSTUN.IsZero() {
		t.Fatal("a ReSTUN counted without an engine")
	}
	a.mu.Lock()
	a.clientEngine = &mesh.Server{}
	a.mu.Unlock()
	t.Cleanup(func() { a.mu.Lock(); a.clientEngine = nil; a.mu.Unlock() })
	a.ReSTUN("wake-peer")
	first := a.lastReSTUN
	if first.IsZero() {
		t.Fatal("the first ReSTUN did not run")
	}
	a.ReSTUN("wake-peer")
	if !a.lastReSTUN.Equal(first) {
		t.Fatal("a second ReSTUN inside the spacing ran")
	}
	a.mu.Lock()
	a.lastReSTUN = first.Add(-restunSpacing)
	a.mu.Unlock()
	a.ReSTUN("wake-peer")
	if !a.lastReSTUN.After(first.Add(-restunSpacing)) {
		t.Fatal("a ReSTUN after the spacing did not run")
	}
}

// A new engine (a carrier replaced by an update) has found no candidate when its first renewal goes out. An empty first
// report would tell every peer the machine has no endpoint while the old generation's are still valid, so the first report
// waits for candidates, at most endpointFirstReportHold; after the bound a machine that really has none says so.
func TestTheFirstEndpointReportWaitsForCandidatesButNotLongerThanTheBound(t *testing.T) {
	a, _, _, _ := networkTestAuthority(t)
	engine := &mesh.Server{Key: key.NewNode(), LocalAddr: netip.MustParseAddr("fd7a:115c:a1e0::31"), AllowedPeers: map[key.NodePublic]netip.Addr{}, Logf: func(string, ...any) {}}
	a.mu.Lock()
	a.clientEngine = engine // never started: it has found no candidate
	a.mu.Unlock()
	t.Cleanup(func() { a.mu.Lock(); a.clientEngine = nil; a.mu.Unlock() })
	if due := a.endpointReportDue(); due != nil {
		t.Fatalf("the first report went out empty at once: %v", *due)
	}
	if a.reportTimer == nil {
		t.Fatal("nothing asks for the report when the hold ends")
	}
	a.reportMu.Lock()
	a.firstReportAsked = time.Now().Add(-endpointFirstReportHold - time.Second)
	a.reportMu.Unlock()
	if due := a.endpointReportDue(); due == nil || len(*due) != 0 {
		t.Fatalf("after the bound a machine without candidates reports %v, want an explicit empty set", due)
	}
	// Once a first set has been reported the hold never applies again: a later empty set goes out at once.
	a.endpointsReported([]string{"192.0.2.1:1234"})
	if due := a.endpointReportDue(); due == nil || len(*due) != 0 {
		t.Fatalf("a later empty set was held back: %v", due)
	}
}

// During an update a machine has two workers. The old one's network changes after the new one has reported: its addresses must not take the
// place of the new one's, which would not be sent again. Once no newer worker is left it speaks for the machine again.
func TestAReplacedWorkerLeavesTheAddressesToTheNewOne(t *testing.T) {
	processes, machine := t.TempDir(), key.NewNode()
	var stored []string // what the server holds
	worker := func(process uint32) (*Authority, *mesh.Server, func() []string) {
		t.Helper()
		a, c, signer, _ := networkTestAuthority(t)
		engine := &mesh.Server{Process: process, ProcessDir: processes, Key: machine, LocalAddr: netip.MustParseAddr("fd7a:115c:a1e0::32"), AllowedPeers: map[key.NodePublic]netip.Addr{}, Logf: func(string, ...any) {}}
		if err := engine.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = engine.Close() })
		for deadline := time.Now().Add(10 * time.Second); len(engine.LocalEndpoints()) == 0; time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the engine found no local endpoint")
			}
		}
		a.mu.Lock()
		a.server = &UDPServer{server: engine}
		a.mu.Unlock()
		t.Cleanup(func() { a.mu.Lock(); a.server = nil; a.mu.Unlock() })
		client := networkAPIFunc{requests: func(r api.PeerNetworkConfigurationRequest) {
			if r.Endpoints != nil {
				stored = *r.Endpoints
			}
		}, configuration: func(context.Context, string) (string, error) {
			c.Generation++
			c.IssuedAt = time.Now().Unix()
			c.ExpiresAt = c.IssuedAt + 60
			c.Peers[0].Scopes[0].ExpiresAt = c.ExpiresAt
			return networkToken(t, signer, c), nil
		}}
		return a, engine, func() []string {
			t.Helper()
			if err := a.Refresh(t.Context(), client); err != nil {
				t.Fatal(err)
			}
			return stored
		}
	}
	old, _, oldRenews := worker(7)
	if len(oldRenews()) == 0 {
		t.Fatal("the only worker did not report its addresses")
	}
	_, next, nextRenews := worker(8)
	want := slices.Clone(nextRenews())
	if len(want) == 0 || slices.Equal(want, old.localEndpointReport()) {
		t.Fatalf("the new worker reported %v, want its own addresses", want)
	}
	old.endpointsReported([]string{"192.0.2.1:1234"}) // its set is another one since
	if got := oldRenews(); !slices.Equal(got, want) {
		t.Fatalf("the replaced worker's renewal left the server with %v, want the new worker's %v", got, want)
	}
	if got := nextRenews(); !slices.Equal(got, want) {
		t.Fatalf("after the new worker's renewal the server holds %v, want %v", got, want)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
	if got, own := oldRenews(), old.localEndpointReport(); !slices.Equal(got, own) {
		t.Fatalf("with the newer worker gone the server holds %v, want the remaining one's %v", got, own)
	}
}

// The same for the home relay: every renewal names one, so the replaced worker names the new one's, which that one keeps in the file both
// have, and leaves it there.
func TestAReplacedWorkerNamesTheHomeRelayOfTheNewOne(t *testing.T) {
	a, c, signer, _ := networkTestAuthority(t)
	processes, machine := t.TempDir(), key.NewNode()
	start := func(process uint32) *mesh.Server {
		t.Helper()
		engine := &mesh.Server{Process: process, ProcessDir: processes, Key: machine, LocalAddr: netip.MustParseAddr("fd7a:115c:a1e0::33"), AllowedPeers: map[key.NodePublic]netip.Addr{}, Logf: func(string, ...any) {}}
		if err := engine.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = engine.Close() })
		return engine
	}
	engine := start(7)
	a.mu.Lock()
	a.server = &UDPServer{server: engine}
	a.mu.Unlock()
	t.Cleanup(func() { a.mu.Lock(); a.server = nil; a.mu.Unlock() })
	const own, other = "node_relay_a", "node_relay_b"
	a.relay.mu.Lock()
	a.relay.home = regionalID(own)
	a.relay.nodes = map[tailcfg.DERPRegionID]RegionalNode{regionalID(own): {NodeID: own}, regionalID(other): {NodeID: other}}
	a.relay.mu.Unlock()
	var named string
	client := networkAPIFunc{requests: func(r api.PeerNetworkConfigurationRequest) { named = r.HomeRelay }, configuration: func(context.Context, string) (string, error) {
		c.Generation++
		c.IssuedAt = time.Now().Unix()
		c.ExpiresAt = c.IssuedAt + 60
		c.Peers[0].Scopes[0].ExpiresAt = c.ExpiresAt
		return networkToken(t, signer, c), nil
	}}
	renews := func(when, want string) {
		t.Helper()
		if err := a.Refresh(t.Context(), client); err != nil {
			t.Fatal(err)
		}
		data, err := a.options.Store.LoadPeerNetworkRelays(a.options.Issuer, a.options.Self.AccountID, a.options.Self.EndpointID, maxPersistedRelaysBytes)
		var saved persistedRelays
		if err != nil || json.Unmarshal(data, &saved) != nil {
			t.Fatalf("%s: the relay file: %v", when, err)
		}
		if named != want || saved.Home != want {
			t.Errorf("%s: the renewal named %q and the file has %q, want %q", when, named, saved.Home, want)
		}
	}
	renews("the only worker", own)
	next := start(8)
	data, err := json.Marshal(persistedRelays{Home: other}) // as the new worker saves the home it moved to
	if err == nil {
		err = a.options.Store.SavePeerNetworkRelays(a.options.Issuer, a.options.Self.AccountID, a.options.Self.EndpointID, data)
	}
	if err != nil {
		t.Fatal(err)
	}
	renews("replaced", other)
	renews("replaced, again", other)
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
	renews("the new worker is gone", own)
}

// Each replaced grant is refused by the relays for seconds and the engine drops its relay regions; the report must
// not flip home_relay to none and back.
func TestHomeRelayReportKeepsTheLastHomeWhileTheEngineHasNone(t *testing.T) {
	a := &Authority{}
	one, two := RegionalNode{NodeID: "node_relay_a"}, RegionalNode{NodeID: "node_relay_b"}
	a.relay.nodes = map[tailcfg.DERPRegionID]RegionalNode{regionalID(one.NodeID): one, regionalID(two.NodeID): two}
	for _, step := range []struct {
		name string
		home tailcfg.DERPRegionID
		want string
	}{
		{"before the first relay", 0, ""},
		{"homed", regionalID(one.NodeID), one.NodeID},
		{"engine has none", 0, one.NodeID},
		{"moved to a live relay", regionalID(two.NodeID), two.NodeID},
		{"engine has none after the move", 0, two.NodeID},
	} {
		if got := a.reportedHomeLocked(step.home); got != step.want {
			t.Fatalf("%s: reported %q, want %q", step.name, got, step.want)
		}
	}
	delete(a.relay.nodes, regionalID(two.NodeID))
	if got := a.reportedHomeLocked(0); got != "" {
		t.Fatalf("a relay no longer authorized is still reported: %q", got)
	}
}
