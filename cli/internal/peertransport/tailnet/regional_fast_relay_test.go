package tailnet

import (
	"context"
	"maps"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/paperboat-oss/paperboat/shared/peernetwork"

	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
)

// answeringRegionalEngine connects to the relays in answers and answers every control packet there as the peer, after the
// delay given for the relay, unless it is relay_silent, which no peer is on; no other relay connects.
type answeringRegionalEngine struct {
	failingRegionalEngine
	mu        sync.Mutex
	answers   map[string]time.Duration
	loseFirst string    // after every second pause the first packet to this relay is lost
	lastSent  time.Time // to loseFirst
	pauses    int
	nodes     []RegionalNode
	recovery  *regionalRecovery
	peers     map[key.NodePublic]*regionalControl
	second    key.NodePublic
	dialed    map[key.NodePublic]string // the peer that is dialed whenever this one is probed
	clientKey key.NodePublic
	routes    []tailcfg.DERPRegionID       // what a peer's route was set to
	guessed   map[key.NodePublic]time.Time // when each peer's provisional route was set
}

func (e *answeringRegionalEngine) answering(id tailcfg.DERPRegionID) (RegionalNode, time.Duration, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, n := range e.nodes {
		if delay, ok := e.answers[n.NodeID]; ok && regionalID(n.NodeID) == id {
			return n, delay, true
		}
	}
	return RegionalNode{}, 0, false
}

func (e *answeringRegionalEngine) set(id string, up bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if delete(e.answers, id); up {
		e.answers[id] = 10 * time.Millisecond
	}
}

func (e *answeringRegionalEngine) lost(id tailcfg.DERPRegionID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.loseFirst == "" || regionalID(e.loseFirst) != id {
		return false
	}
	first := time.Since(e.lastSent) > time.Second
	e.lastSent = time.Now()
	if first {
		e.pauses++
	}
	return first && e.pauses%2 == 0
}

// breakConnection is what the relay reader does when the connection to a relay ends.
func (e *answeringRegionalEngine) breakConnection(id string) {
	(&usageObservedCarrier{authority: &e.recovery.authority.relay, node: RegionalNode{NodeID: id}}).lostPath()
}

func (e *answeringRegionalEngine) PrepareRelay(ctx context.Context, id tailcfg.DERPRegionID) error {
	for {
		if _, _, ok := e.answering(id); ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (e *answeringRegionalEngine) SendRelayControl(peer key.NodePublic, id tailcfg.DERPRegionID, packet []byte) error {
	e.mu.Lock()
	dialed := e.dialed[peer]
	e.mu.Unlock()
	if dialed != "" {
		time.AfterFunc(time.Millisecond, func() { e.recovery.authority.BindRegionalPeer(dialed) })
	}
	node, delay, ok := e.answering(id)
	if !ok || node.NodeID == "relay_silent" || e.lost(id) {
		return nil
	}
	reply, _ := e.peers[peer].handle(e.clientKey, node, 1, packet, func() error { return nil }, "derp_quic")
	if len(reply) == 0 {
		return nil
	}
	deliver := func() { e.recovery.inbox <- regionalInbound{id, peer, reply} }
	if delay == 0 {
		deliver()
	} else {
		time.AfterFunc(delay, deliver)
	}
	return nil
}

func (e *answeringRegionalEngine) SetPeerRelayRegion(peer key.NodePublic, id tailcfg.DERPRegionID) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.routes = append(e.routes, id)
	delete(e.guessed, peer)
	return nil
}

func (e *answeringRegionalEngine) SettleProvisionalRelays(peer key.NodePublic, id tailcfg.DERPRegionID, before time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.guessed[peer].IsZero() {
		e.routes = append(e.routes, id)
		delete(e.guessed, peer)
	}
	maps.DeleteFunc(e.guessed, func(_ key.NodePublic, at time.Time) bool { return at.Before(before) })
}

// guess gives every peer a provisional route, as dials do while no relay is confirmed.
func (e *answeringRegionalEngine) guess() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for peer := range e.peers {
		e.guessed[peer] = time.Now()
	}
}

func (e *answeringRegionalEngine) guesses() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.guessed)
}

// startAnsweringRecovery runs the recovery loop of a machine paired with the first of two peers over the relays ids, each in its own region.
func startAnsweringRecovery(t *testing.T, ids []string, answers map[string]time.Duration) (*regionalRecovery, *answeringRegionalEngine) {
	t.Helper()
	a, cfg, signer, _ := networkTestAuthority(t)
	now, remote, second := time.Now().Unix(), key.NewNode(), key.NewNode()
	cfg.ExpiresAt, cfg.Peers[0].Scopes[0].ExpiresAt = now+600, now+600
	cfg.Peers[0].Identity = networkTestBinding("machine", "machine_test", "fd7a:115c:a1e0::2", remote)
	cfg.Peers = append(cfg.Peers, NetworkPeer{Identity: networkTestBinding("machine", "machine_second", "fd7a:115c:a1e0::3", second), Scopes: slices.Clone(cfg.Peers[0].Scopes)})
	if err := a.Apply(t.Context(), networkToken(t, signer, cfg)); err != nil {
		t.Fatal(err)
	}
	var nodes []RegionalNode
	a.relay.grants = map[string]peernetwork.RelayGrant{}
	for _, id := range ids {
		nodes = append(nodes, RegionalNode{NodeID: id, NodeGeneration: 1, ProcessEpoch: "epoch", Region: id, FailureDomain: id, Roles: []string{"relay"}, Transports: []string{"derp_quic"}, EndpointHost: "relay.example.test", EndpointQUICPort: 443, State: "ready", ObservedAt: now, ExpiresAt: now + 600, CapacityObservedAt: now})
		a.relay.grants[id] = peernetwork.RelayGrant{NodeID: id, NodeGeneration: 1, ProcessEpoch: "epoch", ExpiresAt: now + 600}
	}
	a.regional = &RegionalCandidates{IssuedAt: now, ExpiresAt: now + 600, Nodes: nodes}
	r := a.newRegionalRecoveryLocked()
	e := &answeringRegionalEngine{answers: answers, nodes: nodes, recovery: r, clientKey: a.private.Public(), guessed: map[key.NodePublic]time.Time{}, dialed: map[key.NodePublic]string{}, second: second.Public(),
		peers: map[key.NodePublic]*regionalControl{remote.Public(): newRegionalControl(remote, time.Now), second.Public(): newRegionalControl(second, time.Now)}}
	r.engine, r.peerID = e, cfg.Peers[0].Identity.EndpointID
	a.relay.recovery = r
	ctx, cancel := context.WithCancel(t.Context())
	go r.run(ctx)
	t.Cleanup(func() { cancel(); <-r.done })
	return r, e
}

func (r *regionalRecovery) statusNow() RegionalStatus {
	synctest.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.status
}

// Windows' clock moves in steps, so an answer from a near relay can take no time at all. The sweep that measured
// it must not be dropped as invalid, or the relay that carried the data is chosen a sweep later or not at all. The
// bubble's clock stands still while the answer travels.
func TestARelayThatAnswersWithinOneClockStepIsSelected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, _ := startAnsweringRecovery(t, []string{"relay_away", "relay_near"}, map[string]time.Duration{"relay_near": 0})
		time.Sleep(regionalProbeTimeout) // the relay that does not connect holds the first sweep this long
		if got := r.statusNow(); got.NodeID != "relay_near" || got.Redundancy != RedundancyReduced {
			t.Fatalf("after the first sweep: %+v", got)
		}
	})
}

// startFailover starts with relay_used selected and measured; the others are farther away, relay_near less than relay_far.
func startFailover(t *testing.T) (*regionalRecovery, *answeringRegionalEngine) {
	t.Helper()
	ids := []string{"relay_far", "relay_other", "relay_near", "relay_used"}
	r, e := startAnsweringRecovery(t, ids, map[string]time.Duration{"relay_far": 90 * time.Millisecond, "relay_other": 120 * time.Millisecond, "relay_near": 40 * time.Millisecond, "relay_used": 10 * time.Millisecond})
	time.Sleep(10 * time.Second)
	if got := r.statusNow(); got.NodeID != "relay_used" {
		t.Fatalf("first choice: %+v", got)
	}
	return r, e
}

// leftFor is the relay that replaced relay_used and how long that took.
func (r *regionalRecovery) leftFor() (string, time.Duration) {
	began := time.Now()
	got := r.statusNow()
	for ; got.NodeID == "relay_used" && time.Since(began) < 30*time.Second; got = r.statusNow() {
		time.Sleep(10 * time.Millisecond)
	}
	return got.NodeID, time.Since(began)
}

// A relay that stopped answering must be left quickly: a sweep must not wait out the 5 s timeout of every silent
// relay, the one it is to replace included, before a second one follows. Here relay_other dies with it or up to 8
// s before: a sweep that has its answer from relay_used and waits for relay_other must still look at relay_used
// again.
func TestADeadRelayDoesNotHoldTheChoiceOfTheNext(t *testing.T) {
	for before := time.Duration(0); before <= 8*time.Second; before += 250 * time.Millisecond {
		t.Run(before.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, e := startFailover(t)
				e.set("relay_other", false)
				time.Sleep(before)
				e.set("relay_used", false)
				// Up to 3.6 s to the next sweep and 0.5 s in it.
				if id, took := r.leftFor(); id != "relay_near" || took < regionalAnswerMin || took > 4500*time.Millisecond {
					t.Fatalf("left for %q after %v", id, took)
				}
			})
		})
	}
}

// A lost packet is sent again within the time a sweep waits for the selected relay. Here every second sweep loses its first one.
func TestALostPacketDoesNotMoveThePair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, e := startFailover(t)
		e.mu.Lock()
		e.loseFirst = "relay_used"
		e.mu.Unlock()
		for range 300 {
			time.Sleep(time.Second)
			if got := r.statusNow(); got.NodeID != "relay_used" {
				t.Fatalf("moved the pair: %+v", got)
			}
		}
	})
}

// A relay connection that broke starts the switch at once, to the best relay known by then; when that one is dead too, the
// others are measured again.
func TestABrokenRelayConnectionMovesThePairAtOnce(t *testing.T) {
	for _, tc := range []struct {
		dead, want string
		within     time.Duration
	}{
		{"relay_used", "relay_near", 500 * time.Millisecond},
		{"relay_near", "relay_far", 3 * time.Second},
	} {
		t.Run("dead "+tc.dead, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, e := startFailover(t)
				e.set(tc.dead, false)
				e.set("relay_used", false)
				e.breakConnection("relay_used")
				if id, took := r.leftFor(); id != tc.want || took > tc.within {
					t.Fatalf("left for %q after %v, want %q within %v", id, took, tc.want, tc.within)
				}
				e.set("relay_used", true)
				time.Sleep(regionalDwell - time.Second)
				if got := r.statusNow(); got.NodeID != tc.want {
					t.Fatalf("back at once to the relay that returned: %+v", got)
				}
			})
		})
	}
	t.Run("connected again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, e := startFailover(t)
			e.breakConnection("relay_used")
			time.Sleep(20 * time.Second)
			if got := r.statusNow(); got.NodeID != "relay_used" {
				t.Fatalf("moved off a live relay: %+v", got)
			}
		})
	})
}

// A provisional route can be set after the sweep that found the selected relay again. The next sweep sets the route back, once, also
// when the relay went away again in between; a route nobody touched is never set again.
func TestAnUnprovenRouteIsSetBackToTheSelectedRelayOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, e := startAnsweringRecovery(t, []string{"relay_other", "relay_used"}, map[string]time.Duration{"relay_used": 10 * time.Millisecond})
		routes := func(within time.Duration) []tailcfg.DERPRegionID {
			time.Sleep(within)
			synctest.Wait()
			e.mu.Lock()
			defer e.mu.Unlock()
			set := e.routes
			e.routes = nil
			return set
		}
		routes(20 * time.Second)
		if got := routes(time.Minute); len(got) != 0 {
			t.Fatalf("a healthy route was set again: %v", got)
		}
		e.set("relay_used", false)
		time.Sleep(regionalProbeTimeout) // a sweep under way may have its answer already
		e.guess()
		if got := routes(time.Minute); len(got) != 0 {
			t.Fatalf("a route was set to a relay that does not answer: %v", got)
		}
		e.set("relay_used", true)
		if got := routes(time.Minute); len(got) != 1 || got[0] != regionalID("relay_used") {
			t.Fatalf("routes set after a provisional one: %v, want relay_used once", got)
		}
	})
}

// Terminals to different machines return at once: a dial of the second peer falls into every sweep of the first and the other way round.
// The relay that answers is confirmed and every guess ended all the same, whether it is the one from before, another one or the first.
func TestDialsDuringASweepDoNotKeepTheGuessesOfAnOutage(t *testing.T) {
	for name, c := range map[string]struct {
		before  string // the relay selected before the outage
		answers string // the one that answers after it
	}{"the relay returns": {"relay_used", "relay_used"}, "another relay takes over": {"relay_used", "relay_other"}, "no relay was selected": {"", "relay_used"}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				answers := map[string]time.Duration{}
				if c.before != "" {
					answers[c.before] = 10 * time.Millisecond
				}
				r, e := startAnsweringRecovery(t, []string{"relay_silent", "relay_used", "relay_other"}, answers)
				time.Sleep(20 * time.Second)
				if got := r.statusNow(); got.NodeID != c.before {
					t.Fatalf("before the outage: %+v", got)
				}
				e.set("relay_silent", true)
				e.set("relay_used", false)
				time.Sleep(time.Minute)
				if got := r.statusNow(); got.NodeID != "" {
					t.Fatalf("a relay is confirmed in the outage: %+v", got)
				}
				e.guess()
				e.mu.Lock()
				for peer := range e.peers {
					e.dialed[peer] = "machine_second"
					if peer == e.second {
						e.dialed[peer] = "machine_test"
					}
				}
				e.mu.Unlock()
				e.set(c.answers, true)
				time.Sleep(20 * time.Second)
				if got := r.statusNow(); got.NodeID != c.answers || e.guesses() != 0 {
					t.Fatalf("20 s after a relay answers the status is %+v and %d peers are still on their guess", got, e.guesses())
				}
			})
		})
	}
}

// A relay list that changes ends a sweep after a nearer relay answered and before the selected one did. That does not move the pair,
// and one change after another does not hold it on a relay that is gone.
func TestChangingRelayListsNeitherMoveThePairNorHoldIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, e := startFailover(t)
		e.mu.Lock()
		e.answers["relay_used"] = 49 * time.Millisecond // relay_near takes 40, which is not clearly better
		e.mu.Unlock()
		change := func(then time.Duration) {
			r.relaysMoved()
			r.poke()
			time.Sleep(then)
		}
		for range 20 {
			change(45 * time.Millisecond) // starts a sweep, and the next ends it
			change(time.Second)
			if got := r.statusNow(); got.NodeID != "relay_used" {
				t.Fatalf("moved the pair: %+v", got)
			}
		}
		e.set("relay_used", false)
		for range 100 {
			change(45 * time.Millisecond)
		}
		if got := r.statusNow(); got.NodeID != "relay_near" {
			t.Fatalf("4.5 s after the selected relay went away: %+v", got)
		}
	})
}
