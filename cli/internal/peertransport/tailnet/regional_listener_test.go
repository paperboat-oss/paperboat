package tailnet

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/paperboat-oss/paperboat/shared/peernetwork"
	"github.com/paperboat-oss/paperboat/shared/relaylimits"

	"tailscale.com/tailcfg"
)

type lateRelayEngine struct {
	failingRegionalEngine
	reachable atomic.Bool
	connected atomic.Bool // a relay carrier is up: set by a successful prepare, cleared when the carrier ends
	prepares  atomic.Int32
	restuns   atomic.Int32
	mu        sync.Mutex
	published []*tailcfg.DERPRegion
	silent    []string     // addresses that swallow every packet: an attempt there ends with its context
	reached   string       // where the last attempt that connected went
	cut       atomic.Int32 // the attempts there that were ended before their time
}

func (e *lateRelayEngine) SetRelayRegions(regions []*tailcfg.DERPRegion) error {
	e.mu.Lock()
	e.published = regions
	e.mu.Unlock()
	return nil
}
func (e *lateRelayEngine) PrepareRelay(ctx context.Context, id tailcfg.DERPRegionID) error {
	e.prepares.Add(1)
	e.mu.Lock()
	silent := e.silent
	e.mu.Unlock()
	at := e.address(id)
	if slices.Contains(silent, at) {
		if <-ctx.Done(); errors.Is(ctx.Err(), context.Canceled) {
			e.cut.Add(1)
		}
		return ctx.Err()
	}
	if !e.reachable.Load() {
		return errors.New("relay did not answer")
	}
	e.connected.Store(true)
	if at != "" {
		e.mu.Lock()
		e.reached = at
		e.mu.Unlock()
	}
	return nil
}

// address is where the relay is published.
func (e *lateRelayEngine) address(id tailcfg.DERPRegionID) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, region := range e.published {
		if region.RegionID == id {
			return region.Nodes[0].IPv4
		}
	}
	return ""
}
func (e *lateRelayEngine) RelayTransport(tailcfg.DERPRegionID) string {
	if e.connected.Load() {
		return "derp_wss"
	}
	return ""
}
func (e *lateRelayEngine) ReSTUN(string) { e.restuns.Add(1) }

// A listener restored after a reboot starts before its relays are known or answer. Relays that arrive and come up
// later must be published, connected and re-STUNed within a bound; once connected the idle listener goes quiet
// again.
func TestRestoredListenerReachesRelaysThatArriveAfterStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, cfg, signer, _ := networkTestAuthority(t)
		now := time.Now().Unix()
		long := now + int64(relaylimits.MaxGrantLifetime/time.Second)
		cfg.IssuedAt, cfg.ExpiresAt, cfg.Peers[0].Scopes[0].ExpiresAt = now, now+3600, long
		if err := a.Apply(t.Context(), networkToken(t, signer, cfg)); err != nil {
			t.Fatal(err)
		}
		e := &lateRelayEngine{}
		a.mu.Lock()
		a.relay.mu.Lock()
		r := a.newRegionalRecoveryLocked()
		r.engine = e
		a.relay.recovery = r
		a.relay.mu.Unlock()
		a.mu.Unlock()
		ctx, cancel := context.WithCancel(t.Context())
		defer func() { cancel(); <-r.done }()
		// As PrepareRegional starts an unbound listener: the sweep and the one-time rendezvous.
		go r.run(ctx)
		go r.prepareListener(ctx)
		go r.keepRelays(ctx)
		time.Sleep(10 * time.Second)

		node := RegionalNode{NodeID: "relay_late", NodeGeneration: 1, ProcessEpoch: "epoch_late", Region: "test", FailureDomain: "test", Roles: []string{"relay"}, Transports: []string{"derp_quic"}, EndpointHost: "relay.example.test", EndpointQUICPort: 443, State: "ready", ObservedAt: now, ExpiresAt: now + 3600, CapacityObservedAt: now}
		candidates := RegionalCandidates{Schema: "paperboat.regional-candidates.v1", Issuer: cfg.Issuer, Audience: "paperboat-regional-candidates", AccountID: cfg.Self.AccountID, EndpointID: cfg.Self.EndpointID, AuthorizationGeneration: cfg.Generation, Generation: 1, IssuedAt: now, ExpiresAt: long, Nodes: []RegionalNode{node}}
		if err := a.ApplyRegionalCandidates(t.Context(), regionalToken(t, signer, candidates)); err != nil {
			t.Fatal(err)
		}
		grant := func(node RegionalNode) string {
			g := peernetwork.RelayGrant{Version: 1, Issuer: cfg.Issuer, Audience: "paperboat-relay", IssuedAt: now, ExpiresAt: long, Generation: cfg.Generation, AccountID: cfg.Self.AccountID, EndpointID: cfg.Self.EndpointID, WireGuardPublicKey: cfg.Self.WireGuardPublicKey, CertificateFingerprint: cfg.Self.QUICCertificateFingerprint, QUICPublicKey: cfg.Self.QUICPublicKey, NodeID: node.NodeID, NodeGeneration: node.NodeGeneration, ProcessEpoch: node.ProcessEpoch}
			header, _ := json.Marshal(map[string]string{"alg": "EdDSA", "typ": "paperboat-relay-grant+jwt", "kid": "network_test"})
			body, _ := json.Marshal(g)
			signed := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(body)
			return signed + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(signer, []byte(signed)))
		}
		if err := a.ApplyRelayGrants(t.Context(), []string{grant(node)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		e.mu.Lock()
		published := len(e.published) == 1 && e.published[0].RegionID == regionalID(node.NodeID)
		e.mu.Unlock()
		if !published {
			t.Fatal("relays that arrived after the listener started were never published to its engine")
		}
		if e.prepares.Load() == 0 {
			t.Fatal("an unreachable relay was not retried")
		}

		e.reachable.Store(true)
		time.Sleep(30 * time.Second) // the per-relay backoff is at most 12 s
		synctest.Wait()
		if r.repair.Load() || e.restuns.Load() == 0 {
			t.Fatalf("relay came back but listener not recovered: repair=%v restuns=%d", r.repair.Load(), e.restuns.Load())
		}
		quiet := e.prepares.Load()
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if got := e.prepares.Load(); got != quiet {
			t.Fatalf("a connected idle listener kept probing: %d prepares in 5 min", got-quiet)
		}

		// A relay added while the listener idles on the first one is published and connected too; a renewal of the
		// same relay set stays quiet.
		if err := a.ApplyRelayGrants(t.Context(), []string{grant(node)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if got := e.prepares.Load(); got != quiet {
			t.Fatalf("an unchanged relay renewal woke the idle listener: %d prepares", got-quiet)
		}
		// The standing carrier ends (a refused re-admission during an outage latched it, and nothing redials a latched
		// carrier): the next refresh makes the parked listener connect again, then it goes quiet once more.
		e.connected.Store(false)
		if err := a.ApplyRelayGrants(t.Context(), []string{grant(node)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if e.prepares.Load() == quiet || !e.connected.Load() || r.repair.Load() {
			t.Fatalf("a listener whose relay connection ended did not connect again: %d prepares, connected=%v, repair=%v", e.prepares.Load()-quiet, e.connected.Load(), r.repair.Load())
		}
		quiet = e.prepares.Load()
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if got := e.prepares.Load(); got != quiet {
			t.Fatalf("a reconnected idle listener kept probing: %d prepares in 5 min", got-quiet)
		}
		added := node
		added.NodeID, added.ProcessEpoch = "relay_added", "epoch_added"
		candidates.Generation, candidates.Nodes = 2, []RegionalNode{node, added}
		if err := a.ApplyRegionalCandidates(t.Context(), regionalToken(t, signer, candidates)); err != nil {
			t.Fatal(err)
		}
		if err := a.ApplyRelayGrants(t.Context(), []string{grant(node), grant(added)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		e.mu.Lock()
		regions := len(e.published)
		e.mu.Unlock()
		if regions != 2 || e.prepares.Load() == quiet || r.repair.Load() {
			t.Fatalf("relay added while idle: published %d regions, %d prepares, repair=%v", regions, e.prepares.Load()-quiet, r.repair.Load())
		}

		// A relay that only changes its address, while its old connection still counts as alive, is published at the new one; the same
		// address again stays quiet.
		candidates.Generation, node.EndpointIPv4 = 3, "8.8.4.4"
		candidates.Nodes = []RegionalNode{node, added}
		if err := a.ApplyRegionalCandidates(t.Context(), regionalToken(t, signer, candidates)); err != nil {
			t.Fatal(err)
		}
		for round, moved := range []bool{true, false} {
			quiet = e.prepares.Load()
			if err := a.ApplyRelayGrants(t.Context(), []string{grant(node), grant(added)}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Second)
			synctest.Wait()
			at := e.address(regionalID(node.NodeID))
			if asked := e.prepares.Load() != quiet; at != "8.8.4.4" || asked != moved || r.repair.Load() {
				t.Fatalf("round %d after a relay's address changed: published at %q, connected to=%v, repair=%v", round, at, asked, r.repair.Load())
			}
		}

		// The relay moves again, and its old address swallows every packet. The attempt there ends with the list that names the new
		// address, not after its 5 s; the same list again does not end it.
		e.mu.Lock()
		e.silent = []string{"8.8.4.4"}
		e.mu.Unlock()
		e.connected.Store(false)
		apply := func() {
			if err := a.ApplyRelayGrants(t.Context(), []string{grant(node), grant(added)}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
			synctest.Wait()
		}
		apply()
		if apply(); e.cut.Load() != 0 {
			t.Fatal("an unchanged list ended the attempt under way")
		}
		candidates.Generation, node.EndpointIPv4 = 4, "8.8.4.5"
		candidates.Nodes = []RegionalNode{node, added}
		if err := a.ApplyRegionalCandidates(t.Context(), regionalToken(t, signer, candidates)); err != nil {
			t.Fatal(err)
		}
		if apply(); e.address(regionalID(node.NodeID)) != "8.8.4.5" || r.repair.Load() {
			t.Fatalf("1 s after the new address arrived the relay is at %q, repair=%v", e.address(regionalID(node.NodeID)), r.repair.Load())
		}
		time.Sleep(10 * time.Second)

		// Two moves, one soon after the other: the second list arrives while the sweep that the first one started waits for an address that
		// is silent already. That sweep ends well, with the other relay, and the newest address is connected to all the same.
		e.mu.Lock()
		e.silent = []string{"8.8.4.5", "8.8.4.6"}
		e.mu.Unlock()
		e.connected.Store(false)
		apply()
		for i, address := range []string{"8.8.4.6", "8.8.4.7"} {
			candidates.Generation, node.EndpointIPv4 = uint64(5+i), address
			candidates.Nodes = []RegionalNode{node, added}
			if err := a.ApplyRegionalCandidates(t.Context(), regionalToken(t, signer, candidates)); err != nil {
				t.Fatal(err)
			}
			if apply(); i == 0 && (e.address(regionalID(node.NodeID)) != address || !r.repair.Load()) {
				t.Fatalf("the sweep for the first move is not under way: the relay is at %q, repair=%v", e.address(regionalID(node.NodeID)), r.repair.Load())
			}
		}
		time.Sleep(20 * time.Second)
		synctest.Wait()
		e.mu.Lock()
		reached := e.reached
		e.mu.Unlock()
		if at := e.address(regionalID(node.NodeID)); at != "8.8.4.7" || reached != at || r.repair.Load() {
			t.Fatalf("after two moves the relay is published at %q and connected at %q, want 8.8.4.7, repair=%v", at, reached, r.repair.Load())
		}

		// A team's logins look for the machine at the added relay: it is asked again often enough that the connection, which ends after a
		// minute without a packet, stays, and only that one.
		added.Keep = true
		candidates.Generation, candidates.Nodes = 7, []RegionalNode{node, added}
		if err := a.ApplyRegionalCandidates(t.Context(), regionalToken(t, signer, candidates)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		quiet = e.prepares.Load()
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if got := e.prepares.Load() - quiet; got < 9 || got > 11 {
			t.Fatalf("a relay to keep was asked %d times in 5 min, want every 30 s", got)
		}

		// The home too: the engine's own choice may be another relay, and then it would end this connection.
		a.relay.mu.Lock()
		a.relay.probes = homeProbes{at: time.Now(), preferred: node.NodeID}
		a.relay.mu.Unlock()
		quiet = e.prepares.Load()
		time.Sleep(4 * time.Minute)
		synctest.Wait()
		if got := e.prepares.Load() - quiet; got < 15 || got > 18 {
			t.Fatalf("the home and a relay to keep were asked %d times in 4 min, want each every 30 s", got)
		}
		// A network change ends the connection: it is back before the next ping is due.
		quiet = e.prepares.Load()
		e.connected.Store(false)
		time.Sleep(11 * time.Second)
		synctest.Wait()
		if !e.connected.Load() || e.prepares.Load() == quiet {
			t.Fatal("the home's ended connection was not noticed")
		}
	})
}
