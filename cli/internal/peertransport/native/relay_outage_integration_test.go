package native_test

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/config"
	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/native"
	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/tailnet"
	"github.com/paperboat-oss/paperboat/cli/internal/shorttemp"
	"github.com/paperboat-oss/paperboat/shared/derpquic"

	"tailscale.com/envknob"
	"tailscale.com/tailcfg"
)

// outageRelays starts two relays that are not linked with each other. A socket can be made to lose everything; nodes lists relays as the server does.
func outageRelays(t *testing.T, pub ed25519.PublicKey) (roots *x509.CertPool, sockets map[string]*droppingPacketConn, relays map[string]*derpquic.Server, nodes func(ids ...string) []tailnet.RegionalNode) {
	t.Helper()
	roots = x509.NewCertPool()
	sockets, relays = map[string]*droppingPacketConn{}, map[string]*derpquic.Server{}
	for _, id := range []string{"other-relay", "home-relay"} {
		relayTLS, _ := testTLS(t, "localhost")
		leaf, err := x509.ParseCertificate(relayTLS.Certificates[0].Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		roots.AddCert(leaf)
		udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		relay, err := derpquic.NewServer(derpquic.Verifier{Issuer: "https://api.example.test", NodeID: id, NodeGeneration: 1, ProcessEpoch: "epoch", Keys: map[string]ed25519.PublicKey{"native_test": pub}})
		if err != nil {
			t.Fatal(err)
		}
		socket := &droppingPacketConn{PacketConn: udp, sources: map[string]bool{}}
		relays[id], sockets[id] = relay, socket
		ctx, stop := context.WithCancel(context.Background())
		served := make(chan error, 1)
		go func() { served <- relay.Serve(ctx, socket, relayTLS) }()
		t.Cleanup(func() { stop(); _ = relay.Close(); _ = udp.Close(); <-served; relay.Wait() })
	}
	return roots, sockets, relays, func(ids ...string) (nodes []tailnet.RegionalNode) {
		now := time.Now().UTC().Truncate(time.Second)
		for _, id := range ids {
			nodes = append(nodes, tailnet.RegionalNode{NodeID: id, NodeGeneration: 1, ProcessEpoch: "epoch", Region: "test", FailureDomain: id, Roles: []string{"relay"}, Transports: []string{"derp_quic"},
				EndpointHost: "127.0.0.1", EndpointQUICPort: uint16(sockets[id].LocalAddr().(*net.UDPAddr).Port), State: "ready", ObservedAt: now.Unix(), ExpiresAt: now.Add(2 * time.Minute).Unix(), CapacityObservedAt: now.Unix()})
		}
		return nodes
	}
}

// A command during an outage of the relay both machines use is sent to another relay the computer has, which the machine is not on.
// Once the relay is back the next command must go there again, after every outage, and not to the other one for as long as a reply
// route lasts. When the machine is on the other relay too, a command gets through there during the outage.
func TestNativeCommandDuringARelayOutageDoesNotKeepTheWrongRelay(t *testing.T) {
	t.Run("the machine is on one relay", func(t *testing.T) { testCommandDuringRelayOutage(t, "home-relay") })
	t.Run("the machine is on both", func(t *testing.T) { testCommandDuringRelayOutage(t, "home-relay", "other-relay") })
}

func testCommandDuringRelayOutage(t *testing.T, machineRelays ...string) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	t.Setenv("IN_TS_TEST", "true")
	envknob.SetenvForTest(t, "TS_DEBUG_ALWAYS_USE_DERP", "true")
	pub, signer, _ := ed25519.GenerateKey(nil)
	roots, sockets, relays, nodes := outageRelays(t, pub)
	m := newUpdatedMachine(t, pub, signer, roots, nodes("other-relay", "home-relay"))
	m.home, m.endpoints = "home-relay", []string{"192.0.2.10:41641"} // an address that never answers
	machine, _ := m.serve(1, nodes(machineRelays...))
	generation := uint64(1)
	renew := func() { // the grants last a minute
		generation++
		m.issued = time.Now().UTC().Truncate(time.Second)
		m.tell(machine, generation, nodes(machineRelays...))
		m.tell(m.clientAuthority, generation, nodes("other-relay", "home-relay"))
	}
	command := func(within time.Duration) error {
		stream, err := m.open(within)
		if err != nil {
			return err
		}
		defer stream.Close()
		return m.answers(stream, within)
	}
	chosen := func(want string, within time.Duration) {
		t.Helper()
		for began := time.Now(); m.clientAuthority.RegionalStatus().NodeID != want; time.Sleep(50 * time.Millisecond) {
			if time.Since(began) > within {
				t.Fatalf("the computer's relay is %q after %s, want %q", m.clientAuthority.RegionalStatus().NodeID, within, want)
			}
		}
	}
	// reaches repeats a command until one gets through.
	reaches := func(within time.Duration) error {
		began := time.Now()
		err := command(5 * time.Second)
		for err != nil && time.Since(began) < within {
			err = command(5 * time.Second)
		}
		return err
	}
	both := len(machineRelays) > 1
	renew()
	if err := command(20 * time.Second); err != nil {
		t.Fatalf("before the outage: %v", err)
	}
	for outage := range 2 {
		if !both {
			chosen("home-relay", 20*time.Second)
		}
		renew()
		sockets["home-relay"].drop.Store(true)
		if both {
			if err := reaches(20 * time.Second); err != nil {
				t.Fatalf("outage %d: no command reached the machine through the relay that is left: %v", outage+1, err)
			}
		} else {
			chosen("", 30*time.Second)
			if command(5*time.Second) == nil {
				t.Fatal("a command reached the machine without its relay")
			}
		}
		renew()
		sockets["home-relay"].drop.Store(false)
		back, astray := time.Now(), relays["other-relay"].Snapshot().DroppedBy[derpquic.DroppedUnauthorized]
		if err := reaches(20 * time.Second); err != nil {
			t.Fatalf("outage %d: no command reached the machine in the %s its relay is back, which the computer has chosen again (%q); the other relay got %d packets for it meanwhile: %v", outage+1, time.Since(back).Round(time.Second),
				m.clientAuthority.RegionalStatus().NodeID, relays["other-relay"].Snapshot().DroppedBy[derpquic.DroppedUnauthorized]-astray, err)
		}
		t.Logf("outage %d: a command reached the machine %s after its relay was back", outage+1, time.Since(back).Round(100*time.Millisecond))
	}
}

// outageFleet is a computer with both relays and terminals to this many machines, all with home-relay as their home. renew tells
// everyone the relays again, each machine its own ones; the grants last a minute.
func outageFleet(t *testing.T, count int, first ...[]string) (client *tailnet.Authority, terminals []*updatedMachine, home *droppingPacketConn, renew func(relays ...[]string)) {
	t.Helper()
	f := newFleet(t, count, false, first...)
	return f.client, f.terminals, f.sockets["home-relay"], f.renew
}

// fleet is outageFleet with what a test of machines that change their relay needs.
type fleet struct {
	client    *tailnet.Authority
	terminals []*updatedMachine
	sockets   map[string]*droppingPacketConn
	relays    map[string]*derpquic.Server
	lines     []*machineLine // each machine's, when watched
	homes     []string       // the home of each machine that the computer is told
	keep      bool           // machines stay connected to every relay they have
	renew     func(relays ...[]string)
}

func newFleet(t *testing.T, count int, watched bool, first ...[]string) *fleet {
	t.Helper()
	t.Setenv("IN_TS_TEST", "true")
	envknob.SetenvForTest(t, "TS_DEBUG_ALWAYS_USE_DERP", "true")
	pub, signer, _ := ed25519.GenerateKey(nil)
	roots, sockets, relays, nodes := outageRelays(t, pub)
	f := &fleet{sockets: sockets, relays: relays, keep: watched}
	type endpoint struct {
		binding   tailnet.NetworkBinding
		tls       *tls.Config
		authority *tailnet.Authority
		disco     string
	}
	start := func(name, role, address string) (e endpoint) {
		t.Helper()
		var fingerprint string
		e.tls, fingerprint = testTLS(t, name)
		e.binding = tailnet.NetworkBinding{AccountID: "fleet", EndpointID: name, Role: role, EndpointGeneration: 1, QUICCertificateFingerprint: fingerprint, VirtualAddress: address}
		if role == "machine" {
			e.binding.MachineID, e.binding.MachineGeneration = name, 1
		}
		if watched && role == "machine" {
			line := &machineLine{sockets: sockets}
			f.lines = append(f.lines, line)
			options := tailnet.AuthorityOptions{Store: config.ProfileStore{Path: shorttemp.Dir(t), Secrets: testSecrets{}}, Issuer: "https://api.example.test", Self: bindTestQUICKey(e.binding), Keys: testKeys{"native_test": pub}, TestOnlyDERPCarrier: line.wrap}
			var err error
			if e.authority, err = tailnet.NewAuthority(options); err != nil {
				t.Fatal(err)
			}
		} else {
			e.authority = testAuthority(t, e.binding, testKeys{"native_test": pub})
		}
		e.binding.WireGuardPublicKey, e.binding.KeyGeneration = prepareBinding(t, e.authority)
		var err error
		if e.disco, err = e.authority.DiscoveryPublicKey(); err != nil {
			t.Fatal(err)
		}
		return e
	}
	computer := start("fleet-client", "cli", "fd7a:115c:a1e0::90")
	var machines []endpoint
	for i := range count {
		f.homes = append(f.homes, "home-relay")
		machines = append(machines, start(fmt.Sprintf("fleet-machine-%d", i), "machine", fmt.Sprintf("fd7a:115c:a1e0::a%d", i)))
	}
	generation := uint64(0)
	f.renew = func(relays ...[]string) {
		t.Helper()
		generation++
		now := time.Now().UTC().Truncate(time.Second).Unix()
		all := testConfiguration(now, generation, computer.binding, machines[0].binding, "dial")
		all.Peers = nil
		for i, m := range machines {
			c := testConfiguration(now, generation, m.binding, computer.binding, "accept")
			applyTestConfiguration(t, m.authority, signer, c)
			own := nodes(relays[i]...)
			for j := range own {
				own[j].Keep = f.keep
			}
			applyRegionalAuthority(t, m.authority, signer, c, m.tls, m.disco, own)
			peers := testPeers(m.binding, "dial", now+300)
			peers[0].HomeRelay, peers[0].Endpoints = f.homes[i], []string{"192.0.2.10:41641"} // an address that never answers
			all.Peers = append(all.Peers, peers...)
		}
		applyTestConfiguration(t, computer.authority, signer, all)
		applyRegionalAuthority(t, computer.authority, signer, all, computer.tls, computer.disco, nodes("other-relay", "home-relay"))
	}
	f.renew(first...)
	owner := func(e endpoint) (*native.Owner, *tailcfg.DERPRegion) {
		t.Helper()
		regions, err := e.authority.ConfigureRegionalRelays(regionalTLS(e.tls, roots))
		if err != nil {
			t.Fatal(err)
		}
		owner, err := native.NewOwner(native.Config{Authority: e.authority, TLS: e.tls})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = owner.Close() })
		return owner, regions[0]
	}
	clientOwner, _ := owner(computer)
	for _, m := range machines {
		machineOwner, region := owner(m)
		startRelayEchoServer(t, machineOwner, m.authority, region)
		f.terminals = append(f.terminals, &updatedMachine{t: t, machine: m.binding, clientAuthority: computer.authority, clientOwner: clientOwner, served: m.authority})
	}
	f.client = computer.authority
	return f
}

// Terminals to five machines return at once after an outage of their only relay. Their commands went to the other relay meanwhile; each
// gets through within seconds all the same.
func TestNativeTerminalsToFiveMachinesReturnAtOnceAfterARelayOutage(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	home := []string{"home-relay"}
	client, terminals, relay, renew := outageFleet(t, 5, home, home, home, home, home)
	// returned is when a command reached each machine, tried again and again from now on.
	returned := func(within time.Duration) chan error {
		results := make(chan error, len(terminals))
		for i, m := range terminals {
			go func() {
				time.Sleep(time.Duration(i) * 300 * time.Millisecond)
				for began := time.Now(); ; {
					stream, err := m.open(5 * time.Second)
					if err == nil {
						err = m.answers(stream, 5*time.Second)
						_ = stream.Close()
					}
					if err == nil || time.Since(began) > within {
						results <- err
						return
					}
				}
			}()
		}
		return results
	}
	results := returned(20 * time.Second)
	for range terminals {
		if err := <-results; err != nil {
			t.Fatalf("before the outage: %v", err)
		}
	}
	relay.drop.Store(true)
	for began := time.Now(); client.RegionalStatus().NodeID != ""; time.Sleep(50 * time.Millisecond) {
		if time.Since(began) > 30*time.Second {
			t.Fatal("the computer still counts on the relay that is away")
		}
	}
	results = returned(40 * time.Second)
	time.Sleep(4 * time.Second)
	if len(results) != 0 {
		t.Fatal("a command reached a machine without its relay")
	}
	renew(home, home, home, home, home)
	relay.drop.Store(false)
	back := time.Now()
	for i := range terminals {
		err := <-results
		took := time.Since(back).Round(100 * time.Millisecond)
		if err != nil || took > 10*time.Second {
			t.Fatalf("machine %d of 5 was reached %s after its relay was back (%v), want within 10s", i+1, took, err)
		}
		t.Logf("machine %d of 5 was reached %s after its relay was back", i+1, took)
	}
}

// The only relay of a machine at rest dies, and the computer guesses it on the other one, which another machine confirms. Later the machine
// comes to that relay. It tells the computer nothing, because it has forgotten it (regionalPairIdle), and its signed home is still the dead
// relay: the next command finds it all the same.
func TestNativeMachineAtRestIsReachedOnTheRelayItWentToInAnOutage(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	both, home := []string{"other-relay", "home-relay"}, []string{"home-relay"}
	client, terminals, relay, renew := outageFleet(t, 2, both, home)
	command := func(i int) error {
		stream, err := terminals[i].open(5 * time.Second)
		if err != nil {
			return err
		}
		defer stream.Close()
		return terminals[i].answers(stream, 5*time.Second)
	}
	reach := func(what string, i int, within time.Duration) {
		t.Helper()
		began := time.Now()
		err := command(i)
		for err != nil && time.Since(began) < within {
			err = command(i)
		}
		took := time.Since(began).Round(100 * time.Millisecond)
		if err != nil || took > within {
			t.Fatalf("%s: machine %d was reached after %s (%v), want within %s", what, i, took, err, within)
		}
		t.Logf("%s: machine %d was reached after %s", what, i, took)
	}
	chosen := func(want string) {
		t.Helper()
		for began := time.Now(); client.RegionalStatus().NodeID != want; time.Sleep(50 * time.Millisecond) {
			if time.Since(began) > 30*time.Second {
				t.Fatalf("the computer's relay is %q, want %q", client.RegionalStatus().NodeID, want)
			}
		}
	}
	reach("before the outage", 0, 20*time.Second)
	reach("before the outage", 1, 20*time.Second)
	chosen("home-relay")
	rest := time.Now()
	renew(both, home)
	relay.drop.Store(true)
	chosen("")
	if command(1) == nil {
		t.Fatal("a command reached the machine without its relay")
	}
	reach("in the outage", 0, 20*time.Second)
	chosen("other-relay")
	for time.Since(rest) < 130*time.Second {
		time.Sleep(20 * time.Second)
		renew(both, home)
		reach("in the outage", 0, 20*time.Second)
	}
	renew(both, both)
	time.Sleep(8 * time.Second) // its look at the dead relay takes up to 5 s
	reach("after it changed its relay", 1, 5*time.Second)
}
