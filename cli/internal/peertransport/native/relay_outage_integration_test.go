package native_test

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/tailnet"
	"github.com/paperboat-oss/paperboat/shared/derpquic"

	"tailscale.com/envknob"
)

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
	roots := x509.NewCertPool()
	sockets, relays := map[string]*droppingPacketConn{}, map[string]*derpquic.Server{}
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
	nodes := func(ids ...string) (nodes []tailnet.RegionalNode) {
		now := time.Now().UTC().Truncate(time.Second)
		for _, id := range ids {
			nodes = append(nodes, tailnet.RegionalNode{NodeID: id, NodeGeneration: 1, ProcessEpoch: "epoch", Region: "test", FailureDomain: id, Roles: []string{"relay"}, Transports: []string{"derp_quic"},
				EndpointHost: "127.0.0.1", EndpointQUICPort: uint16(sockets[id].LocalAddr().(*net.UDPAddr).Port), State: "ready", ObservedAt: now.Unix(), ExpiresAt: now.Add(2 * time.Minute).Unix(), CapacityObservedAt: now.Unix()})
		}
		return nodes
	}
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
