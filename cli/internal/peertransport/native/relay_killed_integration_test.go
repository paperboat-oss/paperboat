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

// The only relay is killed, so it says nothing to its connections, and runs again on the same address after a second. An open
// terminal goes on at once. A machine at rest is reached once its next keepalive, at most 15 s later, has told it.
func TestNativeMachineIsReachedSoonAfterItsOnlyRelayWasKilled(t *testing.T) {
	t.Run("a terminal is open", func(t *testing.T) { testRelayKilled(t, true, 5*time.Second) })
	t.Run("the machine is at rest", func(t *testing.T) { testRelayKilled(t, false, 20*time.Second) })
}

func testRelayKilled(t *testing.T, terminal bool, limit time.Duration) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	t.Setenv("IN_TS_TEST", "true")
	envknob.SetenvForTest(t, "TS_DEBUG_ALWAYS_USE_DERP", "true")
	pub, signer, _ := ed25519.GenerateKey(nil)
	relayTLS, _ := testTLS(t, "localhost")
	leaf, err := x509.ParseCertificate(relayTLS.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	address := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	start := func() (relay *derpquic.Server, kill func()) {
		t.Helper()
		udp, err := net.ListenUDP("udp4", address)
		if err != nil {
			t.Fatal(err)
		}
		address = udp.LocalAddr().(*net.UDPAddr)
		relay, err = derpquic.NewServer(derpquic.Verifier{Issuer: "https://api.example.test", NodeID: "only-relay", NodeGeneration: 1, ProcessEpoch: "epoch", Keys: map[string]ed25519.PublicKey{"native_test": pub}})
		if err != nil {
			t.Fatal(err)
		}
		socket := &droppingPacketConn{PacketConn: udp, sources: map[string]bool{}}
		ctx, stop := context.WithCancel(context.Background())
		served := make(chan error, 1)
		go func() { served <- relay.Serve(ctx, socket, relayTLS) }()
		return relay, func() {
			socket.drop.Store(true) // its goodbye never leaves
			stop()
			_ = relay.Close()
			_ = udp.Close()
			<-served
			relay.Wait()
		}
	}
	relay, kill := start()
	nodes := func() []tailnet.RegionalNode {
		now := time.Now().UTC().Truncate(time.Second)
		return []tailnet.RegionalNode{{NodeID: "only-relay", NodeGeneration: 1, ProcessEpoch: "epoch", Region: "test", FailureDomain: "only-relay", Roles: []string{"relay"}, Transports: []string{"derp_quic"},
			EndpointHost: "127.0.0.1", EndpointQUICPort: uint16(address.Port), State: "ready", ObservedAt: now.Unix(), ExpiresAt: now.Add(2 * time.Minute).Unix(), CapacityObservedAt: now.Unix()}}
	}
	m := newUpdatedMachine(t, pub, signer, roots, nodes())
	machine, _ := m.serve(1, nodes())
	var open net.Conn
	if terminal {
		if open, err = m.open(20 * time.Second); err == nil {
			err = m.answers(open, 5*time.Second)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	for began := time.Now(); relay.Snapshot().Connections == 0; time.Sleep(20 * time.Millisecond) {
		if time.Since(began) > 20*time.Second {
			t.Fatal("the machine is not on its relay")
		}
	}
	m.issued = time.Now().UTC().Truncate(time.Second) // the grants last a minute
	m.tell(machine, 2, nodes())
	m.tell(m.clientAuthority, 2, nodes())
	time.Sleep(time.Second)

	killed := time.Now()
	kill()
	time.Sleep(time.Until(killed.Add(time.Second))) // the supervisor starts it again after a second
	_, kill = start()
	t.Cleanup(kill)
	if terminal {
		err = m.answers(open, 55*time.Second)
	} else {
		for err = context.DeadlineExceeded; err != nil && time.Since(killed) < 55*time.Second; {
			var stream net.Conn
			if stream, err = m.open(5 * time.Second); err == nil {
				err = m.answers(stream, 5*time.Second)
				_ = stream.Close()
			}
		}
	}
	took := time.Since(killed).Round(100 * time.Millisecond)
	if err != nil || took > limit {
		t.Fatalf("the machine answered %s after its relay was killed (%v), want within %s", took, err, limit)
	}
	t.Logf("the machine answered %s after its relay was killed", took)
}
