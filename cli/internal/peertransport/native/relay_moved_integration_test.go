package native_test

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/tailnet"
	"github.com/paperboat-oss/paperboat/shared/derpquic"

	"tailscale.com/envknob"
)

// relayAddress is one address of a relay, over QUIC and WebSocket. Once silent it takes everything and answers nothing.
type relayAddress struct {
	net.Listener
	udp         net.PacketConn
	silent      atomic.Bool
	first, last atomic.Pointer[time.Time] // packets that arrived here, also while silent
}

func newRelayAddress(t *testing.T) *relayAddress {
	t.Helper()
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = udp.Close(), tcp.Close() })
	return &relayAddress{Listener: tcp, udp: udp}
}

func (a *relayAddress) Accept() (net.Conn, error) {
	var held []net.Conn
	defer func() {
		for _, c := range held {
			_ = c.Close()
		}
	}()
	for {
		c, err := a.Listener.Accept()
		if err != nil || !a.silent.Load() {
			return c, err
		}
		held = append(held, c)
	}
}

func (a *relayAddress) seen() {
	now := time.Now()
	a.last.Store(&now)
	a.first.CompareAndSwap(nil, &now)
}

// since is the time from start to at, or "never".
func since(start time.Time, at *time.Time) string {
	if at == nil {
		return "never"
	}
	return at.Sub(start).Round(100 * time.Millisecond).String()
}

// relaySocket is one relay's socket over several addresses.
type relaySocket struct {
	net.PacketConn
	in   chan relayPacket
	done chan struct{}
	once sync.Once
}

type relayPacket struct {
	data []byte
	from relayPeer
}

type relayPeer struct {
	net.Addr
	at *relayAddress
}

func newRelaySocket(addresses ...*relayAddress) *relaySocket {
	s := &relaySocket{PacketConn: addresses[0].udp, in: make(chan relayPacket, 256), done: make(chan struct{})}
	for _, a := range addresses {
		go func() {
			buffer := make([]byte, 4096)
			for {
				n, from, err := a.udp.ReadFrom(buffer)
				if err != nil {
					return
				}
				a.seen()
				if a.silent.Load() {
					continue
				}
				select {
				case s.in <- relayPacket{append([]byte(nil), buffer[:n]...), relayPeer{from, a}}:
				case <-s.done:
					return
				}
			}
		}()
	}
	return s
}

func (s *relaySocket) ReadFrom(p []byte) (int, net.Addr, error) {
	select {
	case packet := <-s.in:
		return copy(p, packet.data), packet.from, nil
	case <-s.done:
		return 0, nil, net.ErrClosed
	}
}

func (s *relaySocket) WriteTo(p []byte, to net.Addr) (int, error) {
	peer := to.(relayPeer)
	if peer.at.silent.Load() {
		return len(p), nil
	}
	return peer.at.udp.WriteTo(p, peer.Addr)
}

// SetReadDeadline is how the relay ends its reads when it stops.
func (s *relaySocket) SetReadDeadline(at time.Time) error {
	if !at.IsZero() {
		s.once.Do(func() { close(s.done) })
	}
	return nil
}

// startRelayAt runs the relay id at addresses, over QUIC and WebSocket.
func startRelayAt(t *testing.T, pub ed25519.PublicKey, roots *x509.CertPool, id string, addresses ...*relayAddress) {
	t.Helper()
	relayTLS, _ := testTLS(t, "localhost")
	leaf, err := x509.ParseCertificate(relayTLS.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots.AddCert(leaf)
	relay, err := derpquic.NewServer(derpquic.Verifier{Issuer: "https://api.example.test", NodeID: id, NodeGeneration: 1, ProcessEpoch: "epoch", Keys: map[string]ed25519.PublicKey{"native_test": pub}})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range addresses {
		web := httptest.NewUnstartedServer(relay.WSSHandler())
		_ = web.Listener.Close()
		web.Listener = a
		web.TLS = &tls.Config{Certificates: relayTLS.Certificates, ClientAuth: tls.RequestClientCert, MinVersion: tls.VersionTLS13}
		web.StartTLS()
		t.Cleanup(web.Close)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- relay.Serve(ctx, newRelaySocket(addresses...), relayTLS) }()
	t.Cleanup(func() { stop(); _ = relay.Close(); <-served; relay.Wait() })
}

// relayNodeAt is what Paperboat lists for the relay id at address a.
func relayNodeAt(id string, a *relayAddress) tailnet.RegionalNode {
	now := time.Now().UTC().Truncate(time.Second)
	return tailnet.RegionalNode{NodeID: id, NodeGeneration: 1, ProcessEpoch: "epoch", Region: "test", FailureDomain: id, Roles: []string{"relay"}, Transports: []string{"derp_quic", "derp_wss"},
		EndpointHost: "127.0.0.1", EndpointQUICPort: uint16(a.udp.LocalAddr().(*net.UDPAddr).Port), EndpointTCPPort: uint16(a.Addr().(*net.TCPAddr).Port),
		State: "ready", ObservedAt: now.Unix(), ExpiresAt: now.Add(2 * time.Minute).Unix(), CapacityObservedAt: now.Unix()}
}

// A relay that changes its address and nothing else: the same process, keys and generation. Its old address falls silent without
// a close. Once a machine has accepted a configuration with the new address it uses that one and no longer the old one, whether its
// old connection still counts as alive then or is long dead, whether a computer used the machine just now or nobody has for so long
// that its relay loop rests, and a new command reaches it.
func TestNativeRelayChangesItsAddress(t *testing.T) {
	if testing.Short() {
		t.Skip("real DERP QUIC integration")
	}
	const (
		bound = 15 * time.Second
		renew = 20 * time.Second // the grants last a minute
		watch = 4 * time.Minute  // how long a failure is looked at
	)
	const (
		used    = 5 * time.Second
		resting = 130 * time.Second // a pair is kept for two minutes
		dead    = 70 * time.Second  // idle timeout 45 s, then the WebSocket is tried
	)
	type order struct {
		idle, silence time.Duration
		trying        bool // somebody runs commands from the moment the address falls silent
		another       bool // the computer may use another relay too, which the machine is not on
	}
	orders := map[string]order{
		"used and told at once":      {idle: used},
		"used and told when dead":    {idle: used, silence: dead},
		"used and told when at rest": {idle: used, silence: resting},
		"at rest and told at once":   {idle: resting},
		"at rest and told when dead": {idle: resting, silence: dead},
	}
	for late := range 5 { // a command gives up after ten seconds: the new address comes at each part of one
		silence := dead + time.Duration(2*late)*time.Second
		orders[fmt.Sprintf("trying and told %d s late", 2*late)] = order{idle: used, silence: silence, trying: true}
		orders[fmt.Sprintf("trying beside another relay and told %d s late", 2*late)] = order{idle: used, silence: silence, trying: true, another: true}
	}
	for name, c := range orders {
		t.Run(name, func(t *testing.T) {
			t.Setenv("IN_TS_TEST", "true")
			envknob.SetenvForTest(t, "TS_DEBUG_ALWAYS_USE_DERP", "true")
			pub, signer, _ := ed25519.GenerateKey(nil)
			roots := x509.NewCertPool()
			// Each side has its own addresses of the one relay, so what arrives shows which of them it uses.
			computerOld, machineOld, computerNew, machineNew := newRelayAddress(t), newRelayAddress(t), newRelayAddress(t), newRelayAddress(t)
			startRelayAt(t, pub, roots, "moved-relay", computerOld, machineOld, computerNew, machineNew)
			elsewhere := newRelayAddress(t)
			startRelayAt(t, pub, roots, "other-relay", elsewhere)
			at := func(a *relayAddress) []tailnet.RegionalNode {
				nodes := []tailnet.RegionalNode{relayNodeAt("moved-relay", a)}
				if c.another && (a == computerOld || a == computerNew) {
					nodes = append(nodes, relayNodeAt("other-relay", elsewhere))
				}
				return nodes
			}

			m := newUpdatedMachine(t, pub, signer, roots, at(computerOld))
			machine, _ := m.serve(1, at(machineOld))
			command := func(within time.Duration) error {
				stream, err := m.open(within)
				if err != nil {
					return err
				}
				defer stream.Close()
				return m.answers(stream, within)
			}
			if err := command(20 * time.Second); err != nil {
				t.Fatalf("before the move: %v", err)
			}
			generation, told := uint64(1), time.Now()
			tell := func(computerAt, machineAt *relayAddress) {
				generation, told = generation+1, time.Now()
				m.issued = told.UTC().Truncate(time.Second)
				m.tell(machine, generation, at(machineAt))
				m.tell(m.clientAuthority, generation, at(computerAt))
			}

			wait := func(d time.Duration) {
				for began := time.Now(); time.Since(began) < d; time.Sleep(time.Second) {
					if time.Since(told) >= renew {
						tell(computerOld, machineOld)
					}
				}
			}
			wait(c.idle)
			computerOld.silent.Store(true)
			machineOld.silent.Store(true)
			through := make(chan time.Time, 1)
			try := func() {
				for t.Context().Err() == nil {
					if command(10*time.Second) == nil {
						through <- time.Now()
						return
					}
					time.Sleep(100 * time.Millisecond)
				}
			}
			if c.trying {
				go try()
			}
			wait(c.silence)
			tell(computerNew, machineNew)
			accepted := told
			if !c.trying {
				go try()
			}
			reached := ""
			for reached == "" && time.Since(accepted) < watch {
				select {
				case at := <-through:
					reached = since(accepted, &at)
				case <-time.After(time.Second):
					if time.Since(told) >= renew {
						tell(computerNew, machineNew)
					}
				}
			}
			for side, used := range map[string][2]*relayAddress{"computer": {computerOld, computerNew}, "machine": {machineOld, machineNew}} {
				first, last := used[1].first.Load(), used[0].last.Load()
				report := t.Logf
				if first == nil || first.Sub(accepted) > bound || last.Sub(accepted) > bound {
					report = t.Errorf
				}
				report("the %s accepted the relay's new address; it sent to the old one until %s after that and to the new one first after %s", side, since(accepted, last), since(accepted, first))
			}
			if reached == "" {
				t.Errorf("no command reached the machine within %s of the new configuration", watch)
			} else {
				t.Logf("a command reached the machine %s after the new configuration", reached)
			}
		})
	}
}
