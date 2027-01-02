package native_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/nativeprivate"
	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/native"
	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/peerquic"
	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/streamauth"
	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/tailnet"
	"tailscale.com/tstest/integration"
)

// silentMachine is a machine whose flows go silent one by one: nothing in, nothing out, nothing closed, as after kill -9.
type silentMachine struct {
	flows      atomic.Int32
	silent     atomic.Int32 // flows up to this ordinal are silent
	unadmitted atomic.Bool  // streams opened now are read and never answered
	asks       atomic.Int64 // how long streams opened now wait for their admission, in nanoseconds
	talks      atomic.Bool  // the next stream is written to without end
	lost       atomic.Int64 // when a silent flow last tried to send, in Unix nanoseconds
	// openPrivate opens a private TCP stream; the other opens are terminals.
	openPrivate func(context.Context) (net.Conn, error)
}

type silentPackets struct {
	peerquic.PacketSocket
	machine *silentMachine
	ordinal int32
}

func (p silentPackets) muted() bool { return p.ordinal <= p.machine.silent.Load() }

func (p silentPackets) ReadFrom(buffer []byte) (int, net.Addr, error) {
	for {
		count, from, err := p.PacketSocket.ReadFrom(buffer)
		if err != nil || !p.muted() {
			return count, from, err
		}
	}
}

func (p silentPackets) WriteTo(packet []byte, to net.Addr) (int, error) {
	if p.muted() {
		p.machine.lost.Store(time.Now().UnixNano())
		return len(packet), nil
	}
	return p.PacketSocket.WriteTo(packet, to)
}

// serve echoes every stream. The first byte of a stream is the high byte of its header's length, zero, which echoed is
// the host's admission.
func (m *silentMachine) serve(t *testing.T, ctx context.Context, socket peerquic.PacketSocket, serverTLS *tls.Config) {
	defer socket.Close()
	defer context.AfterFunc(ctx, func() { _ = socket.Close() })()
	listener, err := peerquic.ListenPacket(silentPackets{socket, m, m.flows.Add(1)}, serverTLS, peerquic.DevelopmentSessionConfig(peerquic.ClassInteractive))
	if err != nil {
		t.Errorf("the machine cannot listen: %v", err)
		return
	}
	defer listener.Close()
	session, err := listener.Accept(ctx)
	if err != nil {
		return
	}
	defer session.Close()
	for {
		stream, err := session.Connection.AcceptStream(ctx)
		if err != nil {
			return
		}
		if m.unadmitted.Load() {
			go func() { _, _ = io.Copy(io.Discard, stream) }()
			continue
		}
		if m.talks.CompareAndSwap(true, false) {
			go func() {
				for output := make([]byte, 8<<10); ; time.Sleep(5 * time.Millisecond) {
					if _, err := stream.Write(output); err != nil {
						return
					}
				}
			}()
			continue
		}
		go func() {
			time.Sleep(time.Duration(m.asks.Load()))
			_, _ = io.Copy(stream, stream)
		}()
	}
}

func startSilentMachine(t *testing.T) (context.Context, *silentMachine, *native.Owner, func(context.Context) (net.Conn, error)) {
	t.Helper()
	t.Setenv("IN_TS_TEST", "true")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	regions := integration.RunDERPAndSTUN(t, func(string, ...any) {}, "127.0.0.1")
	public, signer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, clientFingerprint := testTLS(t, "cli")
	serverTLS, serverFingerprint := testTLS(t, "machine")
	serverTLS.ClientAuth = tls.RequireAnyClientCert
	serverTLS.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) != 1 {
			return errors.New("missing fixture client certificate")
		}
		if fingerprint := sha256.Sum256(state.PeerCertificates[0].Raw); hex.EncodeToString(fingerprint[:]) != clientFingerprint {
			return errors.New("wrong fixture client certificate")
		}
		return nil
	}
	client := tailnet.NetworkBinding{AccountID: "account_test", EndpointID: "cli_test", Role: "cli", EndpointGeneration: 1, QUICCertificateFingerprint: clientFingerprint, VirtualAddress: "fd7a:115c:a1e0::1"}
	host := tailnet.NetworkBinding{AccountID: "account_test", EndpointID: "machine_test", Role: "machine", MachineID: "machine_test", EndpointGeneration: 1, MachineGeneration: 1, QUICCertificateFingerprint: serverFingerprint, VirtualAddress: "fd7a:115c:a1e0::2"}
	sender := testAuthority(t, client, testKeys{"native_test": public})
	receiver := testAuthority(t, host, testKeys{"native_test": public})
	client.WireGuardPublicKey, client.KeyGeneration = prepareBinding(t, sender)
	host.WireGuardPublicKey, host.KeyGeneration = prepareBinding(t, receiver)
	now := time.Now().Unix()
	applyTestConfiguration(t, sender, signer, testConfiguration(now, 1, client, host, "dial"))
	applyTestConfiguration(t, receiver, signer, testConfiguration(now, 1, host, client, "accept"))
	server, err := receiver.Listen(regions.Regions[1])
	if err != nil {
		t.Fatal(err)
	}
	machine := &silentMachine{}
	var workers sync.WaitGroup
	workers.Go(func() {
		for {
			socket, err := server.Accept(ctx)
			if err != nil {
				return
			}
			workers.Go(func() { machine.serve(t, ctx, socket, serverTLS) })
		}
	})
	t.Cleanup(func() { cancel(); _ = server.Close(); workers.Wait() })
	owner, err := native.NewOwner(native.Config{Authority: sender, TLS: clientTLS})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	address := server.Address()
	on := func(open func(context.Context, *native.Session) (net.Conn, error)) func(context.Context) (net.Conn, error) {
		return func(ctx context.Context) (net.Conn, error) {
			session, err := owner.DialShared(ctx, address, "machine_test", peerquic.ClassInteractive)
			if err != nil {
				return nil, err
			}
			stream, err := open(ctx, session)
			if err != nil {
				_ = session.Close()
			}
			return stream, err
		}
	}
	machine.openPrivate = on(func(ctx context.Context, session *native.Session) (net.Conn, error) {
		expires := time.Now().Add(time.Minute)
		target, _ := json.Marshal(nativeprivate.Binding{Schema: nativeprivate.SchemaV1, ResourceKind: "tunnel", ResourceID: "tun_native", ResourceGeneration: 1, RouteID: "route_native", RouteGeneration: 1, TargetGeneration: 1, OwnerEndpointID: "machine_test", Protocol: "tcp", TargetScheme: "tcp", TargetAddress: "127.0.0.1:5432", ExpiresAt: expires})
		header, err := streamauth.NewNativePrivate("operation_silent", "private_tcp", "stream_silent", "credential_private_tcp", expires, 1<<20, target)
		if err != nil {
			return nil, err
		}
		return session.OpenAuthorized(ctx, header, "grant_test", "private_access")
	})
	return ctx, machine, owner, on(func(ctx context.Context, session *native.Session) (net.Conn, error) {
		return openAdmissionStream(ctx, session, "silent")
	})
}

// drainEcho reads what the echo still holds of the header, then checks that the stream carries value both ways.
func drainEcho(t *testing.T, stream net.Conn, value string) {
	t.Helper()
	if err := stream.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte(value)); err != nil {
		t.Fatalf("write %s: %v", value, err)
	}
	var got []byte
	buffer := make([]byte, 1024)
	for len(got) < len(value) || string(got[len(got)-len(value):]) != value {
		count, err := stream.Read(buffer)
		if err != nil {
			t.Fatalf("read %s: %v", value, err)
		}
		got = append(got, buffer[:count]...)
	}
}

// A machine whose worker was killed with kill -9 must not keep new commands on the dead connection.
func TestNativeOpenOnASilentAssociationMovesToANewOne(t *testing.T) {
	ctx, machine, _, open := startSilentMachine(t)
	running, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()
	drainEcho(t, running, "before")
	machine.silent.Store(1)
	started := time.Now()
	attempt, cancel := context.WithTimeout(ctx, 9*time.Second) // inside the daemon's 10 s bound of one open
	defer cancel()
	_, err = open(attempt)
	var lost *native.ReconnectRequiredError
	if !errors.As(err, &lost) {
		t.Fatalf("an open on the silent association ended with %v after %s", err, time.Since(started))
	}
	next, err := open(attempt)
	if err != nil {
		t.Fatalf("the open after it: %v after %s", err, time.Since(started))
	}
	defer next.Close()
	drainEcho(t, next, "next")
	if got := machine.flows.Load(); got != 2 {
		t.Fatalf("%d connections, want the silent one and its replacement", got)
	}
	// The old association was not closed: were its worker alive after all, its streams would go on.
	machine.silent.Store(0)
	drainEcho(t, running, "after")
}

// A machine that is slow to admit a stream still acknowledges its packets: nothing is dialed and the open waits.
func TestNativeSlowAdmissionKeepsTheAssociation(t *testing.T) {
	ctx, machine, owner, open := startSilentMachine(t)
	running, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()
	machine.unadmitted.Store(true)
	attempt, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if _, err := open(attempt); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the unanswered open ended with %v, want its own deadline", err)
	}
	if got := machine.flows.Load(); got != 1 || owner.OpenSessions() != 1 {
		t.Fatalf("%d connections, %d held, want the one", got, owner.OpenSessions())
	}
	drainEcho(t, running, "after")
}

// Opens to a machine that is really gone share one replacement dial at a time, and the association is still the one in use
// when the machine answers again.
func TestNativeOpensToAnOfflineMachineShareOneReplacementDial(t *testing.T) {
	ctx, machine, _, open := startSilentMachine(t)
	running, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()
	machine.silent.Store(1 << 30)
	attempt, cancel := context.WithTimeout(ctx, 6800*time.Millisecond) // one replacement dial: 4 s of silence, 2.5 s bound
	defer cancel()
	var opens sync.WaitGroup
	for range 8 {
		opens.Go(func() {
			if stream, err := open(attempt); err == nil {
				_ = stream.Close()
				t.Error("an open to an offline machine succeeded")
			}
		})
	}
	opens.Wait()
	// One dial makes a flow per handshake attempt: the first ends after 1 s, the second with the dial.
	if got := machine.flows.Load() - 1; got < 1 || got > 3 {
		t.Fatalf("8 opens made %d connection attempts, want those of one dial", got)
	}
	machine.silent.Store(0)
	drainEcho(t, running, "back")
	again, err := open(ctx)
	if err != nil {
		t.Fatalf("an open once the machine is back: %v", err)
	}
	_ = again.Close()
}

// loseNetwork cuts the machine off while it sends output and returns right after it tried to send in vain, more than 8 s
// later: its next try is then at least as far away again. The stream the output is on ends with the test.
func (m *silentMachine) loseNetwork(t *testing.T, ctx context.Context, open func(context.Context) (net.Conn, error)) {
	t.Helper()
	m.talks.Store(true)
	running, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = running.Close() })
	go func() { _, _ = io.Copy(io.Discard, running) }()
	time.Sleep(300 * time.Millisecond)
	m.silent.Store(1 << 30)
	gone := time.Now()
	for m.lost.Load() < gone.Add(8500*time.Millisecond).UnixNano() {
		if err := ctx.Err(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
}

// reopen opens as a terminal does: again when the association it was on is replaced.
func reopen(ctx context.Context, open func(context.Context) (net.Conn, error)) (net.Conn, error) {
	for {
		stream, err := open(ctx)
		var lost *native.ReconnectRequiredError
		if !errors.As(err, &lost) {
			return stream, err
		}
	}
}

// After an outage the machine acknowledges what it gets but waits with its own data, up to as long again as the outage.
func TestNativeOpenAfterAnOutageDoesNotWaitForTheMachinesNextTry(t *testing.T) {
	ctx, machine, _, open := startSilentMachine(t)
	machine.loseNetwork(t, ctx, open)
	machine.silent.Store(0)
	attempt, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	started := time.Now()
	stream, err := reopen(attempt, open)
	if err != nil {
		t.Fatalf("no stream %s after the network was back: %v", time.Since(started), err)
	}
	defer stream.Close()
	drainEcho(t, stream, "back")
}

// A machine whose data arrives again after an outage is not stuck: an open it is slow to admit waits for it.
func TestNativeSlowAdmissionAfterAnOutageKeepsTheAssociation(t *testing.T) {
	ctx, machine, owner, open := startSilentMachine(t)
	running, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()
	drainEcho(t, running, "before")
	machine.silent.Store(1)
	time.Sleep(9 * time.Second)
	machine.silent.Store(0)
	drainEcho(t, running, "back")
	machine.unadmitted.Store(true)
	attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := open(attempt); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the unanswered open ended with %v, want its own deadline", err)
	}
	if got := machine.flows.Load(); got != 1 || owner.OpenSessions() != 1 {
		t.Fatalf("%d connections, %d held, want the one", got, owner.OpenSessions())
	}
}

// A machine whose connection to Paperboat went with the network asks it before it admits a stream. An idle machine holds
// nothing back: the streams wait for that on the connection they have. A private TCP stream is not opened a second time.
func TestNativeAdmissionThatAsksPaperboatAfterAnOutageKeepsTheAssociation(t *testing.T) {
	ctx, machine, owner, open := startSilentMachine(t)
	running, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()
	drainEcho(t, running, "before")
	time.Sleep(200 * time.Millisecond) // idle: the echo is acknowledged, or the machine sends it again, which is data
	machine.silent.Store(1)
	time.Sleep(9 * time.Second)
	machine.silent.Store(0)
	machine.asks.Store(int64(tailnet.CatchUpTimeout))
	attempt, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	var opens sync.WaitGroup
	for kind, open := range map[string]func(context.Context) (net.Conn, error){"terminal": open, "private TCP": machine.openPrivate} {
		opens.Go(func() {
			stream, err := open(attempt)
			if err != nil {
				t.Errorf("%s: %v", kind, err)
				return
			}
			_ = stream.Close()
		})
	}
	opens.Wait()
	if got := machine.flows.Load(); got != 1 || owner.OpenSessions() != 1 {
		t.Fatalf("%d connections, %d held, want the one", got, owner.OpenSessions())
	}
}

// Only a terminal is opened again when it leaves the connection early. A private TCP stream waits as long as the machine
// needs to ask Paperboat for its access, also one whose first packet the outage took, and also when a terminal leaves.
func TestNativePrivateTCPAfterAnOutageWaitsForASlowAdmission(t *testing.T) {
	ctx, machine, _, open := startSilentMachine(t)
	running, err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()
	drainEcho(t, running, "before")
	time.Sleep(200 * time.Millisecond) // idle, as above
	machine.silent.Store(1)
	machine.asks.Store(int64(4 * time.Second))
	attempt, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var opens sync.WaitGroup
	start := func(kind string, open func() (net.Conn, error)) {
		opens.Go(func() {
			stream, err := open()
			if err != nil {
				t.Errorf("%s: %v", kind, err)
				return
			}
			_ = stream.Close()
		})
	}
	private := func() (net.Conn, error) { return machine.openPrivate(attempt) }
	time.Sleep(8500 * time.Millisecond)
	start("private TCP during the outage", private)
	time.Sleep(500 * time.Millisecond)
	machine.silent.Store(0)
	start("private TCP after the outage", private)
	start("terminal", func() (net.Conn, error) { return reopen(attempt, open) })
	opens.Wait()
	if got := machine.flows.Load(); got != 2 {
		t.Fatalf("%d connections, want the first one and the terminal's new one", got)
	}
}
