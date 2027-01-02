package peerquic_test

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/peerquic"
)

// outageConn loses every packet it sends while there is no network.
type outageConn struct {
	net.PacketConn
	down atomic.Bool
	sent chan time.Time // tries while there is no network
}

func (c *outageConn) WriteTo(p []byte, to net.Addr) (int, error) {
	if !c.down.Load() {
		return c.PacketConn.WriteTo(p, to)
	}
	select {
	case c.sent <- time.Now():
	default:
	}
	return len(p), nil
}

// A machine that prints while there is no network sends less and less often. It goes on as soon as it hears the computer again, not at
// its own next try, which is as far away as the outage was long.
func TestOutputGoesOnWhenTheNetworkIsBack(t *testing.T) {
	const (
		rare  = 5 * time.Second // the machine's tries are this far apart when the network comes back
		bound = 3 * time.Second
	)
	clientTLS, serverTLS := probeTLSConfigs(t)
	sockets := make([]*outageConn, 2)
	for i := range sockets {
		udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer udp.Close()
		sockets[i] = &outageConn{PacketConn: udp, sent: make(chan time.Time, 4096)}
	}
	computer, machine := sockets[0], sockets[1]
	config := peerquic.DevelopmentSessionConfig(peerquic.ClassInteractive)
	listener, err := peerquic.ListenPacket(&restartPacketSocket{machine, computer.LocalAddr()}, serverTLS, config)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	client, err := peerquic.DialPacket(ctx, &restartPacketSocket{computer, machine.LocalAddr()}, clientTLS, config)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	typing, err := client.Connection.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := typing.Write([]byte("k")); err != nil {
		t.Fatal(err)
	}
	terminal, err := server.Connection.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// arrivals reports when something came in at stream.
	arrivals := func(stream io.Reader) <-chan time.Time {
		at := make(chan time.Time, 65536)
		go func() {
			buffer := make([]byte, 4096)
			for {
				if _, err := stream.Read(buffer); err != nil {
					return
				}
				at <- time.Now()
			}
		}()
		return at
	}
	every := func(interval time.Duration, stream io.Writer, size int) {
		go func() {
			for ctx.Err() == nil {
				if _, err := stream.Write(make([]byte, size)); err != nil {
					return
				}
				time.Sleep(interval)
			}
		}()
	}
	keys, output := arrivals(terminal), arrivals(typing)
	every(100*time.Millisecond, typing, 1)
	every(20*time.Millisecond, terminal, 600)
	after := func(what string, arrived <-chan time.Time, since time.Time) time.Duration {
		t.Helper()
		for {
			select {
			case at := <-arrived:
				if at.After(since) {
					return at.Sub(since)
				}
			case <-ctx.Done():
				t.Fatalf("%s never went on after the network was back", what)
			}
		}
	}
	after("output", output, time.Now())

	computer.down.Store(true)
	machine.down.Store(true)
	began, last := time.Now(), time.Now()
	for apart := time.Duration(0); apart < rare; {
		select {
		case at := <-machine.sent:
			apart, last = at.Sub(last), at
		case <-ctx.Done():
			t.Fatal("the machine's tries did not get rarer")
		}
	}
	computer.down.Store(false)
	machine.down.Store(false)
	back := time.Now()
	heard := after("typing", keys, back)
	wentOn := after("output", output, back)
	t.Logf("after %s without network the machine heard the computer %s after the network was back, and its output went on after %s", back.Sub(began).Round(time.Millisecond), heard.Round(time.Millisecond), wentOn.Round(time.Millisecond))
	if wentOn > bound {
		t.Fatalf("output went on %s after the network was back, %s after the machine heard the computer again", wentOn.Round(time.Millisecond), (wentOn - heard).Round(time.Millisecond))
	}
}
