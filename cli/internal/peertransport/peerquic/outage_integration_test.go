package peerquic_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/peerquic"
	"github.com/paperboat-oss/paperboat/shared/diagnosticlog"
)

// outagePackets loses what its side sends while the network is gone, and keeps when that side last tried.
type outagePackets struct {
	peerquic.PacketSocket
	gone  atomic.Bool
	tried atomic.Int64 // Unix nanoseconds
}

func (p *outagePackets) WriteTo(packet []byte, to net.Addr) (int, error) {
	if p.gone.Load() {
		p.tried.Store(time.Now().UnixNano())
		return len(packet), nil
	}
	time.Sleep(time.Millisecond) // the test's clock stands still otherwise, and no round trip is that short
	return p.PacketSocket.WriteTo(packet, to)
}

// A stream that was under way goes on by itself after an outage, on the connection it has. The network returns right after
// its sender tried in vain: the longest wait there is until the next try, which without a limit is as long as the outage.
func TestRunningStreamGoesOnSoonAfterALongOutage(t *testing.T) {
	_ = diagnosticlog.Flush(t.Context()) // start the log worker outside the bubble
	for name, fromMachine := range map[string]bool{"a command's output": true, "a transfer to the machine": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testStreamAfterALongOutage(t, fromMachine) })
		})
	}
}

func testStreamAfterALongOutage(t *testing.T, fromMachine bool) {
	defer time.Sleep(time.Second) // runs last: what still sends ends before the test's clock stops
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	clientTLS, serverTLS := probeTLSConfigs(t)
	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()
	from, to := &outagePackets{PacketSocket: pipeSocket(t, clientConn)}, &outagePackets{PacketSocket: pipeSocket(t, serverConn)}
	config := peerquic.DevelopmentSessionConfig(peerquic.ClassInteractive)
	listener, err := peerquic.ListenPacket(to, serverTLS, config)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	sender, err := peerquic.DialPacket(ctx, from, clientTLS, config)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	receiver, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	if fromMachine {
		sender, receiver, from, to = receiver, sender, to, from
	}

	output, err := sender.Connection.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for data := make([]byte, 8<<10); ; time.Sleep(5 * time.Millisecond) {
			if _, err := output.Write(data); err != nil {
				return
			}
		}
	}()
	input, err := receiver.Connection.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var arrived atomic.Int64
	go func() {
		for buffer := make([]byte, 32<<10); ; {
			if _, err := input.Read(buffer); err != nil {
				return
			}
			arrived.Store(time.Now().UnixNano())
		}
	}()
	// until waits for at to be since or later.
	until := func(at *atomic.Int64, since time.Time) {
		for at.Load() < since.UnixNano() {
			if err := context.Cause(ctx); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Millisecond)
		}
	}

	until(&arrived, time.Now())
	from.gone.Store(true)
	time.Sleep(200 * time.Millisecond) // what was under way is acknowledged: nothing else can wake the sender later
	to.gone.Store(true)
	until(&from.tried, time.Now().Add(16*time.Second))
	from.gone.Store(false)
	to.gone.Store(false)
	back := time.Now()
	until(&arrived, back)
	if took := time.Since(back); took > 10*time.Second+100*time.Millisecond {
		t.Fatalf("the stream went on %s after the network was back, want the 10 s between two tries at most", took)
	}
}
