package peerquic_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/peertransport/peerquic"
)

// outagePackets loses what its side sends while the network is gone, and keeps when that side last tried.
type outagePackets struct {
	restartPacketSocket
	gone  atomic.Bool
	tried atomic.Int64 // Unix nanoseconds
}

func (p *outagePackets) WriteTo(packet []byte, to net.Addr) (int, error) {
	if p.gone.Load() {
		p.tried.Store(time.Now().UnixNano())
		return len(packet), nil
	}
	return p.restartPacketSocket.WriteTo(packet, to)
}

// A stream that was under way goes on by itself after an outage, on the connection it has. The network returns right after
// its sender tried in vain: the longest wait there is until the next try, which without a limit is as long as the outage.
func TestRunningStreamGoesOnSoonAfterALongOutage(t *testing.T) {
	for name, fromMachine := range map[string]bool{"a command's output": true, "a transfer to the machine": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			clientTLS, serverTLS := probeTLSConfigs(t)
			var sockets [2]*outagePackets
			for i := range sockets {
				udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer udp.Close()
				sockets[i] = &outagePackets{restartPacketSocket: restartPacketSocket{PacketConn: udp}}
			}
			from, to := sockets[0], sockets[1]
			from.remote, to.remote = to.LocalAddr(), from.LocalAddr()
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
			// until waits for at to be later than since.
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
			took := time.Since(back)
			t.Logf("the stream went on %s after the network was back", took.Round(time.Millisecond))
			if took > 12*time.Second {
				t.Fatal("want at most 12 s: one wait between two tries is at most 10 s")
			}
		})
	}
}
