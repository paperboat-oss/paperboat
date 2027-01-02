package derpquic

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"tailscale.com/derp"
	"tailscale.com/types/key"
)

// regularPing is the time every regular caller gives a ping (regionalProbeTimeout in cli/internal/peertransport/tailnet).
const regularPing = 5 * time.Second

// quietLine forwards TCP connections to target. Those open when it goes quiet lose what they carry from then on and end for neither side.
type quietLine struct {
	net.Listener
	mu    sync.Mutex
	quiet *atomic.Bool // of the connections made since the last goQuiet
	conns []net.Conn
}

func newQuietLine(t *testing.T, target string) *quietLine {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &quietLine{Listener: ln, quiet: new(atomic.Bool)}
	t.Cleanup(func() {
		_ = ln.Close()
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, c := range l.conns {
			_ = c.Close()
		}
	})
	go func() {
		for {
			near, err := ln.Accept()
			if err != nil {
				return
			}
			far, err := net.Dial("tcp", target)
			if err != nil {
				_ = near.Close()
				continue
			}
			l.mu.Lock()
			l.conns = append(l.conns, near, far)
			quiet := l.quiet
			l.mu.Unlock()
			go forwardUntilQuiet(far, near, quiet)
			go forwardUntilQuiet(near, far, quiet)
		}
	}()
	return l
}

func forwardUntilQuiet(dst, src net.Conn, quiet *atomic.Bool) {
	b := make([]byte, 32<<10)
	for {
		n, err := src.Read(b)
		if quiet.Load() {
			if err != nil {
				return // the other side does not hear of this end either
			}
			continue
		}
		if n > 0 {
			_, _ = dst.Write(b[:n])
		}
		if err != nil {
			_ = dst.Close()
			return
		}
	}
}

func (l *quietLine) goQuiet() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.quiet.Store(true)
	l.quiet = new(atomic.Bool)
}

// UDP is blocked and the relay's WebSocket dies without an end. Three pings without an answer end it, the next use dials again, and what
// peers send arrives over the new connection although the relay still holds the dead one.
func TestASilentWebSocketEndsAndTheNextUseDialsAgain(t *testing.T) {
	f := newFixture(t)
	s, address, _ := f.start("127.0.0.1:0")
	ka, kb := key.NewNode().Public(), key.NewNode().Public()
	ca, cb := certificate(t), certificate(t)
	ga, gb := f.grant(ka, ca, "a"), f.grant(kb, cb, "b")
	pairScopes(&ga, &gb)
	a := f.client(address, ca, ga)
	connect(t, a)
	b, relay := f.wss(s, cb, gb, nil)
	line := newQuietLine(t, relay)
	b.config.DialAddress = line.Addr().String()
	carrier := NewFallbackCarrier(&fakeCarrier{connectErr: errors.New("UDP is blocked")}, b, time.Hour)
	t.Cleanup(func() { _ = carrier.Close() })
	ping := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), regularPing)
		defer cancel()
		return carrier.Ping(ctx)
	}
	if err := carrier.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	received := make(chan []byte, 8)
	go func() { // reads on after an error, as the engine does
		for {
			m, _, err := carrier.RecvDetail()
			if p, ok := m.(derp.ReceivedPacket); ok {
				received <- bytes.Clone(p.Data)
			} else if errors.Is(err, ErrClosed) {
				return
			} else if err != nil {
				time.Sleep(20 * time.Millisecond)
			}
		}
	}()
	arrives := func(when, payload string) {
		t.Helper()
		if err := a.Send(kb, []byte(payload)); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-received:
			if string(got) != payload {
				t.Fatalf("%s: %q arrived, want %q", when, got, payload)
			}
		case <-time.After(waitBound):
			t.Fatalf("%s: a peer's packet did not arrive", when)
		}
	}
	if err := ping(); err != nil {
		t.Fatal(err)
	}
	arrives("before", "one")

	line.goQuiet()
	for n := range 3 {
		if !carrier.Connected() {
			t.Fatalf("the connection ended after %d unanswered pings", n)
		}
		if err := ping(); err == nil {
			t.Fatal("a ping over a silent line was answered")
		}
	}
	if err := ping(); err != nil {
		t.Fatalf("the dead connection is still the one in use: %v", err)
	}
	arrives("after", "two")
}

// slowWrites is a line whose send buffer is full: every write waits for room.
type slowWrites struct{ net.Conn }

func (c slowWrites) Write(b []byte) (int, error) {
	time.Sleep(200 * time.Millisecond)
	return c.Conn.Write(b)
}

func TestOnlyASilentWebSocketIsEnded(t *testing.T) {
	readAll := func(far net.Conn) { _, _ = io.Copy(io.Discard, far) }
	for name, c := range map[string]struct {
		relay func(far net.Conn)
		line  func(net.Conn) net.Conn
		ping  time.Duration
		ends  int // after how many pings; 0 for never
	}{
		"silent": {relay: readAll, ping: regularPing, ends: 3},
		"every answer comes after its ping was given up": {ping: regularPing, relay: func(far net.Conn) {
			for {
				kind, id, err := readFrame(far)
				if err != nil {
					return
				}
				if kind == framePing {
					time.AfterFunc(12*time.Second, func() { _ = writeFrame(far, framePong, id) })
				}
			}
		}},
		// A busy upload: the pings wait behind it, and a peer that receives answers at least every 10 s (WireGuard's KEEPALIVE_TIMEOUT).
		"only peers are heard": {ping: regularPing, relay: func(far net.Conn) {
			go readAll(far)
			b := encodeControl(packet{peer: key.NewNode().Public(), data: []byte("keepalive")})
			for {
				time.Sleep(10 * time.Second)
				if writeFrame(far, framePacket, b) != nil {
					return
				}
			}
		}},
		"the send buffer is full and drains": {relay: readAll, ping: regularPing, line: func(near net.Conn) net.Conn { return slowWrites{near} }},
		"pings given up too soon to tell":    {relay: readAll, ping: time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				near, far := net.Pipe()
				line := near
				if c.line != nil {
					line = c.line(near)
				}
				client := NewWSSClient(WSSClientConfig{})
				ctx, cancel := context.WithCancel(client.ctx)
				cc := &wssClientConn{ctx: ctx, cancel: cancel, conn: line, receive: make(chan packet, receiveDepth), pings: make(map[[8]byte]chan struct{})}
				client.current = cc
				cc.workers.Add(1)
				go client.read(cc)
				var relay sync.WaitGroup
				relay.Go(func() { c.relay(far) })
				ended := 0
				for n := 1; n <= 10 && ended == 0; n++ {
					ping, stop := context.WithTimeout(t.Context(), c.ping)
					if err := client.Ping(ping); err == nil {
						t.Error("a ping was answered in time")
					}
					stop()
					if ctx.Err() != nil {
						ended = n
					}
					time.Sleep(3 * time.Second) // the pause the callers make
				}
				if ended != c.ends {
					t.Errorf("the connection ended after %d pings, want %d (0: never)", ended, c.ends)
				}
				client.cancel()
				_, _ = near.Close(), far.Close()
				cc.workers.Wait()
				relay.Wait() // the bubble's time stands still once this function returns
			})
		})
	}
}
