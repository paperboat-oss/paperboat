package datacarrier

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	yamux "github.com/libp2p/go-yamux/v5"
)

// pingCount is the edge's end of a connection: it counts the pings the edge sends.
type pingCount struct {
	net.Conn
	pings *atomic.Int64
}

func (c pingCount) Write(p []byte) (int, error) {
	if len(p) >= 12 && p[1] == 2 && p[3]&1 != 0 { // a yamux ping that asks for an answer
		c.pings.Add(1)
	}
	return c.Conn.Write(p)
}

// quietServer is a connection with a live machine that accepts every stream, and the count of pings sent to it.
func quietServer(t *testing.T) (*Server, *atomic.Int64) {
	t.Helper()
	near, far := net.Pipe()
	config := testCarrierConfig(128)
	config.KeepAliveInterval = time.Hour
	pings := &atomic.Int64{}
	server, err := NewServer(context.Background(), pingCount{far, pings}, config)
	if err != nil {
		t.Fatal(err)
	}
	machineConfig := yamux.DefaultConfig()
	machineConfig.EnableKeepAlive = false
	machine, err := yamux.Client(near, machineConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			if _, err := machine.AcceptStream(); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() { _ = machine.Close(); _ = server.Close() })
	return server, pings
}

// An idle connection costs nothing, one heard from recently is not asked, and the visitors of a quiet one share a question.
func TestOnlyVisitorsOfAQuietConnectionAsk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server, pings := quietServer(t)
		time.Sleep(time.Second)
		baseline := pings.Load() // the session measures its round trip at the start, and again after 30 s
		time.Sleep(3 * quietAfter)
		if got := pings.Load() - baseline; got != 0 {
			t.Fatalf("an idle connection was asked %d times", got)
		}
		var visitors sync.WaitGroup
		for range 100 {
			visitors.Go(func() { server.Answers() })
		}
		visitors.Wait()
		synctest.Wait()
		if got := pings.Load() - baseline; got != 1 || !server.Answers() {
			t.Fatalf("100 visitors of a quiet connection asked %d times, answers=%t", got, server.Answers())
		}
		for range 80 { // longer than quietAfter, a visitor each 100 ms: the machine is heard with each of them
			if !server.Answers() {
				t.Fatal("a connection in use is not trusted")
			}
			stream, err := server.OpenControlStream(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
			_ = stream.Close()
		}
		if got := pings.Load() - baseline; got != 1 {
			t.Fatalf("a connection in use was asked %d times", got-1)
		}
	})
}
