package connector

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// countedSession is a peer that takes streams and answers the pings its regionalSilentSession says.
type countedSession struct {
	*regionalSilentSession
	opened atomic.Int32
}

func (s *countedSession) OpenStream(context.Context) (DataCarrierStreamLink, error) {
	s.opened.Add(1)
	near, far := net.Pipe()
	_ = far.Close()
	return near, nil
}

// An edge connection dies silently. From its first unanswered ping until it is closed, or answers again, new streams go over the other
// one; alone, it still gets them, for one lost ping does not mean it is dead.
func TestNewStreamsLeaveACarrierThatDoesNotAnswer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	config := DefaultDataCarrierPoolConfig()
	pool, err := NewDataCarrierPool(ctx, config, func(context.Context, DataCarrierDialRequest) (DataCarrierDialResult, error) {
		return DataCarrierDialResult{}, ErrDataCarrierUnavailable
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	interval := time.Second
	clock := &steppedHealthClock{now: time.Now().Add(time.Hour), ticks: make(chan time.Time)}
	session := func(replies ...bool) (*countedSession, *DataCarrier) {
		s := &countedSession{regionalSilentSession: &regionalSilentSession{done: make(chan struct{}), replies: replies, clock: clock}}
		carrier, err := NewDataCarrierClientWithSession(ctx, s, config.Carrier, config.Session)
		if err != nil {
			t.Fatal(err)
		}
		return s, carrier
	}
	silent, first := session(false, true, false)
	other, second := session()
	busy := &pooledDataCarrier{carrier: second, edgeID: "edge-b"}
	second.active.Add(1) // the other one has more to do, so the silent one would be chosen
	pool.carriers = []*pooledDataCarrier{{carrier: first, edgeID: "edge-a"}, busy}
	pool.state = DataCarrierPoolReady
	pool.healthClock = clock
	pool.workers.Add(1)
	go pool.monitorCarrier(first, interval, interval/4)

	goesTo := func(when string, want *countedSession) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) { // the ping's result takes effect after the tick
			before := want.opened.Load()
			stream, err := pool.OpenStream(ctx)
			if err != nil {
				t.Fatalf("%s: %v", when, err)
			}
			_ = stream.Close()
			if want.opened.Load() > before {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: new streams go over the wrong connection", when)
			}
		}
	}
	goesTo("before", silent)
	clock.ticks <- clock.Now()
	goesTo("a ping was not answered", other)
	clock.ticks <- clock.Now()
	goesTo("the next one was", silent)
	clock.ticks <- clock.Now()
	goesTo("silent again", other)
	pool.mu.Lock()
	pool.carriers = pool.carriers[:1]
	pool.mu.Unlock()
	goesTo("it is the only one", silent)
}
