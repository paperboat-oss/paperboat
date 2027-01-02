package peersessions

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paperboat-oss/paperboat/shared/peernetwork"
)

// silentConn drops everything in both directions once dead is set, as a path that died without a reset does.
type silentConn struct {
	net.Conn
	dead *atomic.Bool
}

func (c silentConn) Read(p []byte) (int, error) {
	for {
		n, err := c.Conn.Read(p)
		if err != nil || !c.dead.Load() {
			return n, err
		}
	}
}

func (c silentConn) Write(p []byte) (int, error) {
	if c.dead.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

// The policy LISTEN connection dies without a word. The next session notices, empties the cache and listens on a new one.
func TestPolicyListenerReplacesASilentlyDeadConnectionOnPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	store := openMeshTestStore(t, ctx)
	var dead atomic.Pointer[atomic.Bool]
	poolConfig := store.Direct().Config()
	dial := poolConfig.ConnConfig.DialFunc
	poolConfig.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		flag := new(atomic.Bool)
		dead.Store(flag)
		return silentConn{Conn: conn, dead: flag}, nil
	}
	poolConfig.MinConns, poolConfig.MinIdleConns = 0, 0
	direct, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(direct.Close)
	service, err := NewNetworkService(store, meshTestSigner{claims: &peernetwork.Configuration{}}, "https://issuer.example.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ended, stop := context.WithCancel(context.Background())
		stop()
		_ = service.ListenPolicy(ended, direct, time.Second) // closes the kept connection
	})
	session := func() {
		t.Helper()
		if err := service.ListenPolicy(ctx, direct, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	cached := func() bool { return service.cache.get("e1", "", time.Unix(1000, 0)) != nil }
	keep := func() {
		t.Helper()
		start, listening := service.cache.begin()
		service.cache.put("e1", cacheDoc("e1", "p1"), start)
		if !listening || !cached() {
			t.Fatal("the document was not stored")
		}
	}
	notify := func() {
		t.Helper()
		if _, err := store.SQL().ExecContext(ctx, `SELECT pg_notify('machine_events','policy:p1')`); err != nil {
			t.Fatal(err)
		}
	}
	session()
	keep()
	session()
	if !cached() {
		t.Fatal("a session on the living connection emptied the cache")
	}
	dead.Load().Store(true)
	notify() // never arrives
	session()
	if cached() {
		t.Fatal("the document outlived its dead listener")
	}
	keep()
	notify()
	session()
	if cached() {
		t.Fatal("the new connection does not listen")
	}
}
