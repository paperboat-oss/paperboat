package tunnel

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// typedKeys is what reached the daemon's side, over every link.
type typedKeys struct {
	mu   sync.Mutex
	keys strings.Builder
}

func (k *typedKeys) got() string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.keys.String()
}

// slowClosingRemote is a link to the machine that is lost when told, and whose closing takes until it is allowed.
type slowClosingRemote struct {
	*localPeerRemote
	typed                 *typedKeys
	lost, closing, closed chan struct{}
	once                  sync.Once
}

func newSlowClosingRemote(typed *typedKeys) *slowClosingRemote {
	return &slowClosingRemote{localPeerRemote: &localPeerRemote{}, typed: typed, lost: make(chan struct{}), closing: make(chan struct{}), closed: make(chan struct{})}
}

func (r *slowClosingRemote) Read([]byte) (int, error) { <-r.lost; return 0, io.EOF }
func (r *slowClosingRemote) Wait() (int, error)       { <-r.lost; return 1, ErrTransportLost }
func (r *slowClosingRemote) Close() error {
	r.once.Do(func() { close(r.closing); <-r.closed })
	return nil
}
func (r *slowClosingRemote) Write(data []byte) (int, error) {
	r.typed.mu.Lock()
	defer r.typed.mu.Unlock()
	return r.typed.keys.Write(data)
}

// A key typed while pb closes a lost link goes out on the next link, once and in order: the daemon acts on nothing
// that comes after the close, so such a key must not count as sent.
func TestKeysTypedWhileALostLinkClosesGoOutOnTheNext(t *testing.T) {
	typed := &typedKeys{}
	dial := func(remote *slowClosingRemote) Conn {
		client, daemon := net.Pipe()
		go func() {
			_ = ServeLocalPeerTerminalConn(context.Background(), daemon, remote, &LocalPeerCursorBridge{})
		}()
		conn, err := NewLocalPeerConn(client, nil, nil)
		if err != nil {
			t.Error(err)
		}
		return conn
	}
	first, second := newSlowClosingRemote(typed), newSlowClosingRemote(typed)
	close(second.closed)
	defer close(second.lost)
	terminal := NewReconnectingConn(t.Context(), dial(first), 1, 0, func(context.Context) (Conn, error) { return dial(second), nil })
	defer terminal.Close()
	if _, err := terminal.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	close(first.lost)
	<-first.closing
	wrote := make(chan error, 1)
	go func() { _, err := terminal.Write([]byte("b")); wrote <- err }()
	var err error
	select {
	case err = <-wrote: // counted as sent on the link that is closing
		close(first.closed)
	case <-time.After(500 * time.Millisecond):
		close(first.closed)
		err = <-wrote
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := terminal.Write([]byte("c")); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); typed.got() != "abc"; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%q arrived, want %q", typed.got(), "abc")
		}
	}
}
