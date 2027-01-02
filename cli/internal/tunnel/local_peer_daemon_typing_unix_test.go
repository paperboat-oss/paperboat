//go:build darwin || linux

package tunnel

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/resolver"
)

// unansweredWire delivers input whose answers are lost on the way back once it is told to.
type unansweredWire struct {
	*gapWire
	lose atomic.Bool
}

func (w *unansweredWire) ReadMessage(ctx context.Context) (helperMessageType, []byte, error) {
	for {
		kind, data, err := w.gapWire.ReadMessage(ctx)
		if err != nil || !w.lose.Load() || !bytes.Contains(data, []byte("terminal_input_result")) {
			return kind, data, err
		}
	}
}

// Paperboat on this computer ends while it has a key that the machine has not confirmed: the key arrives over the next
// one, which knows nothing of it, once and in order.
func TestKeysOutliveTheLocalDaemon(t *testing.T) {
	for _, test := range []struct {
		name            string
		sent, stopsSoft bool
	}{
		{name: "killed before the key is sent"},
		{name: "killed before the answer", sent: true},
		{name: "stopped before the key is sent", stopsSoft: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			host, authorizer, sessions, target := terminalReplayHost(t)
			keys := func() string {
				got, _ := os.ReadFile(filepath.Join(target.CWD, "keys"))
				return string(got)
			}
			waitFor := func(what string, done func() bool) {
				t.Helper()
				for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(5 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("%s: the program got %q", what, keys())
					}
				}
			}
			// daemon is one process of Paperboat on this computer: what it remembers is only in its own target.
			daemon := func(target *resolver.TerminalTarget, wire *unansweredWire) (Conn, net.Conn, context.CancelFunc) {
				remote := attachReplayTerminal(t, host, authorizer, target, wire)
				client, local := net.Pipe()
				running, stop := context.WithCancel(context.Background())
				t.Cleanup(stop)
				go func() {
					_ = ServeLocalPeerTerminalConn(running, local, remote, &LocalPeerCursorBridge{Stopping: running})
				}()
				conn, err := NewLocalPeerConn(client, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				return conn, local, stop
			}
			newWire := func() *unansweredWire {
				return &unansweredWire{gapWire: &gapWire{execCanaryWire: newExecCanaryWire()}}
			}

			before, wire := target, newWire()
			link, local, stop := daemon(&before, wire)
			next := make(chan Conn, 1)
			terminal := NewReconnectingConn(t.Context(), link, 1, 0, func(ctx context.Context) (Conn, error) {
				select {
				case conn := <-next:
					return conn, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
			defer terminal.Close()
			write := func(text string) {
				t.Helper()
				if _, err := terminal.Write([]byte(text)); err != nil {
					t.Fatal(err)
				}
			}
			write("stty -echo; printf 'READY_%s\\n' now; exec cat > keys\n")
			terminalReadUntil(t, terminal, []byte("READY_now"))
			write("a\n")
			waitFor("first key", func() bool { return keys() == "a\n" })
			settled, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := before.InputQueue.WaitEmpty(settled); err != nil {
				t.Fatal(err)
			}

			if test.sent {
				wire.lose.Store(true)
				write("b\n")
				waitFor("sent key", func() bool { return keys() == "a\nb\n" })
			} else {
				wire.setAway(true)
				write("b\n")
				waitFor("taken key", func() bool {
					wire.mu.Lock()
					defer wire.mu.Unlock()
					return len(wire.waiting) == 1
				})
			}
			if test.stopsSoft {
				stop()
			} else {
				_ = wire.Close()
				_ = local.Close()
			}

			snapshot, err := sessions.Snapshot(target.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			after := target
			after.AfterSequence = int(snapshot.LatestSequence)
			conn, _, _ := daemon(&after, newWire())
			next <- conn
			write("c\n")
			waitFor("last key", func() bool { return bytes.Contains([]byte(keys()), []byte("c\n")) })
			time.Sleep(100 * time.Millisecond) // a repeat would follow
			if got := keys(); got != "a\nb\nc\n" {
				t.Fatalf("the program got %q, want %q", got, "a\nb\nc\n")
			}
		})
	}
}
