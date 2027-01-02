//go:build darwin || linux

package session

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/pty"
)

// dyingContext is the request of a worker that is killed between the first look at it and the next.
type dyingContext struct {
	context.Context
	looks atomic.Int32
}

func (c *dyingContext) Err() error {
	if c.looks.Add(1) > 1 {
		return context.Canceled
	}
	return nil
}

func lostCallerTerminal(t *testing.T, script string) (*Manager, Snapshot, func() string) {
	manager, root, shell := realManager(t)
	created, err := manager.Create(context.Background(), CreateRequest{Name: "lost-caller", Command: shellCommand(shell, root, script)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = manager.Close(context.Background(), created.ID) })
	viewer := Participant{AttachmentID: "att", AccountID: "acct", ClientID: "cli", Role: "owner", ConnectedAt: time.Now(), Dimensions: pty.Dimensions{Columns: 80, Rows: 24}}
	if _, err := manager.AttachParticipantAtGeneration(created.ID, viewer, 0, created.Generation); err != nil {
		t.Fatal(err)
	}
	screen := func() string {
		checkpoint, _, err := manager.BrowserScreenAttachment(created.ID, "att", "acct", "cli", created.Generation)
		if err != nil {
			return ""
		}
		return string(checkpoint)
	}
	waitCond(t, manager, created.ID, "att", "the program started", func() bool { return strings.Contains(screen(), "READY") })
	return manager, created, screen
}

// A key whose caller died before its first byte was written is written when the next link sends it again, once and in
// its place.
func TestKeyOfALostCallerIsWrittenWhenItComesAgain(t *testing.T) {
	manager, created, screen := lostCallerTerminal(t, "echo READY; read line; echo \"GOT:$line.\"; exec sleep 30")
	write := func(ctx context.Context, sequence uint64, data string) (InputDecision, error) {
		return manager.WriteContext(ctx, created.ID, InputKey{ClientID: "cli", AttachmentID: "att", Generation: created.Generation, InputSequence: sequence}, []byte(data))
	}
	taken := func(sequence uint64, data string) {
		t.Helper()
		if decision, err := write(t.Context(), sequence, data); err != nil || decision.Status != InputAccepted {
			t.Errorf("key %d: decision=%#v err=%v", sequence, decision, err)
		}
	}
	taken(1, "a")
	_, _ = write(&dyingContext{Context: t.Context()}, 2, "b")
	taken(2, "b")
	taken(2, "b") // its answer was lost too: the repeat is not written
	taken(3, "c\n")
	waitCond(t, manager, created.ID, "att", "the program's answer", func() bool { return strings.Contains(screen(), "GOT:") })
	if got := screen(); !strings.Contains(got, "GOT:abc.") {
		t.Fatalf("the program did not get abc: %q", got)
	}
}

// A Ctrl-C that overtook the input is not delivered a second time when the caller of its own write dies.
func TestCtrlCOfALostCallerIsDeliveredOnce(t *testing.T) {
	manager, created, screen := lostCallerTerminal(t, "trap 'echo HIT' INT; echo READY; while :; do sleep 0.1; done")
	key := InputKey{ClientID: "cli", AttachmentID: "att", Generation: created.Generation, InputSequence: 1}
	if !manager.Interrupt(created.ID, key, 3) {
		t.Fatal("Ctrl-C was not taken as the terminal's interrupt")
	}
	_, _ = manager.WriteContext(&dyingContext{Context: t.Context()}, created.ID, key, []byte{3})
	if decision, err := manager.Write(created.ID, key, []byte{3}); err != nil || decision.Status != InputAccepted {
		t.Fatalf("decision=%#v err=%v", decision, err)
	}
	waitCond(t, manager, created.ID, "att", "the program's answer to Ctrl-C", func() bool { return strings.Contains(screen(), "HIT") })
	time.Sleep(500 * time.Millisecond)
	if got := strings.Count(screen(), "HIT"); got != 1 {
		t.Fatalf("the program got Ctrl-C %d times", got)
	}
}
