//go:build windows

package session

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/pty"
)

// A key whose caller died before its first byte was written is written when the next link sends it again, once and in
// its place, also into a Windows console.
func TestKeyOfALostCallerIsWrittenWhenItComesAgainOnWindows(t *testing.T) {
	root := t.TempDir()
	adapter, err := pty.NewAdapter(root)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(ManagerConfig{Launch: func(command pty.Command) (PTYProcess, error) { return adapter.Start(command) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = manager.Shutdown(ctx)
	})
	created, err := manager.Create(t.Context(), CreateRequest{Name: "lost-caller", Command: pty.Command{Path: os.Getenv("ComSpec"), Args: []string{"/D", "/Q"}, Env: os.Environ(), CWD: root, Dimensions: pty.Dimensions{Columns: 120, Rows: 30}}})
	if err != nil {
		t.Fatal(err)
	}
	viewer := Participant{AttachmentID: "att", AccountID: "acct", ClientID: "cli", Role: "owner", ConnectedAt: time.Now(), Dimensions: pty.Dimensions{Columns: 120, Rows: 30}}
	if _, err := manager.AttachParticipantAtGeneration(created.ID, viewer, 0, created.Generation); err != nil {
		t.Fatal(err)
	}
	write := func(ctx context.Context, sequence uint64, data string) (InputDecision, error) {
		return manager.WriteContext(ctx, created.ID, InputKey{ClientID: "cli", AttachmentID: "att", Generation: created.Generation, InputSequence: sequence}, []byte(data))
	}
	taken := func(sequence uint64, data string) {
		t.Helper()
		if decision, err := write(t.Context(), sequence, data); err != nil || decision.Status != InputAccepted {
			t.Errorf("key %d: decision=%#v err=%v", sequence, decision, err)
		}
	}
	taken(1, "echo said-^a") // the caret keeps what is typed from reading like the answer
	_, _ = write(&dyingContext{Context: t.Context()}, 2, "b")
	taken(2, "b")
	taken(2, "b") // its answer was lost too: the repeat is not written
	taken(3, "c\r")
	screen := ""
	for deadline := time.Now().Add(20 * time.Second); !strings.Contains(screen, "said-"); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no answer: %q", screen)
		}
		checkpoint, _, err := manager.BrowserScreenAttachment(created.ID, "att", "acct", "cli", created.Generation)
		if err == nil {
			screen = strings.ReplaceAll(string(checkpoint), "said-^", "typed-")
		}
	}
	if !strings.Contains(screen, "said-abc") {
		t.Fatalf("the console did not get abc: %q", screen)
	}
}
