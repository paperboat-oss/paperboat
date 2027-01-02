package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/edge/internal/control"
	"github.com/paperboat-oss/paperboat/edge/internal/store"
	"github.com/paperboat-oss/paperboat/edge/internal/usage"
)

func TestPersistenceRestoresBeforeSaving(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge-state.json")
	want := store.State{Version: store.CurrentVersion, CounterEpoch: "old_epoch"}
	if err := store.Save(path, want); err != nil {
		t.Fatal(err)
	}
	var restored store.State
	component := Persistence{Path: path, Restore: func(state store.State) error { restored = state; return nil }, Save: func() error {
		return store.Save(path, store.State{Version: store.CurrentVersion, CounterEpoch: "new_epoch"})
	}}
	if err := component.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if restored.CounterEpoch != "old_epoch" {
		t.Fatalf("restored = %+v", restored)
	}
	if err := component.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	saved, err := store.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if saved.CounterEpoch != "new_epoch" {
		t.Fatalf("saved = %+v", saved)
	}
}

func TestPersistenceFailsClosedOnCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge-state.json")
	if err := os.WriteFile(path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	component := Persistence{Path: path, Restore: func(store.State) error { return nil }, Save: func() error { return nil }}
	if err := component.Start(context.Background()); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("error = %v", err)
	}
}

// countingSink counts each operation id once, as the server does; offline it takes nothing.
type countingSink struct {
	offline bool
	bytes   map[string]uint64
}

func (s *countingSink) ReportUsage(_ context.Context, report control.UsageReport) (control.UsageResult, error) {
	if s.offline {
		return control.UsageResult{}, errors.New("server unreachable")
	}
	s.bytes[report.OperationID] = report.Bytes
	return control.UsageResult{}, nil
}

func usageProcess(t *testing.T, path, epoch string, sink control.UsageSink) (*UsageState, *UsageWorker) {
	t.Helper()
	queue, err := usage.NewQueue(16, 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	state := &UsageState{Path: path, Epoch: epoch, Queue: queue}
	return state, &UsageWorker{Queue: queue, Sink: sink, Persist: state.Save, TakeLeft: state.TakeLeft, Interval: time.Millisecond}
}

func usageReport(id string, bytes uint64) usage.Report {
	return usage.Report{OperationID: id, Key: usage.Key{Epoch: id, Route: "route", Direction: "egress"}, Bytes: bytes, Payload: []byte(id)}
}

// The server is unreachable while an edge is replaced: what the old process counted last and what the new one counted are
// both delivered by the new one, or by the process after it.
func TestReplacedEdgeLeavesItsUndeliveredUsage(t *testing.T) {
	for _, newEnds := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "state.json")
		sink := &countingSink{offline: true, bytes: map[string]uint64{}}
		old, oldWorker := usageProcess(t, path, "epoch_old", sink)
		next, nextWorker := usageProcess(t, path, "epoch_new", sink)
		if err := old.Leave(); err != nil {
			t.Fatal(err)
		}
		if err := next.Queue.Enqueue(usageReport("usage_new", 7)); err != nil {
			t.Fatal(err)
		}
		if err := next.Save(); err != nil {
			t.Fatal(err)
		}
		if err := old.Queue.Enqueue(usageReport("usage_old", 5)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := oldWorker.deliver(t.Context()); err == nil {
			t.Fatal("the unreachable server took a report")
		}
		if err := old.Save(); err != nil { // Persistence.Shutdown, the last thing the old process does
			t.Fatal(err)
		}
		if newEnds {
			if err := next.TakeLeft(); err != nil {
				t.Fatal(err)
			}
			saved, err := store.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			next, nextWorker = usageProcess(t, path, "epoch_third", sink)
			if next.Queue, err = usage.RestoreQueue(saved.PendingUsage, 16, 1<<16); err != nil {
				t.Fatal(err)
			}
			nextWorker.Queue = next.Queue
		}
		sink.offline = false
		if err := nextWorker.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		if err := nextWorker.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(sink.bytes) != 2 || sink.bytes["usage_old"] != 5 || sink.bytes["usage_new"] != 7 || next.Queue.Len() != 0 {
			t.Fatalf("new process ends=%v: delivered %v, %d queued", newEnds, sink.bytes, next.Queue.Len())
		}
		if left, _ := filepath.Glob(path + ".left-*"); len(left) != 0 {
			t.Fatalf("left behind: %v", left)
		}
	}
}
