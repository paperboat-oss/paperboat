package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	helperconfig "github.com/paperboat-oss/paperboat/cli/internal/hostruntime/config"
)

type countingWriter struct {
	mu    sync.Mutex
	calls int
	n     int
	err   error
}

type blockingWriter struct {
	started chan struct{}
	release chan struct{}
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	close(w.started)
	<-w.release
	return len(p), nil
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	if w.n < 0 {
		return len(p), w.err
	}
	return w.n, w.err
}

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

func TestInputDuplicateWritesExactlyOnce(t *testing.T) {
	j := NewBoundedInputJournal(1, helperconfig.DefaultResources.MaxInputDecisions)
	w := &countingWriter{n: -1}
	key := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputID: "inp"}
	first, err := j.Write(key, []byte("ls\n"), w)
	if err != nil || first.Status != InputAccepted {
		t.Fatalf("decision=%#v err=%v", first, err)
	}
	second, err := j.Write(key, []byte("ls\n"), w)
	if err != nil || second.Status != InputDuplicate || w.calls != 1 {
		t.Fatalf("decision=%#v calls=%d err=%v", second, w.calls, err)
	}
	if _, err := j.Write(key, []byte("pwd\n"), w); !errors.Is(err, ErrInputConflict) {
		t.Fatalf("conflict err=%v", err)
	}
}

func TestInputGenerationAndUncertainWrite(t *testing.T) {
	j := NewBoundedInputJournal(2, helperconfig.DefaultResources.MaxInputDecisions)
	stale := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputID: "old"}
	if _, err := j.Write(stale, []byte("x"), &countingWriter{n: -1}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("stale err=%v", err)
	}
	key := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 2, InputID: "new"}
	decision, err := j.Write(key, []byte("abc"), &countingWriter{n: 1, err: io.ErrUnexpectedEOF})
	if err != nil || decision.Status != InputUncertain || decision.WriteError != "pty_write_failed" {
		t.Fatalf("decision=%#v err=%v", decision, err)
	}
	queried, err := j.Query(key)
	if err != nil || queried.Status != InputUncertain {
		t.Fatalf("query=%#v err=%v", queried, err)
	}
}

func TestConcurrentDuplicateInputWritesOnce(t *testing.T) {
	j := NewBoundedInputJournal(1, helperconfig.DefaultResources.MaxInputDecisions)
	w := &countingWriter{n: -1}
	key := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputID: "same"}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := j.Write(key, []byte("x"), w); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if w.calls != 1 {
		t.Fatalf("calls=%d", w.calls)
	}
}

func TestBoundedInputJournalRejectsNewIdentityButPreservesDuplicate(t *testing.T) {
	journal := NewBoundedInputJournal(1, 1)
	writer := &countingWriter{n: -1}
	first := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputID: "input_1"}
	if decision, err := journal.Write(first, []byte("a"), writer); err != nil || decision.Status != InputAccepted {
		t.Fatalf("first=%#v err=%v", decision, err)
	}
	second := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputID: "input_2"}
	if _, err := journal.Write(second, []byte("b"), writer); !errors.Is(err, ErrInputJournalFull) {
		t.Fatalf("full err=%v", err)
	}
	if decision, err := journal.Write(first, []byte("a"), writer); err != nil || decision.Status != InputDuplicate {
		t.Fatalf("duplicate=%#v err=%v", decision, err)
	}
	if writer.calls != 1 {
		t.Fatalf("writer calls=%d", writer.calls)
	}
}

func TestInputSequenceReservesBeforePTYWriteAndRejectsUncertainSuccessor(t *testing.T) {
	journal := NewBoundedInputJournal(1, helperconfig.DefaultResources.MaxInputDecisions)
	writer := &blockingWriter{started: make(chan struct{}), release: make(chan struct{})}
	key := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputSequence: 1}
	decision := make(chan InputDecision, 1)
	go func() {
		value, err := journal.Write(key, []byte("x"), writer)
		if err != nil {
			t.Errorf("write err=%v", err)
		}
		decision <- value
	}()
	<-writer.started
	queried, err := journal.Query(key)
	if err != nil || queried.Status != InputUncertain || queried.InputSequence != 1 {
		t.Fatalf("reserved decision=%#v err=%v", queried, err)
	}
	if _, err := journal.Write(InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputSequence: 2}, []byte("y"), &countingWriter{n: -1}); !errors.Is(err, ErrInputUncertain) {
		t.Fatalf("successor err=%v, want uncertain", err)
	}
	close(writer.release)
	if got := <-decision; got.Status != InputAccepted {
		t.Fatalf("final decision=%#v", got)
	}
}

func TestInputSequenceDuplicateReturnsOriginalDecision(t *testing.T) {
	journal := NewBoundedInputJournal(1, helperconfig.DefaultResources.MaxInputDecisions)
	writer := &countingWriter{n: -1}
	key := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1, InputSequence: 1}
	first, err := journal.Write(key, []byte("x"), writer)
	if err != nil || first.Status != InputAccepted {
		t.Fatalf("first=%#v err=%v", first, err)
	}
	second, err := journal.Write(key, []byte("x"), writer)
	if err != nil || second.Status != InputAccepted || second.InputSequence != 1 || writer.calls != 1 {
		t.Fatalf("duplicate=%#v calls=%d err=%v", second, writer.calls, err)
	}
}

// A terminal session takes input for its whole life: sequenced decisions are kept only for the recent
// window, so input is never refused for having taken many writes, a resend inside the window is still answered from the journal, and a sequence that
// left the window is refused, never written twice. A new process generation drops the old decisions.
func TestInputJournalKeepsARecentWindowForLongSessions(t *testing.T) {
	j := NewBoundedInputJournal(1, 2*InputDecisionWindow)
	w := &countingWriter{n: -1}
	key := InputKey{ClientID: "cli", AttachmentID: "att", Generation: 1}
	for sequence := uint64(1); sequence <= 10_000; sequence++ {
		key.InputSequence = sequence
		if decision, err := j.Write(key, []byte("k"), w); err != nil || decision.Status != InputAccepted {
			t.Fatalf("write %d: decision=%+v err=%v", sequence, decision, err)
		}
	}
	key.InputSequence = 10_000
	if decision, err := j.Write(key, []byte("k"), w); err != nil || decision.Status != InputAccepted || w.calls != 10_000 {
		t.Fatalf("resend inside the window: decision=%+v calls=%d err=%v", decision, w.calls, err)
	}
	key.InputSequence = 10_000 - InputDecisionWindow
	if _, err := j.Write(key, []byte("k"), w); !errors.Is(err, ErrInputSequence) || w.calls != 10_000 {
		t.Fatalf("a sequence outside the window was not refused: err=%v calls=%d", err, w.calls)
	}
	j.SetGeneration(2)
	if len(j.decisions) != 0 || len(j.last) != 0 {
		t.Fatalf("old generation kept: decisions=%d cursors=%d", len(j.decisions), len(j.last))
	}
}

// Only a part of a record was written: what its link sends after it is refused, and so is what an older link still
// delivers later. A newer link that starts after it goes on.
func TestHalfWrittenInputEndsOnlyTheLinksThatMetIt(t *testing.T) {
	j := NewBoundedInputJournal(1, helperconfig.DefaultResources.MaxInputDecisions)
	write := func(lease, sequence uint64, data string, writer InputWriter) (InputDecision, error) {
		return j.Write(InputKey{ClientID: "cli", AttachmentID: "att", InputOwner: "acct/typing", Generation: 1, Lease: lease, InputSequence: sequence}, []byte(data), writer)
	}
	half, program := &countingWriter{n: 1, err: io.ErrUnexpectedEOF}, &countingWriter{n: -1}
	refused := func(lease, sequence uint64, data string) {
		t.Helper()
		if _, err := write(lease, sequence, data, program); !errors.Is(err, ErrInputUncertain) {
			t.Fatalf("%q over link %d: %v, want it refused", data, lease, err)
		}
	}
	taken := func(lease, sequence uint64, data string) {
		t.Helper()
		if decision, err := write(lease, sequence, data, program); err != nil || decision.Status != InputAccepted {
			t.Fatalf("%q over link %d: %#v, %v", data, lease, decision, err)
		}
	}
	if decision, err := write(1, 1, "paste", half); err != nil || decision.Status != InputUncertain {
		t.Fatalf("decision=%#v err=%v", decision, err)
	}
	refused(1, 2, "rest")
	if decision, err := write(2, 1, "paste", program); err != nil || decision.Status != InputUncertain {
		t.Fatalf("the repeat: %#v, %v", decision, err)
	}
	refused(2, 2, "rest")
	taken(3, 2, "x")
	refused(2, 3, "late")
	taken(3, 3, "y")
	taken(4, 4, "z")
	if program.calls != 3 || half.calls != 1 {
		t.Fatalf("%d and %d writes, want 3 and 1", program.calls, half.calls)
	}
}

// Links that are gone do not fill the journal: theirs are cut, the one unused longest first, to the last decision, which
// is still answered. Who is attached keeps everything.
func TestFullInputJournalForgetsWhatWasUnusedLongest(t *testing.T) {
	const limit = 12
	j, w := NewBoundedInputJournal(1, limit), &countingWriter{n: -1}
	attached := map[string]bool{"stays": true}
	j.attached = func(id string) bool { return attached[id] }
	write := func(id string, sequence uint64) {
		t.Helper()
		if decision, err := j.Write(InputKey{ClientID: "cli", AttachmentID: id, Generation: 1, InputSequence: sequence}, []byte("k"), w); err != nil || decision.Status != InputAccepted {
			t.Fatalf("%s %d: %#v, %v", id, sequence, decision, err)
		}
	}
	known := func(id string, sequence uint64) bool {
		_, err := j.Query(InputKey{ClientID: "cli", AttachmentID: id, Generation: 1, InputSequence: sequence})
		return err == nil
	}
	for sequence := range uint64(3) {
		write("stays", sequence+1)
	}
	for i := range 40 {
		id := fmt.Sprint("gone-", i)
		attached[id] = true
		for sequence := range uint64(4) {
			write(id, sequence+1)
		}
		attached[id] = false
		if i == 2 { // the journal was full once: one was cut
			for old, all := range map[string]bool{"gone-0": false, "gone-1": true, "gone-2": true} {
				if !known(old, 4) || known(old, 1) != all {
					t.Errorf("%s: last known %v, first known %v", old, known(old, 4), known(old, 1))
				}
			}
			calls := w.calls
			if write("gone-0", 4); w.calls != calls {
				t.Error("a key sent again was written twice")
			}
		}
	}
	if !known("stays", 1) || !known("stays", 3) || known("gone-0", 4) || len(j.decisions) > limit {
		t.Errorf("attached %v %v, oldest %v, %d decisions", known("stays", 1), known("stays", 3), known("gone-0", 4), len(j.decisions))
	}
	write("stays", 4)
}
