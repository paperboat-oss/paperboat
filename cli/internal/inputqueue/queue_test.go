package inputqueue

import (
	"context"
	"errors"
	"testing"
)

func TestTerminalInputQueueBoundsAndCompletion(t *testing.T) {
	queue := New(1)
	first, err := queue.Enqueue([]byte("one"))
	if err != nil || first != 1 {
		t.Fatalf("first=%d err=%v", first, err)
	}
	if _, err := queue.Enqueue([]byte("two")); !errors.Is(err, ErrFull) {
		t.Fatalf("overflow err=%v", err)
	}
	queue.Complete(first)
	second, err := queue.Enqueue([]byte("two"))
	if err != nil || second != 2 {
		t.Fatalf("second=%d err=%v", second, err)
	}
}

// A reattach delivers each keystroke exactly once and never blocks later input: what the host has
// passed is decided (not sent again), its last sequence and everything after it go again in order.
func TestTerminalInputQueueReconcileResendsWhatTheHostHasNotAnswered(t *testing.T) {
	queue := New(8)
	for _, data := range []string{"one", "two", "three", "four"} {
		if _, err := queue.Enqueue([]byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	decided, resend, _ := queue.Reconcile(2, nil)
	if len(decided) != 1 || decided[0].Sequence != 1 {
		t.Fatalf("decided=%#v", decided)
	}
	if len(resend) != 3 || resend[0].Sequence != 2 || resend[1].Sequence != 3 || resend[2].Sequence != 4 || string(resend[2].Data) != "four" {
		t.Fatalf("resend=%#v", resend)
	}
	next, err := queue.Enqueue([]byte("five"))
	if err != nil || next != 5 {
		t.Fatalf("input after a reattach: next=%d err=%v", next, err)
	}
	for _, s := range []uint64{2, 3, 4, 5} {
		queue.Complete(s)
	}
	if decided, resend, unconfirmed := queue.Reconcile(5, nil); len(decided)+len(resend)+len(unconfirmed) != 0 {
		t.Fatalf("answered input came back: %#v %#v", decided, resend)
	}
}

// A host that does not know the numbering (a new attachment) cannot match unanswered input; it is
// unconfirmed (never resent, the user is told) and numbering continues from the host's sequence, so the next keystroke is contiguous.
func TestTerminalInputQueueReconcileFollowsANewAttachment(t *testing.T) {
	queue := New(8)
	for range 3 {
		if _, err := queue.Enqueue([]byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	queue.Complete(1)
	decided, resend, unconfirmed := queue.Reconcile(0, nil)
	if len(decided) != 0 || len(resend) != 0 || len(unconfirmed) != 2 {
		t.Fatalf("decided=%#v resend=%#v unconfirmed=%#v", decided, resend, unconfirmed)
	}
	if next, err := queue.Enqueue([]byte("y")); err != nil || next != 1 {
		t.Fatalf("next=%d err=%v", next, err)
	}
}

func TestTerminalInputQueueMoveWaitRequiresEveryDecision(t *testing.T) {
	q := New(2)
	first, err := q.Enqueue([]byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := q.Enqueue([]byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	q.Complete(first)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := q.WaitEmpty(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("move ignored an undecided input", err)
	}
	q.Complete(second)
	if err := q.WaitEmpty(t.Context()); err != nil {
		t.Fatal("acknowledged input blocked the move", err)
	}
}

type testSender struct{ name string }

func (*testSender) SendPending() (uint64, error) { return 0, nil }

// After a half-written record the queue starts anew behind it, but only the link that sends may say so: an older one
// hears it late, when a newer one has the queue.
func TestTerminalInputQueueIsGivenUpByTheLinkThatSends(t *testing.T) {
	queue, old, link := New(8), &testSender{"old"}, &testSender{"new"}
	for _, data := range []string{"one", "half", "rest"} {
		if _, err := queue.Enqueue([]byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	queue.Reconcile(0, old)
	queue.Reconcile(1, link)
	if queue.GiveUp(2, old) || len(queue.After(1)) != 2 {
		t.Fatal("an older link gave the queue up")
	}
	if !queue.GiveUp(2, link) || len(queue.After(0)) != 0 || queue.Owner(nil) != nil || queue.Room() != 8 {
		t.Fatal("the queue was not given up")
	}
	if sequence, err := queue.Enqueue([]byte("next")); err != nil || sequence != 3 {
		t.Fatalf("what is typed next has number %d, %v", sequence, err)
	}
	if _, resend, unconfirmed := queue.Reconcile(2, old); len(resend) != 1 || len(unconfirmed) != 0 {
		t.Fatalf("resend %v, unconfirmed %v", resend, unconfirmed)
	}
}
