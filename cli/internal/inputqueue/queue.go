// Package inputqueue keeps what was typed into a terminal until the machine answered it, over every link to it.
package inputqueue

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
)

var ErrFull = errors.New("terminal input queue is full")

type Input struct {
	Sequence uint64
	Data     []byte
}

// Queue is shared by all transport attempts for one terminal. It
// keeps input the host has not answered yet, so a reattach can deliver each
// keystroke exactly once: the host refuses a sequence it has passed and
// answers a repeat of its last one from its journal.
type Queue struct {
	mu      sync.Mutex
	next    uint64
	limit   int
	pending map[uint64]Input
	taken   uint64        // the last sequence a link was given to send: nothing is added to it or an earlier one
	room    chan struct{} // closed when an answer frees space; nil while nobody waits
	owner   Sender
}

// Sender is the link that sends the queue's input: the one that reconciled last.
type Sender interface {
	// SendPending sends, in order, queued input this link has not sent yet, and returns the last sequence sent.
	SendPending() (uint64, error)
}

func New(limit int) *Queue {
	if limit < 1 {
		limit = 256
	}
	return &Queue{limit: limit, pending: make(map[uint64]Input)}
}

func (q *Queue) Enqueue(data []byte) (uint64, error) {
	if q == nil || len(data) == 0 {
		return 0, ErrFull
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) >= q.limit {
		return 0, ErrFull
	}
	q.next++
	if q.next == 0 {
		return 0, ErrFull
	}
	q.pending[q.next] = Input{Sequence: q.next, Data: append([]byte(nil), data...)}
	return q.next, nil
}

// EnqueueWait is Enqueue that waits for the host to answer earlier input when the queue is full, so fast typing backs
// up instead of ending the terminal. It returns ErrFull only when done closes first.
func (q *Queue) EnqueueWait(done <-chan struct{}, data []byte) (uint64, error) {
	for {
		sequence, err := q.Enqueue(data)
		if err == nil || q == nil || len(data) == 0 {
			return sequence, err
		}
		q.mu.Lock()
		if len(q.pending) < q.limit {
			q.mu.Unlock()
			continue
		}
		if q.room == nil {
			q.room = make(chan struct{})
		}
		room := q.room
		q.mu.Unlock()
		select {
		case <-room:
		case <-done:
			return 0, ErrFull
		}
	}
}

// freedLocked wakes writers waiting for space. q.mu is held.
func (q *Queue) freedLocked() {
	if q.room != nil {
		close(q.room)
		q.room = nil
	}
}

// WaitEmpty fences a planned transport move after every submitted key has a
// result from the existing input journal. It never resends an uncertain key.
func (q *Queue) WaitEmpty(ctx context.Context) error {
	for {
		q.mu.Lock()
		if len(q.pending) == 0 {
			q.mu.Unlock()
			return nil
		}
		if q.room == nil {
			q.room = make(chan struct{})
		}
		room := q.room
		q.mu.Unlock()
		select {
		case <-room:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// EnqueueMerged is EnqueueWait that adds data to the last input while no link has taken it, so keys typed while the
// network is away take one place in the queue, up to max bytes, and never make their sender wait. A lone Ctrl-C stays
// alone: the host treats it apart.
func (q *Queue) EnqueueMerged(done <-chan struct{}, data []byte, max int) (uint64, error) {
	q.mu.Lock()
	last, ok := q.pending[q.next]
	if ok && q.next > q.taken && string(last.Data) != "\x03" && string(data) != "\x03" && len(last.Data)+len(data) <= max {
		last.Data = append(last.Data, data...)
		q.pending[q.next] = last
		defer q.mu.Unlock()
		return q.next, nil
	}
	q.mu.Unlock()
	return q.EnqueueWait(done, data)
}

// Complete removes input the host has answered, whatever its status.
func (q *Queue) Complete(sequence uint64) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.pending, sequence)
	if sequence > q.next {
		q.next = sequence
	}
	q.freedLocked()
}

// GiveUp drops what waits: the host wrote only a part of sequence, so what was typed after it must not follow. What is
// typed from now on is numbered after it and goes over the next link; link must end. It reports false, and drops nothing,
// when a newer link sends the queue already: that one is told the same.
func (q *Queue) GiveUp(sequence uint64, link Sender) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.owner != link {
		return false
	}
	clear(q.pending)
	q.owner, q.next, q.taken = nil, sequence, sequence
	q.freedLocked()
	return true
}

// Room is how many more inputs fit.
func (q *Queue) Room() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.limit - len(q.pending)
}

// Owner is the link that must send input queued now, or fallback before any link reconciled. A link replaced by a newer
// one still takes keys already on their way to it; left to the old link they were never sent and the terminal went deaf.
func (q *Queue) Owner(fallback Sender) Sender {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.owner == nil {
		return fallback
	}
	return q.owner
}

// After is the pending input past sequence, in order.
func (q *Queue) After(sequence uint64) []Input {
	q.mu.Lock()
	defer q.mu.Unlock()
	var items []Input
	for pending, item := range q.pending {
		if pending > sequence {
			items = append(items, item)
		}
	}
	slices.SortFunc(items, func(a, b Input) int { return cmp.Compare(a.Sequence, b.Sequence) })
	if len(items) > 0 {
		q.taken = max(q.taken, items[len(items)-1].Sequence)
	}
	return items
}

// Reconcile settles pending input against the host's last input sequence after
// a reattach. Entries before it were decided by the host, but their answers
// were lost: they are returned as decided and never sent again. The rest are
// returned in order to send again, before any new input: the one at the host's
// sequence (the host answers it from its journal) and every later one.
// Unconfirmed is input a host that does not know this numbering never answered:
// it may be a different shell, so it is not sent again and the user is told.
func (q *Queue) Reconcile(hostSequence uint64, owner Sender) (decided, resend, unconfirmed []Input) {
	if q == nil {
		return nil, nil, nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	defer q.freedLocked()
	q.owner, q.taken = owner, q.next // what is resent goes as it went
	for sequence, item := range q.pending {
		if sequence < hostSequence {
			decided = append(decided, item)
			delete(q.pending, sequence)
		} else {
			resend = append(resend, item)
		}
	}
	slices.SortFunc(decided, func(a, b Input) int { return cmp.Compare(a.Sequence, b.Sequence) })
	slices.SortFunc(resend, func(a, b Input) int { return cmp.Compare(a.Sequence, b.Sequence) })
	first := q.next + 1
	if len(resend) > 0 {
		first = resend[0].Sequence
	}
	if first > hostSequence+1 {
		// The host does not know this numbering (a new attachment); numbering continues from the host's sequence.
		for _, item := range resend {
			delete(q.pending, item.Sequence)
		}
		unconfirmed, resend = resend, nil
		q.next = hostSequence
	} else if hostSequence > q.next {
		q.next = hostSequence
	}
	return decided, resend, unconfirmed
}
