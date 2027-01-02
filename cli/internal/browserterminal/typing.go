package browserterminal

import (
	"sync"
	"sync/atomic"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/protocol"
	"github.com/paperboat-oss/paperboat/cli/internal/inputqueue"
)

const (
	typingRecords     = 256
	typingRecordBytes = 32 << 10
	// typingInFlight is how many records wait for the machine's answer; what is typed past it is added to one record.
	typingInFlight = 128
)

// What a person is told about their typing (the "typing" event's "lost").
const (
	typingRefused     = "refused"     // the machine did not take it
	typingUnconfirmed = "unconfirmed" // it may not have arrived, and is not sent again
)

// typing is what a person types into one terminal, over every connection to it. It is kept until the machine answered
// it, and the next connection sends the rest again under the same numbers, so the program gets it once.
type typing struct {
	mu         sync.Mutex
	owner      string // the machine counts the numbers under this name
	queue      *inputqueue.Queue
	generation uint64 // the run of the program it was typed for
	lost       string // what its person was not told yet on a screen that stays
	connection string // a page's latest connection

	interrupt atomic.Bool // a Ctrl-C was typed: it does not wait behind what the program does not read
}

// open returns the name for the next attach. Who may only watch sends nothing: what is left is given up, and typing
// after it goes by a new name, so that nothing late of an older connection can take its numbers.
func (t *typing) open(viewer bool) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if viewer && t.owner != "" {
		t.giveUpLocked()
		t.owner = ""
	}
	if viewer {
		return "", nil
	}
	if t.owner == "" {
		owner, err := randomID("typing")
		if err != nil {
			return "", err
		}
		t.owner = owner
	}
	return t.owner, nil
}

func (t *typing) giveUpLocked() {
	if t.waitingLocked() {
		t.lost = typingUnconfirmed
	}
	t.queue = nil
}

func (t *typing) waitingLocked() bool { return t.queue != nil && len(t.queue.After(0)) > 0 }

func (t *typing) queueLocked() *inputqueue.Queue {
	if t.queue == nil {
		t.queue = inputqueue.New(typingRecords)
	}
	return t.queue
}

// attached makes link the one that sends, from what the machine last had, and returns the queue it sends. Typing for a
// run of the program that is over is never typed into the next.
func (t *typing) attached(generation, last uint64, link inputqueue.Sender) *inputqueue.Queue {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.generation != 0 && t.generation != generation {
		t.giveUpLocked()
	}
	t.generation = generation
	queue := t.queueLocked()
	if _, _, unconfirmed := queue.Reconcile(last, link); len(unconfirmed) > 0 {
		t.lost = typingUnconfirmed
	}
	return queue
}

// over is a wait that has ended.
var over = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

// add takes data in and wakes the connection that sends; with none it waits for the next one. A full queue waits for
// room until done; without done nothing waits, and data goes in whole or not at all.
func (t *typing) add(done <-chan struct{}, data []byte) (int, error) {
	t.mu.Lock()
	queue := t.queueLocked()
	t.mu.Unlock()
	if done == nil {
		if records := (len(data) + typingRecordBytes - 1) / typingRecordBytes; records > 1 && records > queue.Room() {
			return 0, inputqueue.ErrFull
		}
		done = over
	}
	for taken := 0; taken < len(data); {
		chunk := data[taken:min(len(data), taken+typingRecordBytes)]
		if _, err := queue.EnqueueMerged(done, chunk, typingRecordBytes); err != nil {
			return taken, err
		}
		taken += len(chunk)
		if string(data) == "\x03" {
			t.interrupt.Store(true)
		}
		if link := queue.Owner(nil); link != nil {
			_, _ = link.SendPending()
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.queue != queue { // given up in the meantime
		t.lost = typingUnconfirmed
	}
	return len(data), nil
}

// answered settles one record of link's queue and returns what its person is told now.
func (t *typing) answered(queue *inputqueue.Queue, link inputqueue.Sender, sequence uint64, status string) (lost string) {
	if status != "uncertain" {
		queue.Complete(sequence)
	} else if !queue.GiveUp(sequence, link) {
		return ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if queue != t.queue {
		return "" // of a connection whose typing was given up
	}
	switch status {
	case "accepted":
	case "uncertain":
		lost = typingUnconfirmed
	default:
		lost = typingRefused
	}
	t.lost = lost
	return lost
}

// takeLost returns what the person is told once on the screen just drawn.
func (t *typing) takeLost() (lost string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	lost, t.lost = t.lost, ""
	return lost
}

// startTyping makes this connection the one that sends, from what the machine has.
func (connection *client) startTyping(state terminalAttachState) {
	connection.typed = make(chan struct{}, 1)
	connection.sentInput = max(state.InputSequence, 1) - 1 // its last one again: the answer to it may be lost
	connection.answeredInput.Store(connection.sentInput)
	connection.queue = connection.typing.attached(state.Generation, state.InputSequence, connection)
	_, _ = connection.SendPending()
}

// SendPending wakes the writer, which sends what this connection has not sent (inputqueue.Sender).
func (connection *client) SendPending() (uint64, error) {
	select {
	case connection.typed <- struct{}{}:
	default:
	}
	return 0, nil
}

// takeAnswer is the machine's answer to one record. It fails when only a part of it was written: the machine takes
// nothing more over this connection, and the next one goes on.
func (connection *client) takeAnswer(sequence uint64, status string) error {
	if connection.queue == nil || sequence == 0 {
		return nil
	}
	connection.answeredInput.Store(sequence)
	if lost := connection.typing.answered(connection.queue, connection, sequence, status); lost != "" {
		connection.emit("typing", map[string]any{"lost": lost})
	}
	if status == "uncertain" {
		return &terminalConnectError{state: "reconnecting", code: "connection_lost", message: "The machine took only a part of what was typed. Reconnecting."}
	}
	_, _ = connection.SendPending()
	return nil
}

// writeTyped sends what was typed and this connection has not sent, unless a newer one does.
func (connection *client) writeTyped(send func(payload []byte) error) error {
	if connection.stopping.Load() || connection.queue.Owner(nil) != connection {
		return nil
	}
	if connection.sentInput >= connection.answeredInput.Load()+typingInFlight && !connection.typing.interrupt.Swap(false) {
		return nil
	}
	for _, input := range connection.queue.After(connection.sentInput) {
		payload, err := protocol.EncodeTerminalInput(protocol.TerminalInputFrame{StreamID: connection.streamID, Sequence: input.Sequence, Data: input.Data}, nil)
		if err == nil {
			err = send(payload)
		}
		if err != nil {
			return err
		}
		connection.sentInput = input.Sequence
	}
	return nil
}
