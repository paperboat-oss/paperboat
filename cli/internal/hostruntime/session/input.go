package session

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/pty"
)

type InputStatus string

const (
	InputAccepted  InputStatus = "accepted"
	InputDuplicate InputStatus = "duplicate"
	InputRejected  InputStatus = "rejected"
	InputUncertain InputStatus = "uncertain"
)

var (
	ErrInvalidInput     = errors.New("invalid input identity")
	ErrInputConflict    = errors.New("input id reused with different content")
	ErrInputSequence    = errors.New("input sequence is not contiguous")
	ErrInputUncertain   = errors.New("previous input delivery is uncertain")
	ErrStaleGeneration  = errors.New("stale process generation")
	ErrInputUnknown     = errors.New("input decision not found")
	ErrInputJournalFull = errors.New("input decision journal is full")
)

type StaleGenerationError struct{ CurrentGeneration uint64 }

func (e *StaleGenerationError) Error() string {
	return fmt.Sprintf("current generation %d: %v", e.CurrentGeneration, ErrStaleGeneration)
}
func (e *StaleGenerationError) Unwrap() error { return ErrStaleGeneration }

type InputKey struct {
	ClientID     string
	AttachmentID string
	Generation   uint64
	// InputSequence is monotonically increasing for one client, attachment,
	// and process generation. It is the only identity used by the live
	// terminal protocol. InputID is retained solely so old on-disk fixtures can
	// be read while development migrations are in flight; new callers must set
	// InputSequence.
	InputSequence uint64
	InputID       string
	// InputOwner names typing that goes on over several attachments, each with an id of its own (a browser's): its
	// sequence and its decisions belong to this name, not to the client and the attachment.
	InputOwner string `json:",omitempty"`
	// Lease is the attach the input came through (0: not checked). It is no part of the input's identity.
	Lease uint64
}

type InputDecision struct {
	Status        InputStatus `json:"status"`
	InputSequence uint64      `json:"input_sequence"`
	BytesWritten  int         `json:"bytes_written"`
	WriteError    string      `json:"write_error,omitempty"`
	// InterruptThrough and InterruptDiscarded answer a lone Ctrl-C, whatever the terminal mode: everything
	// published up to InterruptThrough predates it, and Discarded says the queued output up to there was
	// replaced by a screen. The client holds output until this arrives.
	InterruptThrough   uint64 `json:"interrupt_through,omitempty"`
	InterruptDiscarded bool   `json:"interrupt_discarded,omitempty"`
	hash               [sha256.Size]byte
}

type InputWriter interface{ Write([]byte) (int, error) }

type InputJournal struct {
	mu        sync.Mutex
	current   uint64
	max       int
	decisions map[InputKey]InputDecision
	last      map[inputCursor]*inputState
	uses      uint64
	// attached reports whether a link holds the attachment; nil: every one is taken for held.
	attached func(attachmentID string) bool
}

// inputState is what the journal knows of one cursor's input.
type inputState struct {
	last    uint64
	writing bool // last is being written: nothing follows it yet
	// blocked refuses input of links with a lower lease: they met a record of which only a part was written, and what
	// they send after it must not follow that part. A newer link starts after it.
	blocked    uint64
	attachment string // the latest it came through
	used       uint64 // the journal's uses then
	more       bool   // decisions before the last one are kept too
}

func (j *InputJournal) touchLocked(state *inputState, attachmentID string) {
	j.uses++
	state.attachment, state.used = attachmentID, j.uses
}

type inputCursor struct {
	clientID     string
	attachmentID string
	inputOwner   string
	generation   uint64
}

// cursor is whose sequence key counts in.
func (key InputKey) cursor() inputCursor {
	if key.InputOwner != "" {
		return inputCursor{inputOwner: key.InputOwner, generation: key.Generation}
	}
	return inputCursor{clientID: key.ClientID, attachmentID: key.AttachmentID, generation: key.Generation}
}

func NewBoundedInputJournal(generation uint64, max int) *InputJournal {
	return &InputJournal{current: generation, max: max, decisions: make(map[InputKey]InputDecision), last: make(map[inputCursor]*inputState)}
}

// SetGeneration moves the journal to a new process generation. Input of an older generation is refused
// as stale, so its decisions are dropped.
func (j *InputJournal) SetGeneration(generation uint64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.current = generation
	for key := range j.decisions {
		if key.Generation != generation {
			delete(j.decisions, key)
		}
	}
	for cursor := range j.last {
		if cursor.generation != generation {
			delete(j.last, cursor)
		}
	}
}

// InputDecisionWindow is how many recent sequenced decisions are kept per client, attachment and
// generation. A sequenced client resends only input it has not seen decided, which is never more than
// its outstanding window; an older sequence is refused as out of order, never written twice. Without the
// window a session refused all input after MaxInputDecisions writes.
const InputDecisionWindow = 256

// forgetBeforeWindowLocked drops the sequenced decision that just left the window; j.mu is held.
func (j *InputJournal) forgetBeforeWindowLocked(key InputKey) {
	if key.InputSequence > InputDecisionWindow {
		old := key
		old.InputSequence -= InputDecisionWindow
		delete(j.decisions, old)
	}
}

// makeRoomLocked cuts the input unused longest whose attachment nobody holds to its last decision, which a client that
// did not hear it asks for again; where nothing more is kept, that goes too. own is not touched. j.mu is held.
func (j *InputJournal) makeRoomLocked(own inputCursor) bool {
	for len(j.decisions) >= j.max {
		var oldest *inputState
		var of inputCursor
		for cursor, state := range j.last {
			if cursor == own || j.attached == nil || j.attached(state.attachment) {
				continue
			}
			if oldest == nil || state.more && !oldest.more || state.more == oldest.more && state.used < oldest.used {
				oldest, of = state, cursor
			}
		}
		if oldest == nil {
			return false
		}
		key := InputKey{ClientID: of.clientID, AttachmentID: of.attachmentID, InputOwner: of.inputOwner, Generation: of.generation, InputSequence: oldest.last}
		if !oldest.more {
			delete(j.decisions, key)
			delete(j.last, of)
			continue
		}
		oldest.more = false
		for range min(InputDecisionWindow, oldest.last) - 1 {
			key.InputSequence--
			delete(j.decisions, key)
		}
	}
	return true
}

func (j *InputJournal) Write(key InputKey, data []byte, writer InputWriter) (InputDecision, error) {
	return j.writeHeld(key, data, writer, func() error { return nil })
}

// writeHeld is Write for input whose link must still hold its attachment when the input is recorded, so that nothing is
// added behind the LastSequence a newer link was given.
func (j *InputJournal) writeHeld(key InputKey, data []byte, writer InputWriter, held func() error) (InputDecision, error) {
	if key.ClientID == "" || key.AttachmentID == "" || key.Generation == 0 || (key.InputSequence == 0 && key.InputID == "") || writer == nil {
		return InputDecision{}, ErrInvalidInput
	}
	lease, attachmentID := key.Lease, key.AttachmentID
	key, legacy := normalizeInputKey(key)
	hash := sha256.Sum256(data)
	cursor := key.cursor()
	j.mu.Lock()
	state := j.last[cursor]
	if previous, ok := j.decisions[key]; ok {
		if state != nil && previous.hash == hash && previous.Status == InputUncertain {
			state.blocked = max(state.blocked, lease+1)
		}
		j.mu.Unlock()
		if previous.hash != hash {
			return InputDecision{}, ErrInputConflict
		}
		if legacy && previous.Status == InputAccepted {
			previous.Status = InputDuplicate
		}
		return publicDecision(previous), nil
	}
	if !j.makeRoomLocked(cursor) {
		j.mu.Unlock()
		return InputDecision{}, ErrInputJournalFull
	}
	if key.Generation != j.current {
		current := j.current
		j.mu.Unlock()
		return InputDecision{}, &StaleGenerationError{CurrentGeneration: current}
	}
	var before inputState
	if state != nil && key.InputSequence != 0 {
		before = *state
		if state.writing || lease < state.blocked {
			j.mu.Unlock()
			return InputDecision{}, ErrInputUncertain
		}
		if key.InputSequence != state.last+1 {
			j.mu.Unlock()
			return InputDecision{}, ErrInputSequence
		}
	}
	if err := held(); err != nil {
		j.mu.Unlock()
		return InputDecision{}, err
	}
	// Reserve the identity before touching the PTY. A process crash, worker
	// replacement, or short write therefore leaves an explicit uncertain
	// decision that a reconnect can query instead of guessing whether bytes
	// reached the workload.
	decision := InputDecision{Status: InputUncertain, InputSequence: key.InputSequence, hash: hash}
	j.decisions[key] = decision
	if key.InputSequence != 0 {
		if state == nil {
			state = &inputState{}
			j.last[cursor] = state
		}
		state.last, state.more, state.writing = key.InputSequence, before.last != 0, true
		j.touchLocked(state, attachmentID)
		j.forgetBeforeWindowLocked(key)
	}
	j.mu.Unlock()
	n, err := writer.Write(data)
	if n == 0 && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		// The caller was gone before the first byte and hears no answer. Nothing was decided: what it sends again on its
		// next link is written then.
		j.release(key, before)
		return InputDecision{}, err
	}
	decision.BytesWritten = n
	switch {
	case n == len(data):
		decision.Status = InputAccepted
	case n == 0:
		decision.Status = InputRejected
	default:
		decision.Status = InputUncertain
	}
	if errors.Is(err, pty.ErrInterrupted) {
		// The user's interrupt discarded the rest, as the line discipline does: final, never to be resent.
		decision.Status, decision.WriteError = InputAccepted, "interrupted"
	} else if err != nil {
		decision.WriteError = "pty_write_failed"
		if n > 0 && n < len(data) {
			decision.Status = InputUncertain
		}
	}
	if key.InputSequence != 0 {
		decision.InputSequence = key.InputSequence
	}
	j.mu.Lock()
	if current, exists := j.decisions[key]; exists && current.hash == hash {
		j.decisions[key] = decision
	}
	if key.InputSequence != 0 {
		state.writing = false
		if decision.Status == InputUncertain {
			state.blocked = max(state.blocked, lease+1)
		}
	}
	j.mu.Unlock()
	return publicDecision(decision), nil
}

// release takes back the reservation of key, whose cursor was at before.
func (j *InputJournal) release(key InputKey, before inputState) {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.decisions, key)
	state := j.last[key.cursor()]
	if key.InputSequence == 0 || state == nil || state.last != key.InputSequence {
		return
	}
	if before.last == 0 {
		delete(j.last, key.cursor())
	} else {
		state.last, state.writing = before.last, false
	}
}

func (j *InputJournal) Query(key InputKey) (InputDecision, error) {
	key, _ = normalizeInputKey(key)
	j.mu.Lock()
	defer j.mu.Unlock()
	decision, ok := j.decisions[key]
	if !ok {
		return InputDecision{}, ErrInputUnknown
	}
	return publicDecision(decision), nil
}

// LastSequence returns the highest durable sequence for one terminal input
// identity. A reconnect uses it to resume at the next sequence without
// replaying an input whose delivery result is unknown. key names the attachment that goes on with it.
func (j *InputJournal) LastSequence(key InputKey) uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	state := j.last[key.cursor()]
	if state == nil {
		return 0
	}
	j.touchLocked(state, key.AttachmentID)
	return state.last
}

// refuses reports whether key's link met a half-written record: nothing it sends is taken any more.
func (j *InputJournal) refuses(key InputKey) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	state := j.last[key.cursor()]
	return state != nil && key.Lease < state.blocked
}

func normalizeInputKey(key InputKey) (InputKey, bool) {
	key.Lease = 0
	if key.InputOwner != "" {
		key.ClientID, key.AttachmentID = "", ""
	}
	if key.InputSequence != 0 {
		key.InputID = ""
		return key, false
	}
	return key, true
}

func publicDecision(decision InputDecision) InputDecision {
	decision.hash = [sha256.Size]byte{}
	return decision
}
