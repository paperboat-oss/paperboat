// Package offlineaudit records the sessions a host starts or refuses while Paperboat is unreachable
// and uploads them on reconnect. Audit fails closed: an event is on disk before the session starts,
// and a full backlog refuses new offline sessions. It also queues the start, refusal and end of every
// managed SSH session, online or offline, because SSH has no server-side admission; the upload cadence
// is bounded (Uploader.MinInterval).
package offlineaudit

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/paperboat-oss/paperboat/cli/internal/atomicfile"
	"github.com/paperboat-oss/paperboat/cli/internal/filelock"
	wire "github.com/paperboat-oss/paperboat/shared/offlineaudit"
	"github.com/paperboat-oss/paperboat/shared/recording"
	"github.com/paperboat-oss/paperboat/shared/serverclock"
)

const (
	// MaxEvents and MaxAge bound the backlog; the server accepts events up to MaxAge old.
	MaxEvents = 10_000
	MaxAge    = 7 * 24 * time.Hour

	KindStarted = "offline_session_started"
	KindRefused = "offline_session_refused"
	// KindEnded is a peer-started exec's end: Outcome is its final state, with ExitCode and DurationMS.
	KindEnded = "offline_session_ended"

	KindSSHStarted = "ssh_session_started"
	KindSSHRefused = "ssh_session_refused"
	KindSSHEnded   = "ssh_session_ended"

	OriginOnline  = "online"
	OriginOffline = "offline"

	ReasonNoScope = "no_scope"
)

// ErrFull refuses a new offline session: it needs Paperboat online.
var ErrFull = errors.New("the offline audit backlog is full; the session needs Paperboat online")

type Event = wire.Event

// Queue is a process's view of the backlog file. During an update the old and the new worker both hold one, so every change
// is made to what the file holds then, under its lock.
type Queue struct {
	path    string
	now     func() time.Time
	mu      sync.Mutex
	events  []Event
	changed chan struct{}
	// Adopt holds the terminal sessions created while Paperboat was unreachable that the server has not been told
	// about yet (an event's OperationID is the session id, PeerAccountID its owner); the Adopter registers them once
	// Paperboat answers. It lives beside the backlog file so that every holder of the backlog also holds it.
	Adopt *Queue
}

func Open(path string, now func() time.Time) (*Queue, error) {
	q, err := open(path, now)
	if err != nil {
		return nil, err
	}
	if q.Adopt, err = open(path+".adopt", now); err != nil {
		return nil, err
	}
	return q, nil
}

func open(path string, now func() time.Time) (*Queue, error) {
	if now == nil {
		now = serverclock.Now
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil { // the lock file's too
		return nil, fmt.Errorf("create the offline audit directory: %w", err)
	}
	q := &Queue{path: path, now: now, changed: make(chan struct{}, 1)}
	if err := q.reloadLocked(); err != nil { // no lock: a start waits for nobody
		return nil, err
	}
	return q, nil
}

// Reload takes over what the file holds: another worker may have added events or removed uploaded ones.
func (q *Queue) Reload() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	defer filelock.Briefly(q.path + ".lock")()
	return q.reloadLocked()
}

func (q *Queue) reloadLocked() error {
	var events []Event
	data, err := os.ReadFile(q.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read the offline audit backlog: %w", err)
	}
	if err == nil {
		if err := json.Unmarshal(data, &events); err != nil || len(events) > MaxEvents {
			return fmt.Errorf("the offline audit backlog %s is unreadable; remove it to continue: %w", q.path, errors.Join(err, errors.New("invalid backlog")))
		}
	}
	known := make(map[string]bool, len(q.events))
	for _, event := range q.events {
		known[event.EventID] = true
	}
	q.events = events
	if slices.ContainsFunc(events, func(event Event) bool { return !known[event.EventID] }) {
		q.signal()
	}
	return nil
}

func (q *Queue) signal() {
	select {
	case q.changed <- struct{}{}:
	default:
	}
}

// Record stores one decision before the caller acts on it. A started session that cannot be
// recorded is refused (ErrFull, or the write error); a refusal is recorded when there is room.
// An event that names its own EventID keeps it, so a later end can refer to its start.
func (q *Queue) Record(event Event) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	defer filelock.Briefly(q.path + ".lock")()
	if err := q.reloadLocked(); err != nil {
		return err
	}
	now := q.now().UTC()
	if len(q.events) >= MaxEvents || len(q.events) > 0 && now.Sub(q.events[0].OccurredAt) >= MaxAge {
		return ErrFull
	}
	if event.EventID == "" {
		id, err := uuid.NewRandom()
		if err != nil {
			return err
		}
		event.EventID = id.String()
	}
	event.OccurredAt = now.Truncate(time.Second)
	next := append(q.events[:len(q.events):len(q.events)], event)
	if err := writeAtomic(q.path, next); err != nil {
		return fmt.Errorf("record the offline session for audit: %w", err)
	}
	q.events = next
	q.signal()
	return nil
}

// recheckInterval is how soon events that another worker recorded at its very end are found without any other reason.
const recheckInterval = 10 * time.Minute

// Changed signals a new event (and, once, a non-empty backlog at open).
func (q *Queue) Changed() <-chan struct{} { return q.changed }

// Oldest returns up to n events in the order they occurred.
func (q *Queue) Oldest(n int) []Event {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]Event(nil), q.events[:min(n, len(q.events))]...)
}

// Remove drops events once the server has stored them.
func (q *Queue) Remove(events []Event) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	defer filelock.Briefly(q.path + ".lock")()
	if err := q.reloadLocked(); err != nil {
		return err
	}
	stored := make(map[string]bool, len(events))
	for _, event := range events {
		stored[event.EventID] = true
	}
	next := slices.DeleteFunc(slices.Clone(q.events), func(event Event) bool { return stored[event.EventID] })
	if err := writeAtomic(q.path, next); err != nil {
		return fmt.Errorf("remove uploaded offline audit events: %w", err)
	}
	q.events = next
	return nil
}

// HasOperation reports whether an event for operationID is queued.
func (q *Queue) HasOperation(operationID string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, event := range q.events {
		if event.OperationID == operationID {
			return true
		}
	}
	return false
}

// hasRecordingChange reports whether a recording's start or stop is queued.
func (q *Queue) hasRecordingChange() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.ContainsFunc(q.events, func(event Event) bool {
		return event.Kind == recording.KindStarted || event.Kind == recording.KindStopped
	})
}

func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.events)
}

func writeAtomic(path string, events []Event) error {
	data, err := json.Marshal(events)
	if err != nil {
		return err
	}
	return atomicfile.Write(path, data, atomicfile.Options{Mode: 0o600, OwnerUID: -1, OwnerGID: -1})
}
