package runtime

import (
	"context"
	"errors"
	"os"
	"sync"

	"github.com/paperboat-oss/paperboat/edge/internal/store"
	"github.com/paperboat-oss/paperboat/edge/internal/usage"
)

// UsageState keeps the reports this process has still to deliver on disk. During an install the replaced process and its
// replacement both have some: the replaced one then writes a file of its own, which the replacement takes over.
type UsageState struct {
	Path, Epoch string
	Queue       *usage.Queue

	mu       sync.Mutex // one write at a time; guards replaced
	replaced bool
}

func (s *UsageState) Save() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveLocked()
}

func (s *UsageState) saveLocked() error {
	state := store.State{Version: store.CurrentVersion, CounterEpoch: s.Epoch, PendingUsage: s.Queue.Snapshot()}
	if !s.replaced {
		return store.Save(s.Path, state)
	}
	left := store.LeftPath(s.Path, s.Epoch)
	if len(state.PendingUsage.Reports) > 0 {
		return store.Save(left, state)
	}
	if err := os.Remove(left); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// Leave gives Path to the replacement.
func (s *UsageState) Leave() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replaced = false
	return s.saveLocked()
}

// TakeLeft queues what replaced processes could not deliver. They may still deliver it too: the server counts a report
// once, by its operation id.
func (s *UsageState) TakeLeft() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.replaced { // the file is its own
		return nil
	}
	return store.TakeLeft(s.Path, func(left store.State) error {
		for _, report := range left.PendingUsage.Reports {
			if err := s.Queue.Enqueue(report); err != nil {
				return err
			}
		}
		return s.saveLocked()
	})
}

type Persistence struct {
	Path    string
	Restore func(store.State) error
	Save    func() error
}

func (p Persistence) Start(context.Context) error {
	if p.Path == "" || p.Restore == nil || p.Save == nil {
		return errors.New("invalid persistence component")
	}
	state, err := store.Load(p.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return p.Restore(state)
}

func (p Persistence) Shutdown(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return p.Save()
}
