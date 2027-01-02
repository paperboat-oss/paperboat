// Package filelock is an advisory cross-process lock on one file, released by the kernel when the holder dies,
// so a crash never leaves a stale lock (unlike a lock file that has to be removed).
package filelock

import (
	"context"
	"errors"
	"os"
	"runtime"
	"sync"
	"time"
)

const (
	pollInterval = 25 * time.Millisecond
	briefWait    = 2 * time.Second
)

// Briefly takes the lock for one read and rewrite of a state file that processes share, and returns the release function.
// A lock it cannot have within briefWait costs only the protection against a write at the same moment: the caller goes on.
func Briefly(path string) func() {
	ctx, cancel := context.WithTimeout(context.Background(), briefWait)
	defer cancel()
	release, err := Lock(ctx, path)
	if err != nil {
		return func() {}
	}
	return func() { _ = release() }
}

// ErrHeld is Try's answer for a lock that another holds.
var ErrHeld = errors.New("the file lock is held")

// Try is Lock without a wait.
func Try(path string) (func() error, error) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	release, err := Lock(ctx, path)
	if errors.Is(err, context.Canceled) {
		return nil, ErrHeld
	}
	return release, err
}

// Remove gives a lock from Lock or Try back and removes its file.
func Remove(path string, release func() error) {
	if runtime.GOOS == "windows" { // removes no open file, and so none that another holds by now
		_ = release()
		_ = os.Remove(path)
		return
	}
	_ = os.Remove(path) // while it is held: a waiter then opens the next one
	_ = release()
}

// Lock takes the exclusive lock on path (creating it 0600) and returns the release function. It waits until ctx
// ends: a held lock is never an unbounded wait.
func Lock(ctx context.Context, path string) (func() error, error) {
	file, err := open(path)
	if err != nil {
		return nil, err
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		busy, err := tryLock(file)
		if err == nil && !busy && replaced(file, path) { // its last holder removed it: the lock is on the file that is there now
			_ = unlock(file)
			if file, err = open(path); err != nil {
				return nil, err
			}
			continue
		}
		if err == nil && !busy {
			var once sync.Once
			var releaseErr error
			// Once: a second release on a closed descriptor number another open may now own would unlock that file.
			return func() error { once.Do(func() { releaseErr = unlock(file) }); return releaseErr }, nil
		}
		if err != nil {
			_ = file.Close()
			return nil, err
		}
		timer.Reset(pollInterval)
		select {
		case <-ctx.Done():
			_ = file.Close()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}
