package filelock

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The lock excludes a second holder (the kernel drops it when a process dies, which Close models),
// waits only as long as its context, and is free again after release.
func TestLockExcludesAndIsBoundedByTheContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.lock")
	release, err := Lock(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := Lock(short, path); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a held lock was taken or the wait was unbounded: %v", err)
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	if err := release(); err != nil {
		t.Fatalf("a second release must be a no-op, not touch a reused descriptor: %v", err)
	}
	again, err := Lock(context.Background(), path)
	if err != nil {
		t.Fatalf("lock not free after release: %v", err)
	}
	if err := again(); err != nil {
		t.Fatal(err)
	}
}

// Briefly excludes other processes, but a lock that stays held or cannot be made does not stop the caller.
func TestBrieflyGoesOnWithoutTheLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.lock")
	release := Briefly(path)
	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := Lock(short, path); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Briefly did not hold the lock: %v", err)
	}
	started := time.Now()
	Briefly(path)()
	if waited := time.Since(started); waited < briefWait/2 || waited > 10*briefWait {
		t.Fatalf("a held lock was waited for %v", waited)
	}
	release()
	Briefly(filepath.Join(path, "no-directory", "state.lock"))()
}

func TestTryAndRemove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.lock")
	release, err := Try(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Try(path); !errors.Is(err, ErrHeld) {
		t.Fatalf("a held lock = %v", err)
	}
	Remove(path, release)
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the lock file is still there: %v", err)
	}
	if release, err = Try(path); err != nil {
		t.Fatal(err)
	}
	_ = release()
	if _, err := Try(filepath.Join(path, "no-directory", "state.lock")); err == nil || errors.Is(err, ErrHeld) {
		t.Fatalf("a lock that cannot be made = %v", err)
	}
}
