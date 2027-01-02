package config

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/filelock"
)

// A container made again on the same volume has a new host name. The lock its killed process left is free at once; the lock
// of a live process in another container on that volume is not, nor one of another computer.
func TestSharedLockOfAMovedOwner(t *testing.T) {
	if kernelID() == "" {
		t.Skip("a new name takes a restart here")
	}
	previous := sharedLockWait
	t.Cleanup(func() { sharedLockWait = previous })
	root := filepath.Join(t.TempDir(), "secure-root")
	if err := createSharedLockDirectory(root); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, kernel string
		live, taken  bool
	}{
		{name: "killed", kernel: kernelID(), taken: true},
		{name: "live", kernel: kernelID(), live: true},
		{name: "other computer", kernel: "another-kernel"},
		{name: "without the file lock"},
	} {
		lock := newSharedLock(filepath.Join(root, test.name+".json.lock"))
		if err := createSharedLockDirectory(lock.path); err != nil {
			t.Fatal(err)
		}
		// The number of a process that does not exist here: in another container it may well live.
		owner, _ := json.Marshal(sharedLockOwner{PID: 999999999, Hostname: "another-container", CreatedAt: time.Now(), Token: "other", Kernel: test.kernel})
		if err := writeSharedLockOwner(filepath.Join(lock.path, "owner.json"), owner); err != nil {
			t.Fatal(err)
		}
		if test.live {
			release, err := filelock.Lock(t.Context(), filepath.Join(root, test.name+".json.lock"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = release() }()
		}
		sharedLockWait = 300 * time.Millisecond
		if test.taken {
			sharedLockWait = 10 * time.Second
		}
		err := lock.Lock()
		if test.taken != (err == nil) || err != nil && !errors.Is(err, errSharedLockTimeout) {
			t.Fatalf("%s: %v", test.name, err)
		}
		if err == nil {
			if err := lock.Unlock(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Who holds the lock also holds the file lock, says so, and leaves neither behind.
func TestSharedLockHoldsTheFileLock(t *testing.T) {
	root := filepath.Join(t.TempDir(), "secure-root")
	if err := createSharedLockDirectory(root); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "profile.json.lock")
	lock := newSharedLock(path)
	if err := lock.Lock(); err != nil {
		t.Fatal(err)
	}
	var owner sharedLockOwner
	if b, err := os.ReadFile(filepath.Join(lock.path, "owner.json")); err != nil || json.Unmarshal(b, &owner) != nil || owner.Kernel != kernelID() {
		t.Fatalf("owner = %+v, %v", owner, err)
	}
	if owner.Kernel != "" {
		short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if _, err := filelock.Lock(short, path); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the file lock is free while the lock is held: %v", err)
		}
	}
	if err := lock.Unlock(); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("left behind: %v, %v", entries, err)
	}
}
