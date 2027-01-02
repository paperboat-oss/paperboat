package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func quickSharedLocks(t *testing.T, beat, silence, wait time.Duration) {
	t.Helper()
	oldBeat, oldSilence, oldWait := sharedLockBeat, sharedLockSilence, sharedLockWait
	t.Cleanup(func() { sharedLockBeat, sharedLockSilence, sharedLockWait = oldBeat, oldSilence, oldWait })
	sharedLockBeat, sharedLockSilence, sharedLockWait = beat, silence, wait
}

func sharedLockRoot(t *testing.T) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "secure-root")
	if err := createSharedLockDirectory(root); err != nil {
		t.Fatal(err)
	}
	return root
}

// heldElsewhere makes a lock held here look like one held for an hour on another computer, which shares no file lock with
// this one.
func heldElsewhere(t *testing.T, lock *sharedLock) {
	t.Helper()
	path := filepath.Join(lock.path, "owner.json")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	owner, _ := json.Marshal(sharedLockOwner{PID: 999999999, Hostname: "another-computer", CreatedAt: time.Now().Add(-time.Hour), Token: lock.token, Kernel: "another-kernel"})
	if err := writeSharedLockOwner(path, owner); err != nil {
		t.Fatal(err)
	}
	lock.releaseKernelLock(true)
}

// otherProcess is the lock as another process has it: newSharedLock would queue behind this one's.
func otherProcess(lock *sharedLock) *sharedLock { return &sharedLock{path: lock.path} }

// A container made again after a restart of its host has another name and another kernel. What its killed pb left is taken
// over within the next command's wait, whatever the clock of the dead one said.
func TestSharedLockOfAnOwnerBeforeARestart(t *testing.T) {
	quickSharedLocks(t, time.Hour, 300*time.Millisecond, 10*time.Second)
	root := sharedLockRoot(t)
	for name, created := range map[string]time.Time{"now": time.Now(), "ahead": time.Now().Add(time.Hour), "behind": time.Now().Add(-time.Hour)} {
		lock := newSharedLock(filepath.Join(root, name+".json.lock"))
		if err := createSharedLockDirectory(lock.path); err != nil {
			t.Fatal(err)
		}
		owner, _ := json.Marshal(sharedLockOwner{PID: 1, Hostname: "the-old-container", CreatedAt: created, Token: "1-1", Kernel: "before-the-restart"})
		if err := writeSharedLockOwner(filepath.Join(lock.path, "owner.json"), owner); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if err := lock.Lock(); err != nil {
			t.Fatalf("clock %s: %v", name, err)
		}
		if waited := time.Since(started); waited < sharedLockSilence {
			t.Errorf("clock %s: taken over after %s, before the owner was silent for long enough", name, waited)
		}
		if err := lock.Unlock(); err != nil {
			t.Fatal(err)
		}
	}
}

// A holder on another computer keeps its lock as long as it lives, however long that is.
func TestSharedLockOfALivingOwnerElsewhereStays(t *testing.T) {
	quickSharedLocks(t, 20*time.Millisecond, 2500*time.Millisecond, 5*time.Second)
	lock := newSharedLock(filepath.Join(sharedLockRoot(t), "profile.json.lock"))
	if err := lock.Lock(); err != nil {
		t.Fatal(err)
	}
	heldElsewhere(t, lock)
	if err := otherProcess(lock).Lock(); !errors.Is(err, errSharedLockTimeout) {
		t.Fatalf("a second holder got in: %v", err)
	}
	if err := lock.Held(); err != nil {
		t.Fatal(err)
	}
	if err := lock.Unlock(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(lock.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("left behind: %v", err)
	}
}

// A computer that slept with the answer to its refresh still to come must not put its tokens over the ones the next holder
// saved meanwhile, nor take that holder's lock away.
func TestAHolderThatStoodStillWritesNothing(t *testing.T) {
	quickSharedLocks(t, time.Hour, 300*time.Millisecond, 10*time.Second)
	secrets := &faultSecretStore{values: map[string]string{}}
	store := ProfileStore{Path: sharedLockRoot(t), Secrets: secrets}
	issuer := "https://api.example.test"
	expired := time.Now().Add(-time.Minute)
	if err := store.Save(Profile{Issuer: issuer, CLIClientSessionID: "cls_1", AccessExpiresAt: expired}, Credential{AccessToken: "access-1", RefreshToken: "refresh-1", ExpiresAt: expired}); err != nil {
		t.Fatal(err)
	}
	slept := newSharedLock(store.profilePath(issuer) + ".lock")
	next := otherProcess(slept)
	answer := func(token string, expires time.Time) RefreshFunc {
		return func(Credential, string) (Credential, string, error) {
			return Credential{AccessToken: "access-" + token, RefreshToken: "refresh-" + token, ExpiresAt: expires}, "cls_1", nil
		}
	}
	_, err := store.credentialWithRefresh(issuer, time.Minute, func(_ Credential, attempt string) (Credential, string, error) {
		slept.stopBeat()
		heldElsewhere(t, slept)
		// The next holder resends the same attempt, gets the same answer, and refreshes once more.
		if _, err := store.credentialWithRefresh(issuer, time.Minute, func(original Credential, again string) (Credential, string, error) {
			if original.RefreshToken != "refresh-1" || again != attempt {
				t.Errorf("the next holder sent %q as another attempt", original.RefreshToken)
			}
			return answer("2", expired)(original, again)
		}, next); err != nil {
			t.Fatal(err)
		}
		if _, err := store.credentialWithRefresh(issuer, time.Minute, answer("3", time.Now().Add(time.Hour)), next); err != nil {
			t.Fatal(err)
		}
		if err := next.Lock(); err != nil { // and a third one holds the lock when the computer wakes up
			t.Fatal(err)
		}
		return answer("2", expired)(Credential{}, "")
	}, slept)
	if !errors.Is(err, ErrCredentialLockLost) {
		t.Errorf("the refresh that slept = %v, want the lost lock", err)
	}
	if err := next.Held(); err != nil {
		t.Errorf("the next holder lost its lock to the one that slept: %v", err)
	}
	if err := next.Unlock(); err != nil {
		t.Fatal(err)
	}
	if credential, err := store.CredentialFor(issuer); err != nil || credential.RefreshToken != "refresh-3" || credential.AccessToken != "access-3" {
		t.Fatalf("saved credential = %q %q, %v; want the newest", credential.AccessToken, credential.RefreshToken, err)
	}
	abandoned := store.under(slept).removeOrMoveAside(store.profilePath(issuer))
	if _, err := store.Load(issuer); err != nil {
		t.Errorf("the newer sign-in is gone: %v", err)
	}
	for name, err := range map[string]error{
		"sign-in removal": abandoned,
		"secret":          store.under(slept).Secrets.Set("ref", "value"),
		"removal":         store.under(slept).Secrets.Delete("ref"),
		"file":            store.under(slept).writeFile(filepath.Join(store.Path, "file"), nil),
	} {
		if !errors.Is(err, ErrCredentialLockLost) {
			t.Errorf("%s written without the lock: %v", name, err)
		}
	}
}

// A waiter that stood still itself does not count that time as the holder's silence.
func TestABeatWatchCountsOnlyWhatItSaw(t *testing.T) {
	watch := beatWatch{}
	watch.silentFor("a")
	watch.looked = watch.looked.Add(-time.Hour)
	if silent := watch.silentFor("a"); silent != time.Second {
		t.Fatalf("silent for %s after a pause of the waiter", silent)
	}
	if silent := watch.silentFor("b"); silent != 0 {
		t.Fatalf("silent for %s after a beat", silent)
	}
}
