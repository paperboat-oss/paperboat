package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/filelock"
)

// A process number says nothing about an owner under another host name, and a browser sign-in holds its lock until it is
// approved. So a holder writes a new value into the lock directory every sharedLockBeat, and a waiter that saw no new one
// for sharedLockSilence of its own time takes the lock over. No clock is compared with another computer's. Variables so
// tests can wait less.
var (
	sharedLockBeat    = 5 * time.Second
	sharedLockSilence = 30 * time.Second // well below sharedLockWait: the next command gets in within its wait
)

// ErrCredentialLockLost stops a holder that stood still (a computer asleep) while another pb took its lock over.
var ErrCredentialLockLost = errors.New("another pb took over this sign-in while this one stood still; run the command again")

func sharedLockBeatFile(path, token string) string {
	return filepath.Join(path, "beat-"+filepath.Base(token))
}

func readSharedLockOwner(path string) (owner sharedLockOwner, ok bool) {
	b, err := os.ReadFile(filepath.Join(path, "owner.json"))
	return owner, err == nil && json.Unmarshal(b, &owner) == nil
}

// taken says whether another process has the lock now: its record is there, or not there yet. A damaged record is still
// this holder's, whoever takes the lock over writes a new one.
func (l *sharedLock) taken() bool {
	b, err := os.ReadFile(filepath.Join(l.path, "owner.json"))
	var owner sharedLockOwner
	return err != nil || len(b) == 0 || json.Unmarshal(b, &owner) == nil && owner.Token != l.token
}

// beat writes the next value while the lock is still this holder's.
func (l *sharedLock) beat() error {
	if l.taken() {
		return ErrCredentialLockLost
	}
	now := time.Now().UnixNano()
	file, err := os.OpenFile(sharedLockBeatFile(l.path, l.token), os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return nil // a waiter may take the lock over then, and the next check says so
	}
	_, _ = file.WriteString(strconv.FormatInt(now, 10))
	_ = file.Close()
	l.beaten.Store(now)
	return nil
}

// startBeat beats until stopBeat. Most holders are done before the first one.
func (l *sharedLock) startBeat() {
	l.beaten.Store(time.Now().UnixNano())
	stop, done := make(chan struct{}), make(chan struct{})
	ticker := time.NewTicker(sharedLockBeat)
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				_ = l.beat() // one that fails may be a file system gone for a moment; Held tells a lost lock
			}
		}
	}()
	l.stop = func() { close(stop); <-done }
}

func (l *sharedLock) stopBeat() {
	if l.stop != nil {
		l.stop()
		l.stop = nil
	}
}

// Held says whether the lock is still this holder's; every write under the lock asks first. One that stood still beats
// before it asks, so that a waiter about to take the lock over sees it.
func (l *sharedLock) Held() error {
	if since := time.Now().UnixNano() - l.beaten.Load(); since < 0 || since > int64(sharedLockBeat) {
		if err := l.beat(); err != nil {
			return err
		}
	}
	if l.taken() {
		return ErrCredentialLockLost
	}
	return nil
}

// foreignBeat is the last value of an owner that only its beat can tell from a dead one: under another host name, and not
// on this kernel, where its file lock says it. "" for any other.
func foreignBeat(path, hostname string) string {
	owner, ok := readSharedLockOwner(path)
	if !ok || owner.Hostname == hostname || owner.Kernel != "" && owner.Kernel == kernelID() {
		return ""
	}
	value, _ := os.ReadFile(sharedLockBeatFile(path, owner.Token))
	return owner.Token + " " + string(value)
}

// beatWatch adds up how long a waiter saw the same value.
type beatWatch struct {
	value  string
	silent time.Duration
	looked time.Time
}

// silentFor looks once. A pause of the waiter itself counts as one second at most: the holder may have stood still with it.
func (w *beatWatch) silentFor(value string) time.Duration {
	now := time.Now()
	if value == "" || value != w.value {
		w.value, w.silent = value, 0
	} else {
		w.silent += min(now.Sub(w.looked), time.Second)
	}
	w.looked = now
	return w.silent
}

// heldSecrets writes to the credential store only while the lock is held.
type heldSecrets struct {
	SecretStore
	held func() error
}

func (s heldSecrets) Set(ref, value string) error {
	if err := s.held(); err != nil {
		return err
	}
	return s.SecretStore.Set(ref, value)
}

func (s heldSecrets) Delete(ref string) error {
	if err := s.held(); err != nil {
		return err
	}
	return s.SecretStore.Delete(ref)
}

// under is the store for what runs under lock: it writes nothing once another process took the lock over.
func (s ProfileStore) under(lock credentialLock) ProfileStore {
	shared, ok := lock.(*sharedLock)
	if !ok || shared != nil {
		return s
	}
	outer := s.held
	s.held = func() error {
		if outer != nil {
			if err := outer(); err != nil {
				return err
			}
		}
		return shared.Held()
	}
	s.Secrets = heldSecrets{s.Secrets, shared.Held}
	return s
}

func (s ProfileStore) stillHeld() error {
	if s.held == nil {
		return nil
	}
	return s.held()
}

func (s ProfileStore) writeFile(path string, data []byte) error {
	if err := s.stillHeld(); err != nil {
		return err
	}
	return atomicWrite(path, data, 0o600)
}

func (s ProfileStore) removeFile(path string) error {
	if err := s.stillHeld(); err != nil {
		return err
	}
	return os.Remove(path)
}

// releaseKernelLock gives the file lock back. Its file goes only with this holder's own lock: after a takeover it is the
// next holder's.
func (l *sharedLock) releaseKernelLock(ours bool) {
	if l.held == nil {
		return
	}
	if ours {
		filelock.Remove(strings.TrimSuffix(l.path, ".d"), l.held)
	} else {
		_ = l.held()
	}
	l.held = nil
}
