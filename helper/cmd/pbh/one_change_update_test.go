package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/shared/installation"
)

// useUpdateLock gives the test both locks; holder has the update's until the test ends.
func useUpdateLock(t *testing.T, holder string) {
	t.Helper()
	useMachineLock(t, "", 300*time.Millisecond)()
	before, file := updateLockPath, filepath.Join(t.TempDir(), "update-lock")
	t.Cleanup(func() { updateLockPath = before })
	updateLockPath = func(string) string { return file }
	if err := os.WriteFile(file, []byte(holder+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Close() })
	if err := syscall.Flock(int(held.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
}

// An update starts the service again, so nothing may take the service or its database away beside one, whatever the update does just now.
func TestUninstallAndRestoreWaitForAnUpdate(t *testing.T) {
	root, here, env := isRoot, serverHere, uninstallEnvFor
	t.Cleanup(func() { isRoot, serverHere, uninstallEnvFor = root, here, env })
	isRoot, serverHere = func() bool { return true }, func() bool { return false }
	dir := t.TempDir()
	uninstallEnvFor = func() uninstallEnv {
		touched := func(context.Context, string, ...string) (string, error) { t.Error("uninstall went on"); return "", nil }
		return uninstallEnv{systemctl: touched, run: touched, unitDir: dir, runtimeDir: dir, paths: newFakeHost(t, "60000 65535").paths,
			binaries: filepath.Join(dir, "lib"), binary: filepath.Join(dir, "pbh"),
			teardown:   func(context.Context) error { t.Error("uninstall went on"); return nil },
			removeLogs: func(context.Context, io.Writer) error { return nil }}
	}
	for name, run := range map[string]func(io.Writer) error{
		"pbh uninstall": func(out io.Writer) error { return uninstall(t.Context(), false, true, out) },
		"pbh restore": func(out io.Writer) error {
			return restoreCommand(t.Context(), restoreOptions{to: "latest", yes: true}, out)
		},
		"pbh restore --undo": func(out io.Writer) error {
			return restoreCommand(t.Context(), restoreOptions{undo: true}, out)
		},
	} {
		t.Run(name, func(t *testing.T) {
			useUpdateLock(t, "pbh update")
			var out strings.Builder
			err := run(&out)
			if err == nil || !strings.Contains(err.Error(), "pbh update is still changing this machine") || !strings.Contains(out.String(), "Waiting for pbh update") {
				t.Errorf("beside an update: %v, %q", err, out.String())
			}
		})
	}
}

// The server takes an update's "failed" for its last word on that version. One that only found the machine busy says what it waits for and
// leaves no last word, so that the service starts it again when it next asks.
func TestAnUpdateThatMeetsAnotherCommandIsTriedAgain(t *testing.T) {
	for name, test := range map[string]struct {
		kind string
		hold func(t *testing.T)
	}{
		"an update beside a restore": {installation.TaskUpdate, func(t *testing.T) { useUpdateLock(t, "pbh restore") }},
		"a backup beside a restore":  {installation.TaskBackup, func(t *testing.T) { useUpdateLock(t, "pbh restore") }},
		"an update beside an apply":  {installation.TaskUpdate, func(t *testing.T) { useMachineLock(t, "pbh apply", 300*time.Millisecond) }},
	} {
		t.Run(name, func(t *testing.T) {
			test.hold(t)
			dir := t.TempDir()
			if err := writeTask(dir, installation.TaskReport{ID: "one", State: installation.TaskRunning}); err != nil {
				t.Fatal(err)
			}
			var out strings.Builder
			if err := updateTask(t.Context(), updateTaskOptions{dir: dir, id: "one", kind: test.kind, target: "2099.01.01.1"}, &out); err == nil {
				t.Error("it went on")
			}
			if task, err := readTask(dir); task != nil || err != nil {
				t.Errorf("its last word: %+v %v", task, err)
			}
			if !strings.Contains(out.String(), "running Waiting for pbh ") {
				t.Errorf("it does not say what it waits for: %q", out.String())
			}
		})
	}
}

// Two updates never wait for each other: the second would go on with what it knew before the first.
func TestASecondUpdateIsRefusedAtOnce(t *testing.T) {
	useUpdateLock(t, "pbh update")
	dir, out := t.TempDir(), strings.Builder{}
	if err := updateTask(t.Context(), updateTaskOptions{dir: dir, id: "one", kind: installation.TaskUpdate, target: "2099.01.01.1"}, &out); err != errUpdateRuns || strings.Contains(out.String(), "Waiting") {
		t.Fatalf("%v, %q", err, out.String())
	}
}

// What an update was started for may be gone after a restore, and after an uninstall there is nothing to update: one that waited for
// either stops without a last word, and it never makes the folder again that the uninstall removed.
func TestAnUpdateThatWaitedForAnotherCommandDoesNotGoOn(t *testing.T) {
	for holder, removed := range map[string]bool{"pbh restore": false, "pbh uninstall": true} {
		t.Run(holder, func(t *testing.T) {
			useMachineLock(t, "", time.Minute)()
			dir := filepath.Join(t.TempDir(), "state")
			if err := writeTaskIn(dir); err != nil {
				t.Fatal(err)
			}
			held, err := tryLock(updateLockPath(dir), holder)
			if err != nil {
				t.Fatal(err)
			}
			time.AfterFunc(600*time.Millisecond, func() {
				if removed {
					_ = os.RemoveAll(dir)
				}
				held.Close()
			})
			var out strings.Builder
			if err := updateTask(t.Context(), updateTaskOptions{dir: dir, id: "one", kind: installation.TaskUpdate, target: "2020.01.01.1"}, &out); err == nil {
				t.Error("it went on")
			}
			if !strings.Contains(out.String(), "Waiting for "+holder) {
				t.Errorf("it did not wait: %q", out.String())
			}
			if task, err := readTask(dir); task != nil || err != nil {
				t.Errorf("its last word: %+v %v", task, err)
			}
			if _, err := os.Stat(dir); removed != os.IsNotExist(err) {
				t.Errorf("the state folder: %v", err)
			}
		})
	}
}

func writeTaskIn(dir string) error {
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	return writeTask(dir, installation.TaskReport{ID: "one", State: installation.TaskRunning})
}

const settingsWithBackups = `PAPERBOAT_PARTS=database
PAPERBOAT_BACKUP_TO_TYPE=s3
PAPERBOAT_BACKUP_TO_ENDPOINT=s3.example.test
PAPERBOAT_BACKUP_TO_REGION=eu
PAPERBOAT_BACKUP_TO_BUCKET=boat
PAPERBOAT_BACKUP_TO_ACCESS_KEY=key-1
PAPERBOAT_BACKUP_TO_SECRET_KEY=secret-1
`

// useRestoreSettings makes this a machine whose settings file is at the returned path.
func useRestoreSettings(t *testing.T) string {
	t.Helper()
	root, before := isRoot, settingsPath
	t.Cleanup(func() { isRoot, settingsPath = root, before })
	isRoot, settingsPath = func() bool { return true }, filepath.Join(t.TempDir(), "paperboat.env")
	return settingsPath
}

// An open question must not keep every apply and update waiting, so pbh restore --to asks before it takes the locks. Without a
// terminal it says at once that it cannot ask, whoever has them.
func TestARestoreAsksBeforeItLocks(t *testing.T) {
	if err := os.WriteFile(useRestoreSettings(t), []byte(settingsWithBackups), 0o600); err != nil {
		t.Fatal(err)
	}
	useUpdateLock(t, "pbh update")
	var out strings.Builder
	err := restoreCommand(t.Context(), restoreOptions{to: "latest"}, &out)
	if err == nil || !strings.Contains(err.Error(), "say --yes") || strings.Contains(out.String(), "Waiting") {
		t.Fatalf("%v, %q", err, out.String())
	}
}

// A Paperboat that came while the restore waited for the locks: nobody was asked about its database.
func TestARestoreLooksAgainAfterItWaited(t *testing.T) {
	path := useRestoreSettings(t)
	release := useMachineLock(t, "pbh apply", time.Minute)
	lock := updateLockPath
	t.Cleanup(func() { updateLockPath = lock })
	free := filepath.Join(t.TempDir(), "update-lock")
	updateLockPath = func(string) string { return free }
	time.AfterFunc(600*time.Millisecond, func() {
		if err := os.WriteFile(path, []byte(settingsWithBackups), 0o600); err != nil {
			t.Error(err)
		}
		release()
	})
	var out strings.Builder
	err := restoreCommand(t.Context(), restoreOptions{to: "latest"}, &out)
	if err == nil || !strings.Contains(err.Error(), "changed this machine meanwhile") || !strings.Contains(out.String(), "Waiting for pbh apply") {
		t.Fatalf("%v, %q", err, out.String())
	}
}
