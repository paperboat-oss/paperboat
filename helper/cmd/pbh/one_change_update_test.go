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
