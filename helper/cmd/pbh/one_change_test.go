package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/helper/internal/containers"
	"github.com/paperboat-oss/paperboat/shared/installation"
	"golang.org/x/sys/unix"
)

// useMachineLock gives the test a lock file of its own, which another command, holder, has until release.
func useMachineLock(t *testing.T, holder string, wait time.Duration) (release func()) {
	t.Helper()
	path, waits := machineLockPath, machineLockWait
	t.Cleanup(func() { machineLockPath, machineLockWait = path, waits })
	file := filepath.Join(t.TempDir(), "lock")
	machineLockPath, machineLockWait = func(string) string { return file }, wait
	held, err := os.OpenFile(file, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Close() })
	if err := syscall.Flock(int(held.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	if _, err := held.WriteString(holder + "\n"); err != nil {
		t.Fatal(err)
	}
	return func() { held.Close() }
}

// Two commands that change the machine at once undid each other: the one that failed put the files back that it had found, over the
// other's. Every one of them stops before it changes anything while another works, and says which.
func TestOnlyOneCommandChangesTheMachine(t *testing.T) {
	for name, test := range map[string]struct {
		again string
		run   func(t *testing.T, dir string, out io.Writer) error
	}{
		"apply": {"pbh apply", func(t *testing.T, dir string, out io.Writer) error {
			return applyCommand(t.Context(), applyOptions{src: valuesFlags{"state-dir": dir, "no-service": "true"}}, out)
		}},
		"install": {"pbh install", func(t *testing.T, dir string, out io.Writer) error {
			return install(t.Context(), installOptions{src: emptyFlags, dir: dir, noService: true}, out)
		}},
		"uninstall": {"pbh uninstall", func(t *testing.T, dir string, out io.Writer) error {
			root, here, env := isRoot, serverHere, uninstallEnvFor
			t.Cleanup(func() { isRoot, serverHere, uninstallEnvFor = root, here, env })
			isRoot, serverHere = func() bool { return true }, func() bool { return false }
			uninstallEnvFor = func() uninstallEnv {
				touched := func(context.Context, string, ...string) (string, error) {
					t.Error("uninstall went on")
					return "", nil
				}
				return uninstallEnv{systemctl: touched, run: touched, unitDir: dir, runtimeDir: dir, paths: newFakeHost(t, "60000 65535").paths,
					binaries: filepath.Join(dir, "lib"), binary: filepath.Join(dir, "pbh"),
					teardown:   func(context.Context) error { t.Error("uninstall went on"); return nil },
					removeLogs: func(context.Context, io.Writer) error { return nil }}
			}
			return uninstall(t.Context(), false, true, out)
		}},
		"the files an update keeps": {"pbh update", func(t *testing.T, dir string, out io.Writer) error {
			err := func() error {
				steps, err := updateStepsFor(t.Context(), releaseFeed{}, dir, unfinishedUpdate{To: "2026.12.02.1"}, func(string, string, string) {}, out)
				if err == nil {
					_, err = steps.backup()
				}
				return err
			}()
			if u, _ := readUnfinished(dir); u != nil {
				t.Error("the update kept files that another command was changing")
			}
			return err
		}},
		"an update that stopped halfway": {"pbh update", func(t *testing.T, dir string, out io.Writer) error {
			file := filepath.Join(dir, "file")
			if err := os.WriteFile(file, []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := keepInstallation(dir, unfinishedUpdate{To: "2026.12.02.1"}, []string{file}); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, []byte("new"), 0o600); err != nil {
				t.Fatal(err)
			}
			err := updateSettle(t.Context(), dir, out)
			if data, _ := os.ReadFile(file); string(data) != "new" {
				t.Error("it put the former file over the other command's")
			}
			return err
		}},
		"the tracker's machine": {"pbh apply", func(t *testing.T, dir string, out io.Writer) error {
			err := changeTrackerMachine(t.Context(), dir, &installation.TrackerMachine{ID: "m1", Address: "203.0.113.7"},
				func(context.Context, io.Writer) error { t.Error("it applied"); return nil }, out)
			if m, _ := containers.LoadTrackerMachine(dir); m != nil {
				t.Error("it kept the machine")
			}
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			stubs := t.TempDir() // nothing here may reach the real service
			if err := os.WriteFile(filepath.Join(stubs, "systemctl"), []byte("#!/bin/sh\n"), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", stubs+":"+os.Getenv("PATH"))
			useMachineLock(t, "pbh other", 300*time.Millisecond)
			var out strings.Builder
			err := test.run(t, t.TempDir(), &out)
			if err == nil || !strings.Contains(err.Error(), "pbh other is still changing this machine") || !strings.Contains(err.Error(), "run "+test.again+" again") {
				t.Errorf("beside another command it says: %v", err)
			}
			if !strings.Contains(out.String(), "Waiting for pbh other") {
				t.Errorf("it does not say what it waits for: %q", out.String())
			}
		})
	}
}

// pbh apply --check changes nothing and answers at once.
func TestACheckWaitsForNobody(t *testing.T) {
	useMachineLock(t, "pbh other", time.Minute)
	var out strings.Builder
	err := applyCommand(t.Context(), applyOptions{src: valuesFlags{"state-dir": t.TempDir(), "no-service": "true", "check": "true"}}, &out)
	if strings.Contains(out.String(), "Waiting") || err != nil && strings.Contains(err.Error(), "pbh other") {
		t.Fatalf("%v, %q", err, out.String())
	}
}

// The second command goes on by itself once the first is done, and a third then waits for the second.
func TestTheSecondCommandGoesOnAfterTheFirst(t *testing.T) {
	release := useMachineLock(t, "pbh other", time.Minute)
	done := make(chan struct{})
	time.AfterFunc(300*time.Millisecond, func() { close(done); release() })
	applied := 0
	if err := changeTrackerMachine(t.Context(), t.TempDir(), nil, func(context.Context, io.Writer) error {
		applied++
		select {
		case <-done:
		default:
			t.Error("it applied while the other command worked")
		}
		if third, err := os.Open(machineLockPath("")); err != nil {
			t.Error(err)
		} else {
			defer third.Close()
			if syscall.Flock(int(third.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil {
				t.Error("a third command could start beside it")
			}
		}
		return nil
	}, io.Discard); err != nil || applied != 1 {
		t.Fatalf("applied %d times: %v", applied, err)
	}
	after, err := os.Open(machineLockPath(""))
	if err != nil {
		t.Fatal(err)
	}
	defer after.Close()
	if err := syscall.Flock(int(after.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("the lock stayed after the command: %v", err)
	}
}

func TestAWaitingCommandCanBeStopped(t *testing.T) {
	useMachineLock(t, "pbh other", time.Minute)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	err := changeTrackerMachine(ctx, t.TempDir(), nil, func(context.Context, io.Writer) error { t.Error("it applied"); return nil }, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "Nothing was changed") {
		t.Fatalf("stopped while it waited: %v", err)
	}
}

// TestChildThatNeedsTheMachine is the pbh of the next test: it says whether it may change the machine and then works until it is killed.
func TestChildThatNeedsTheMachine(t *testing.T) {
	path := os.Getenv("PBH_TEST_MACHINE_LOCK")
	if path == "" {
		return
	}
	machineLockPath, machineLockWait = func(string) string { return path }, 300*time.Millisecond
	takePassedLock(path)
	if _, err := lockMachine(t.Context(), defaultState, "pbh apply", io.Discard); err != nil {
		fmt.Println("refused:", err)
		return
	}
	flags, err := unix.FcntlInt(machineLock.Fd(), unix.F_GETFD, 0)
	fmt.Println("works, closed for its own programs:", err == nil && flags&unix.FD_CLOEXEC != 0)
	time.Sleep(time.Minute)
}

// An update runs the new pbh's apply while it holds the lock: that one goes on, everybody else waits. When the update dies, the apply
// that is left still keeps others out; when that dies too, nothing stays locked.
func TestTheLockGoesToTheChildAndEndsWithIt(t *testing.T) {
	useMachineLock(t, "", 300*time.Millisecond)()
	unlock, err := lockMachine(t.Context(), defaultState, "pbh update", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	start := func(pass bool) (*exec.Cmd, string) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestChildThatNeedsTheMachine$")
		cmd.Env = append(os.Environ(), "PBH_TEST_MACHINE_LOCK="+machineLockPath(""))
		if pass {
			passMachineLock(cmd)
		}
		out, err := cmd.StdoutPipe()
		if err == nil {
			err = cmd.Start()
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		line, err := bufio.NewReader(out).ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return cmd, line
	}
	if _, said := start(false); !strings.Contains(said, "refused: pbh update is still changing this machine") {
		t.Fatalf("a command of somebody else: %s", said)
	}
	child, said := start(true)
	if said != "works, closed for its own programs: true\n" {
		t.Fatalf("the update's own apply: %s", said)
	}
	unlock() // as when the update dies
	if _, err := lockMachine(t.Context(), defaultState, "pbh apply", io.Discard); err == nil {
		t.Fatal("another command started beside the apply that is left")
	}
	_ = child.Process.Kill()
	_ = child.Wait()
	unlock, err = lockMachine(t.Context(), defaultState, "pbh apply", io.Discard)
	if err != nil {
		t.Fatalf("a killed command left its lock: %v", err)
	}
	unlock()
}
