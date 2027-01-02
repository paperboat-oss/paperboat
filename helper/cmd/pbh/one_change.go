package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/paperboat-oss/paperboat/helper/internal/steps"
)

// One command at a time changes this machine: two undo each other, because one that fails puts back the files it found. The lock is
// the kernel's and ends with the processes that hold it. A command that runs pbh apply for a part of its work hands its lock over
// (passMachineLock). The service never takes it: an apply waits for the service.

// machineLockPath is the lock for the installation in dir, "" when dir is not what this machine runs. It lies outside dir, which
// uninstall removes.
var machineLockPath = func(dir string) string {
	if dir != defaultState || os.Geteuid() != 0 {
		return ""
	}
	return "/run/paperboat-selfhost.lock" // install.sh looks at it too
}

// machineLockWait is longer than a rollout with the usual traffic steps.
var machineLockWait = 15 * time.Minute

const machineLockPoll = 250 * time.Millisecond

// machineLock is there while this process, or the one that started it, holds the lock.
var machineLock *os.File

// passedLockFD is where a child finds the lock: the first of exec.Cmd.ExtraFiles.
const passedLockFD = 3

// machineBusy is a command that changed nothing, because another one still changes the machine or because it was stopped while it waited.
type machineBusy struct{ commandError }

func (e machineBusy) Unwrap() error { return e.commandError }

// lockMachine has command, such as "pbh apply", wait until no other one changes this machine. Inside a command that holds the lock
// already it does nothing. Whoever needs the update's lock too takes that one first.
func lockMachine(ctx context.Context, dir, command string, out io.Writer) (unlock func(), err error) {
	path := machineLockPath(dir)
	if path == "" || machineLock != nil {
		return func() {}, nil
	}
	lock, err := waitForLock(ctx, path, command, out)
	if err != nil {
		return nil, err
	}
	machineLock = lock
	return func() { machineLock = nil; lock.Close() }, nil
}

// lockMachineAndUpdates is lockMachine for a command that takes the service or its database away: an update starts the service again.
// The pbh apply that a restore runs takes only the machine's lock, which it is handed.
func lockMachineAndUpdates(ctx context.Context, dir, command string, out io.Writer) (unlock func(), err error) {
	if machineLockPath(dir) == "" {
		return func() {}, nil
	}
	updates, err := waitForLock(ctx, updateLockPath(dir), command, out)
	if err != nil && !errors.Is(err, os.ErrNotExist) { // on a new machine nothing was ever updated
		return nil, err
	}
	free, err := lockMachine(ctx, dir, command, out)
	if err != nil {
		updates.Close()
		return nil, err
	}
	return func() { free(); updates.Close() }, nil
}

// lockForUpdate is beginUpdate that waits for a restore or an uninstall to end, and then does not go on: what the update was started for
// may be gone with the database or the installation.
func lockForUpdate(ctx context.Context, dir string, out io.Writer) (unlock func(), err error) {
	path := updateLockPath(dir)
	unlock, err = beginUpdate(dir)
	holder := lockedBy(path)
	if !errors.Is(err, errUpdateRuns) || holder == updateCommandName {
		return unlock, err
	}
	lock, err := waitForLock(ctx, path, updateCommandName, out)
	if err != nil && !errors.Is(err, os.ErrNotExist) { // uninstall removes the lock's folder too
		return nil, err
	}
	lock.Close()
	return nil, machineBusy{commandError(holder + " changed this machine meanwhile, so nothing was updated. Run pbh update again if you still want it")}
}

const updateCommandName = "pbh update"

// tryLock takes the lock at path and writes there who has it; syscall.EWOULDBLOCK while another command does.
func tryLock(path, command string) (*os.File, error) {
	lock, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, err
	}
	// Only for the message of whoever waits: the lock holds without it.
	_ = lock.Truncate(0)
	_, _ = lock.WriteAt([]byte(command+"\n"), 0)
	return lock, nil
}

func waitForLock(ctx context.Context, path, command string, out io.Writer) (*os.File, error) {
	deadline, said := time.Now().Add(machineLockWait), false
	for {
		lock, err := tryLock(path, command)
		if err == nil {
			return lock, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
			return nil, withMessage("could not see whether another pbh command changes this machine", err)
		}
		if time.Now().After(deadline) {
			return nil, machineBusy{commandError(fmt.Sprintf("%s is still changing this machine, so nothing was changed. Wait until it is done, then run %s again", lockedBy(path), command))}
		}
		if !said {
			said = true
			steps.Say(out, fmt.Sprintf("Waiting for %s, which is changing this machine, for up to %d minutes", lockedBy(path), int(machineLockWait/time.Minute)))
		}
		if pause(ctx, machineLockPoll); ctx.Err() != nil {
			return nil, machineBusy{commandError("Stopped. Nothing was changed.")}
		}
	}
}

// saidBy hands each line that is written to it to a report.
type saidBy func(line string)

func (say saidBy) Write(p []byte) (int, error) {
	say(strings.TrimSpace(string(p)))
	return len(p), nil
}

// lockedBy is the command that holds the lock, as it wrote it there.
func lockedBy(path string) string {
	data, _ := os.ReadFile(path)
	if command := strings.TrimSpace(string(data)); command != "" {
		return command
	}
	return "another pbh command"
}

// passMachineLock lets the pbh that cmd starts work under this one's lock, also when this one dies before it.
func passMachineLock(cmd *exec.Cmd) {
	if machineLock != nil {
		cmd.ExtraFiles = []*os.File{machineLock}
	}
}

// takePassedLock finds the lock that the pbh which started this one handed over. It runs before anything opens a file.
func takePassedLock(path string) {
	var passed, lock syscall.Stat_t
	if path == "" || syscall.Fstat(passedLockFD, &passed) != nil || syscall.Stat(path, &lock) != nil || passed.Dev != lock.Dev || passed.Ino != lock.Ino {
		return
	}
	syscall.CloseOnExec(passedLockFD) // a program that goes on after this pbh must not keep it
	machineLock = os.NewFile(passedLockFD, path)
}
