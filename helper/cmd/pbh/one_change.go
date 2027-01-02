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

// lockMachine has command, such as "pbh apply", wait until no other one changes this machine. Inside a command that holds the lock
// already it does nothing.
func lockMachine(ctx context.Context, dir, command string, out io.Writer) (unlock func(), err error) {
	path := machineLockPath(dir)
	if path == "" || machineLock != nil {
		return func() {}, nil
	}
	lock, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, withMessage("could not see whether another pbh command changes this machine", err)
	}
	deadline, said := time.Now().Add(machineLockWait), false
	for {
		err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
			lock.Close()
			return nil, withMessage("could not see whether another pbh command changes this machine", err)
		}
		if time.Now().After(deadline) {
			lock.Close()
			return nil, commandError(fmt.Sprintf("%s is still changing this machine, so nothing was changed. Wait until it is done, then run %s again", lockedBy(path), command))
		}
		if !said {
			said = true
			steps.Say(out, fmt.Sprintf("Waiting for %s, which is changing this machine, for up to %d minutes", lockedBy(path), int(machineLockWait/time.Minute)))
		}
		if pause(ctx, machineLockPoll); ctx.Err() != nil {
			lock.Close()
			return nil, commandError("Stopped. Nothing was changed.")
		}
	}
	// Only for the message of whoever waits: the lock holds without it.
	_ = lock.Truncate(0)
	_, _ = lock.WriteAt([]byte(command+"\n"), 0)
	machineLock = lock
	return func() { machineLock = nil; lock.Close() }, nil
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
