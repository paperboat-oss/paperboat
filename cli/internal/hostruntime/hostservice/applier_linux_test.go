package hostservice

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestKeepAwakeWithoutLogindIsAlreadyApplied(t *testing.T) {
	previous := systemBus
	systemBus = filepath.Join(t.TempDir(), "missing")
	t.Cleanup(func() { systemBus = previous })
	applier := &platformApplier{}
	if err := applier.Apply(context.Background(), KeepAwake); err != nil {
		t.Fatalf("keep awake without logind: %v", err)
	}
	if applier.command != nil {
		t.Fatal("started an inhibitor without logind")
	}
}

// processEnded also takes a zombie for ended: in a container nothing may reap it.
func processEnded(pid int) bool {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return true
	}
	_, state, _ := strings.Cut(string(stat), ") ")
	return strings.HasPrefix(state, "Z")
}

// The process that keeps the computer awake is killed: what held the lock ends with it.
func TestKeepAwakeEndsWithItsProcess(t *testing.T) {
	if directory := os.Getenv("PB_TEST_KEEP_AWAKE"); directory != "" {
		systemBus, inhibitor = directory, filepath.Join(directory, "inhibit")
		applier := &platformApplier{}
		if err := applier.Apply(context.Background(), KeepAwake); err != nil {
			fmt.Println("failed:", err)
			os.Exit(1)
		}
		fmt.Println(applier.command.Process.Pid)
		time.Sleep(time.Minute)
		_ = applier.Close(context.Background())
		return
	}
	directory := t.TempDir()
	// As systemd-inhibit does, it runs the command after its options.
	script := "#!/bin/sh\nwhile [ \"${1#--}\" != \"$1\" ]; do shift; done\nexec \"$@\"\n"
	if err := os.WriteFile(filepath.Join(directory, "inhibit"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	keeper := exec.Command(os.Args[0], "-test.run=^TestKeepAwakeEndsWithItsProcess$")
	keeper.Env = append(os.Environ(), "PB_TEST_KEEP_AWAKE="+directory)
	output, err := keeper.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := keeper.Start(); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(output).ReadString('\n')
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		_ = keeper.Process.Kill()
		_ = keeper.Wait()
		t.Fatalf("the keeper did not start: %q", line)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	running := !processEnded(pid)
	_ = keeper.Process.Kill()
	_ = keeper.Wait()
	if !running {
		t.Fatal("nothing held the lock while the keeper ran")
	}
	for deadline := time.Now().Add(5 * time.Second); !processEnded(pid); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the computer is still kept awake after its process was killed")
		}
	}
}
