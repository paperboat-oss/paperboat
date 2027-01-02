//go:build linux || darwin

package privatetunnelproxy

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// otherUser is a command as another user of the computer, nil where the test may not start one.
func otherUser(t *testing.T, name string, args ...string) *exec.Cmd {
	t.Helper()
	uids := strings.Split(os.Getenv("PB_TWO_USER_UIDS"), ",")
	if os.Geteuid() != 0 || len(uids) != 2 {
		return nil
	}
	uid, err := strconv.ParseUint(uids[1], 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(name, args...)
	command.Dir, command.Stderr = "/", os.Stderr
	command.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uint32(uid), Gid: uint32(uid)}}
	return command
}

func quickBrowsers(*testing.T) {}
