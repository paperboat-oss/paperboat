//go:build linux || darwin

package privatetunnelproxy

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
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

// A hostd that was killed while it offered its port leaves a file and a socket: both go once the offer is too old to be one.
func TestWhatAKilledOfferLeavesGoes(t *testing.T) {
	file := portFile(t)
	offer := func(age time.Duration) []string {
		t.Helper()
		token, name := newOffer()
		listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: portSocket(file, name), Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		listener.SetUnlinkOnClose(false)
		_ = listener.Close()
		if _, err := announceOffer(file, token); err != nil {
			t.Fatal(err)
		}
		path, made := filepath.Join(filepath.Dir(file), offerPrefix+name[:16]), time.Now().Add(-age)
		if err := os.Chtimes(path, made, made); err != nil {
			t.Fatal(err)
		}
		return []string{path, portSocket(file, name)}
	}
	old, fresh := offer(3*portOfferLimit), offer(0)
	if offers := readOffers(file); len(offers) != 1 {
		t.Fatalf("%d offers, want the fresh one", len(offers))
	}
	for _, path := range old {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Errorf("%s is left: %v", filepath.Base(path), err)
		}
	}
	for _, path := range fresh {
		if _, err := os.Lstat(path); err != nil {
			t.Error(err)
		}
	}
}

// The server stays away for longer than the hostd before this one waits: the port stays this one's, also when that one is gone.
func TestTheRecordedPortOutlivesTheWaitForTheServer(t *testing.T) {
	limit := portOfferLimit
	portOfferLimit = 2 * time.Second
	t.Cleanup(func() { portOfferLimit = limit })
	file, configurator := portFile(t), &accessConfiguratorStub{}
	old := handoverService(t, file, configurator, false)
	if err := old.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	address := old.proxy.ProxyAddress
	stolen := grabPort(t, address)
	stopped := make(chan error, 1)
	go func() { stopped <- old.StopAccepting(t.Context()) }()
	next := handoverServiceOf(t, &accessTestSource{snapshot: ErrAccessTemporarilyUnavailable}, file, configurator, true)
	if err := next.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	_ = next.proxy.taken.handover.Close() // as the one before does after 5 min
	ends(t, "the one before", stopped)
	if err := old.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	answersAt(t, file, address)
	if stolen() {
		t.Fatal("the port was free")
	}
}
