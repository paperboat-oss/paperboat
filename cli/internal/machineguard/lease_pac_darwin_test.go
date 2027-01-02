//go:build darwin

package machineguard

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeNetworksetup answers like networksetup for one service and records every call.
type fakeNetworksetup struct{ calls []string }

func (f *fakeNetworksetup) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	f.calls = append(f.calls, strings.Join(args, " "))
	switch args[0] {
	case "-listallnetworkservices":
		return []byte("An asterisk (*) denotes that a network service is disabled.\nWi-Fi\n"), nil
	case "-getautoproxyurl":
		return []byte("URL: (null)\nEnabled: No\n"), nil
	}
	return nil, nil
}

func TestGuardSetsSystemAutoProxyOnceAndPurgeRestoresIt(t *testing.T) {
	state := t.TempDir()
	if err := os.Chmod(state, 0o700); err != nil {
		t.Fatal(err)
	}
	runner := &fakeNetworksetup{}
	manager, err := leaseProxyManager(state, runner)
	if err != nil {
		t.Fatal(err)
	}
	address := newLeasePACURL()
	if err := manager.Install(t.Context(), address); err != nil {
		t.Fatal(err)
	}
	want := "-setautoproxyurl Wi-Fi " + address
	if !contains(runner.calls, want) || !contains(runner.calls, "-setautoproxystate Wi-Fi on") {
		t.Fatalf("guard did not write the auto-proxy setting: %v", runner.calls)
	}
	if err := leaseProxyLeftover(state); err == nil {
		t.Fatal("an unrestored proxy journal must be reported as a leftover")
	}
	if err := darwinRetiredPlatformState(state); err == nil {
		t.Fatal("the purge leftover inventory must include the proxy journal")
	}
	// The restore runs against the platform state the install left behind.
	restore := &restoringRunner{fakeNetworksetup: runner, url: address}
	if err := removeLeaseProxyWith(t.Context(), state, restore); err != nil {
		t.Fatal(err)
	}
	if !contains(runner.calls, "-setautoproxystate Wi-Fi off") {
		t.Fatalf("previous (disabled) setting not restored: %v", runner.calls)
	}
	if _, err := os.Stat(filepath.Join(state, leaseProxyJournal)); !os.IsNotExist(err) {
		t.Fatalf("journal left after restore: %v", err)
	}
	if err := darwinRetiredPlatformState(state); err != nil {
		t.Fatalf("leftovers after restore: %v", err)
	}
}

// restoringRunner reports the guard's PAC as installed until the state is switched off.
type restoringRunner struct {
	*fakeNetworksetup
	url string
	off bool
}

func (r *restoringRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	switch args[0] {
	case "-getautoproxyurl":
		r.calls = append(r.calls, strings.Join(args, " "))
		if r.off {
			return []byte("URL: (null)\nEnabled: No\n"), nil
		}
		return []byte("URL: " + r.url + "\nEnabled: Yes\n"), nil
	case "-setautoproxystate":
		r.off = args[2] == "off"
	}
	return r.fakeNetworksetup.Run(ctx, name, args...)
}

func contains(calls []string, want string) bool {
	for _, c := range calls {
		if c == want {
			return true
		}
	}
	return false
}

func TestPurgeRestoresSystemProxyBeforeRemovingState(t *testing.T) {
	f := newDarwinPurgeFixture(t)
	if err := os.MkdirAll(f.paths.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := f.purge(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !f.called("restore-proxy") {
		t.Fatalf("purge did not restore the system proxy; calls=%v", f.calls)
	}
}

// macSetting is a computer with one network service, and every address its automatic proxy had, "" for off.
type macSetting struct {
	mu   sync.Mutex
	url  string
	on   bool
	seen []string
}

func (m *macSetting) Run(_ context.Context, _ string, args ...string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch args[0] {
	case "-listallnetworkservices":
		return []byte("An asterisk (*) denotes that a network service is disabled.\nWi-Fi\n"), nil
	case "-getautoproxyurl":
		if m.on {
			return []byte("URL: " + m.url + "\nEnabled: Yes\n"), nil
		}
		return []byte("URL: (null)\nEnabled: No\n"), nil
	case "-setautoproxyurl":
		m.url, m.on = args[2], true
	case "-setautoproxystate":
		m.on = args[2] == "on"
	default:
		return nil, nil
	}
	now := ""
	if m.on {
		now = m.url
	}
	if len(m.seen) == 0 || m.seen[len(m.seen)-1] != now {
		m.seen = append(m.seen, now)
	}
	return nil, nil
}

func (m *macSetting) history() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.seen)
}

// waitFor waits until the setting has had n addresses, and returns them.
func (m *macSetting) waitFor(t *testing.T, n int) []string {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if seen := m.history(); len(seen) >= n {
			return seen
		} else if time.Now().After(deadline) {
			t.Fatalf("the setting had %q, want %d", seen, n)
		}
	}
}

// startPAC starts a guard on setting, as a restart does when state has been used before.
func startPAC(t *testing.T, state string, setting *macSetting, serve func() (*http.Server, error)) (*guardServer, func()) {
	t.Helper()
	manager, err := leaseProxyManager(state, setting)
	if err != nil {
		t.Fatal(err)
	}
	g := &guardServer{cfg: Config{StateDir: state}, connections: map[controlConn]string{}}
	stop := sync.OnceFunc(g.followLeasePAC(t.Context(), &autoProxy{serve: serve, manager: manager}, true))
	t.Cleanup(stop)
	return g, stop
}

func registerPAC(t *testing.T, g *guardServer) {
	t.Helper()
	conn := &pacConn{}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.connections[conn] = "501"
	if err := g.setLeasePAC(conn, userPAC); err != nil {
		t.Fatal(err)
	}
}

func privateStateDir(t *testing.T) string {
	t.Helper()
	state := t.TempDir()
	if err := os.Chmod(state, 0o700); err != nil {
		t.Fatal(err)
	}
	return state
}

func servesPAC() (*http.Server, error) { return &http.Server{}, nil }

// Any user of the computer can take the PAC port while the guard is down: the setting must not send the browsers to them, and is
// back once the port is free.
func TestATakenPACPortTakesTheSettingBack(t *testing.T) {
	state, setting := privateStateDir(t), &macSetting{}
	g, stop := startPAC(t, state, setting, servesPAC)
	registerPAC(t, g)
	setting.waitFor(t, 1)
	stop()
	if seen := setting.history(); seen[len(seen)-1] == "" {
		t.Fatalf("a restart takes the setting away: %q", seen)
	}
	before := len(setting.history())
	var mu sync.Mutex
	taken := errors.New("address already in use")
	startPAC(t, state, setting, func() (*http.Server, error) {
		mu.Lock()
		defer mu.Unlock()
		return &http.Server{}, taken
	})
	if seen := setting.history(); seen[len(seen)-1] != "" {
		t.Fatalf("the setting still points at the program that took the port: %q", seen)
	}
	time.Sleep(2 * time.Second) // a few tries
	if seen := setting.history(); len(seen) != before+1 {
		t.Fatalf("the setting changed while the port was taken: %q", seen)
	}
	mu.Lock()
	taken = nil
	mu.Unlock()
	if seen := setting.waitFor(t, before+2); seen[len(seen)-1] == "" {
		t.Fatalf("the setting is not back: %q", seen)
	}
}

// An update restarts the guard while the user's daemon goes on: the setting stays as it is until the daemon is back, and is written
// once then. It is never off and never read while the guard would refuse.
func TestAGuardRestartLeavesBrowsersAlone(t *testing.T) {
	state, setting := privateStateDir(t), &macSetting{}
	g, stop := startPAC(t, state, setting, servesPAC)
	registerPAC(t, g)
	setting.waitFor(t, 1)
	stop()
	g, _ = startPAC(t, state, setting, servesPAC)
	time.Sleep(3 * leasePACSettle)
	if seen := setting.history(); len(seen) != 1 {
		t.Fatalf("the restart changed the setting: %q", seen)
	}
	registerPAC(t, g)
	setting.waitFor(t, 2)
	time.Sleep(3 * leasePACSettle)
	if seen := setting.history(); len(seen) != 2 || seen[1] == "" {
		t.Fatalf("the daemon is back: %q, want one new address", seen)
	}
}

// Its daemon did not come back: open browsers must leave its port.
func TestAGuardRestartTellsBrowsersOfAMissingDaemon(t *testing.T) {
	wait := pacHandoverWait
	pacHandoverWait = time.Second
	t.Cleanup(func() { pacHandoverWait = wait })
	state, setting := privateStateDir(t), &macSetting{}
	g, stop := startPAC(t, state, setting, servesPAC)
	registerPAC(t, g)
	setting.waitFor(t, 1)
	stop()
	startPAC(t, state, setting, servesPAC)
	if seen := setting.waitFor(t, 2); seen[1] == "" {
		t.Fatalf("the setting went away: %q", seen)
	}
}
