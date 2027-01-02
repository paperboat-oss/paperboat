package privatetunnelproxy

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/shorttemp"
)

// grabPort has another program try to take address all the time until the test ends: another user of the computer where the test
// may start one (root with PB_TWO_USER_UIDS), else this process, which a taken port refuses as well. It answers every
// connection with "stolen".
func grabPort(t *testing.T, address string) (has func() bool) {
	t.Helper()
	var got atomic.Bool
	if command := otherUser(t, "/usr/bin/perl", "-MIO::Socket::INET", "-e", `$| = 1; print "ready\n";
		until ($s = IO::Socket::INET->new(LocalAddr => $ARGV[0], Listen => 5, ReuseAddr => 1)) { select(undef, undef, undef, 0.0005) }
		print "got\n"; while ($c = $s->accept) { print $c "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nstolen"; close $c }`, address); command != nil {
		output, err := command.StdoutPipe()
		if err == nil {
			err = command.Start()
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = command.Process.Kill(); _ = command.Wait() })
		t.Logf("another user of the computer tries to take %s", address)
		lines := bufio.NewScanner(output)
		if !lines.Scan() || lines.Text() != "ready" {
			t.Fatalf("the other user's program did not start: %q", lines.Text())
		}
		go func() {
			if lines.Scan() {
				got.Store(true)
			}
		}()
		return got.Load
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			listener, err := net.Listen("tcp4", address)
			if err != nil {
				time.Sleep(100 * time.Microsecond)
				continue
			}
			got.Store(true)
			context.AfterFunc(ctx, func() { _ = listener.Close() })
			_ = http.Serve(listener, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "stolen") }))
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return got.Load
}

// browse asks for the PAC browsers were told of all the time, as they do, and fails the test when another program answers or nobody
// does for a second. stop returns how many were answered.
func browse(t *testing.T, configurator *accessConfiguratorStub) (stop func() int) {
	t.Helper()
	told := func() string {
		calls := configurator.snapshot()
		for i := len(calls) - 1; i >= 0; i-- {
			if url, ok := strings.CutPrefix(calls[i], "install:"); ok {
				return url
			}
		}
		return ""
	}
	client := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	ctx, cancel := context.WithCancel(context.Background())
	done, answered := make(chan struct{}), 0
	go func() {
		defer close(done)
		last := time.Now()
		for ctx.Err() == nil {
			response, err := client.Get(told())
			if err == nil {
				var body []byte
				body, err = io.ReadAll(response.Body)
				_ = response.Body.Close()
				if err == nil && !strings.Contains(string(body), "FindProxyForURL") {
					t.Errorf("a browser was answered %d %q", response.StatusCode, body)
					return
				}
			}
			if err == nil {
				answered, last = answered+1, time.Now()
			} else if time.Since(last) > time.Second {
				t.Errorf("the proxy does not answer: %v", err)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	return func() int { cancel(); <-done; return answered }
}

func portFile(t *testing.T) string {
	t.Helper()
	dir := shorttemp.Dir(t)
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "proxy-address")
}

func handoverService(t *testing.T, file string, configurator *accessConfiguratorStub, takeover bool) *AccessService {
	t.Helper()
	return handoverServiceOf(t, &accessTestSource{routes: []AccessRoute{{Hostname: "private.example.test"}}}, file, configurator, takeover)
}

func handoverServiceOf(t *testing.T, source AccessSource, file string, configurator *accessConfiguratorStub, takeover bool) *AccessService {
	t.Helper()
	service, err := NewAccessService(AccessServiceConfig{Proxy: AccessProxyConfig{Source: source, LAN: &lanTestSource{}, AddressFile: file, Takeover: takeover}, Configurator: configurator, PollInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	return service
}

// pb update, while another user of the computer tries to take the proxy's port all the time: they never get a browser's request.
// On Linux and macOS they never get the port at all.
func TestAnUpdateGivesNobodyElseTheProxysPort(t *testing.T) {
	quickBrowsers(t)
	file, configurator := portFile(t), &accessConfiguratorStub{}
	old := handoverService(t, file, configurator, false)
	if err := old.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	address := old.proxy.ProxyAddress
	stolen := grabPort(t, address)
	stop := browse(t, configurator)
	next := handoverService(t, file, configurator, true)
	started := make(chan error, 1)
	go func() { started <- next.Start(t.Context()) }()
	select {
	case err := <-started:
		t.Fatalf("the next one did not wait for the one that serves: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := old.StopAccepting(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	if err := old.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if answered := stop(); answered < 20 {
		t.Fatalf("only %d requests were answered", answered)
	}
	if runtime.GOOS == "windows" {
		return // the port is free once browsers have moved
	}
	if stolen() || next.proxy.ProxyAddress != address {
		t.Fatalf("the port was free: taken %v, now at %s, before at %s", stolen(), next.proxy.ProxyAddress, address)
	}
}

// Apps that were given the SOCKS5 address by hand keep it.
func TestTheRecordedAddressSurvivesAnUpdate(t *testing.T) {
	quickBrowsers(t)
	file, configurator := portFile(t), &accessConfiguratorStub{}
	old := handoverService(t, file, configurator, false)
	if err := old.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	address := old.proxy.ProxyAddress
	next := handoverService(t, file, configurator, true)
	started := make(chan error, 1)
	go func() { started <- next.Start(t.Context()) }()
	if err := old.StopAccepting(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); SOCKSAddress(t.Context(), file) != address; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("SOCKS5 at %q, want %s", SOCKSAddress(t.Context(), file), address)
		}
	}
}

// The next version ends before browsers have it, and pb daemon restart or the restart after a crash starts one that takes nothing
// over: that one gets the port, and nobody else in between.
func TestTheProxysPortOutlivesAFailedTakeover(t *testing.T) {
	quickBrowsers(t)
	file, configurator := portFile(t), &accessConfiguratorStub{}
	old := handoverService(t, file, configurator, false)
	if err := old.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	address := old.proxy.ProxyAddress
	stolen := grabPort(t, address)
	stopped := make(chan error, 1)
	go func() { stopped <- old.StopAccepting(t.Context()) }()
	failed, err := StartAccessProxy(t.Context(), AccessProxyConfig{Source: &accessTestSource{}, LAN: &lanTestSource{}, AddressFile: file, Takeover: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := failed.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if stolen() {
		t.Fatal("the port was free after the next version ended")
	}
	next := handoverService(t, file, configurator, false)
	if err := next.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	ends(t, "the one before", stopped)
	if runtime.GOOS != "windows" && (stolen() || next.proxy.ProxyAddress != address) {
		t.Fatalf("the port was free: taken %v, now at %s, before at %s", stolen(), next.proxy.ProxyAddress, address)
	}
}

// No next version comes: nothing waits for it longer than the limit.
func TestAPortNobodyTakesOverIsGivenUp(t *testing.T) {
	limit := portOfferLimit
	portOfferLimit = 300 * time.Millisecond
	t.Cleanup(func() { portOfferLimit = limit })
	service := handoverService(t, portFile(t), &accessConfiguratorStub{}, false)
	if err := service.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- service.StopAccepting(t.Context()) }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("an update would wait for it")
	}
}

// ends waits until a hostd's StopAccepting is through.
func ends(t *testing.T, name string, stopped <-chan error) {
	t.Helper()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	case <-time.After(30 * time.Second): // an offer that is busy with another hostd takes 10 s
		t.Fatalf("%s still waits", name)
	}
}

func answersAt(t *testing.T, file, address string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		got := SOCKSAddress(t.Context(), file)
		if got == address {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("SOCKS5 at %q, want %s", got, address)
		}
	}
}

// pb update, then pb daemon restart before the first handover is through, which the unreachable server holds up on Linux and macOS
// and the browsers on Windows: the third one gets the port from the second, and the first one's end takes nothing away.
func TestTwoUpdatesAtOnceKeepTheProxysPort(t *testing.T) {
	quickBrowsers(t)
	file, configurator := portFile(t), &accessConfiguratorStub{}
	first := handoverService(t, file, configurator, false)
	if err := first.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	address := first.proxy.ProxyAddress
	stolen := func() bool { return false }
	if runtime.GOOS != "windows" {
		stolen = grabPort(t, address)
	}
	stop := func(service *AccessService) <-chan error {
		stopped := make(chan error, 1)
		go func() { stopped <- service.StopAccepting(t.Context()) }()
		return stopped
	}
	firstStopped := stop(first)
	second := handoverServiceOf(t, &accessTestSource{snapshot: ErrAccessTemporarilyUnavailable}, file, configurator, true)
	if err := second.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	secondStopped := stop(second)
	third := handoverService(t, file, configurator, true)
	started := make(chan error, 1)
	go func() { started <- third.Start(t.Context()) }()
	ends(t, "the third's start", started)
	ends(t, "the second", secondStopped)
	ends(t, "the first", firstStopped)
	answersAt(t, file, address)
	if stolen() {
		t.Fatal("the port was free")
	}
	if left, _ := filepath.Glob(filepath.Join(filepath.Dir(file), "port-offer*")); len(left) != 0 {
		t.Fatalf("offers left: %v", left)
	}
}

// The server cannot be reached after an update, or the computer is signed out: apps with the SOCKS5 address keep their proxy.
func TestTheRecordedPortIsServedWithoutTheServer(t *testing.T) {
	quickBrowsers(t)
	file, configurator := portFile(t), &accessConfiguratorStub{}
	old := handoverService(t, file, configurator, false)
	if err := old.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	address := old.proxy.ProxyAddress
	stopped := make(chan error, 1)
	go func() { stopped <- old.StopAccepting(t.Context()) }()
	source := &accessTestSource{snapshot: ErrAccessTemporarilyUnavailable}
	next := handoverServiceOf(t, source, file, configurator, true)
	if err := next.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		ends(t, "the one before", stopped)
		answersAt(t, file, address)
		return
	}
	answersAt(t, file, address) // the one before accepts nothing since the next has the socket
	source.mu.Lock()
	source.snapshot = nil
	source.mu.Unlock()
	ends(t, "the one before", stopped)
	answersAt(t, file, address)
}

// A daemon that was killed while it offered its port leaves the offer's file: the next one must not wait for it.
func TestAnOfferLeftByACrashHoldsNobodyUp(t *testing.T) {
	file := portFile(t)
	start := func(takeover bool) *AccessProxy {
		t.Helper()
		proxy, err := StartAccessProxy(t.Context(), AccessProxyConfig{Source: &accessTestSource{}, LAN: &lanTestSource{}, AddressFile: file, Takeover: takeover})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = proxy.Close() })
		return proxy
	}
	first := start(false)
	_ = first.Close()
	token, _ := newOffer()
	if _, err := announceOffer(file, token); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	if next := start(true); next.ProxyAddress != first.ProxyAddress || time.Since(began) > 5*time.Second {
		t.Fatalf("at %s after %s, want %s", next.ProxyAddress, time.Since(began), first.ProxyAddress)
	}
}
