//go:build darwin

package machineguard

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/privateproxyconfig"
	"github.com/paperboat-oss/paperboat/shared/safego"
)

const leaseProxyJournal = "system-proxy.json"

func leaseProxyManager(stateDir string, runner privateproxyconfig.CommandRunner) (*privateproxyconfig.Manager, error) {
	return privateproxyconfig.New(filepath.Join(stateDir, leaseProxyJournal), privateproxyconfig.NewMacOSAdapter(runner))
}

// autoProxy is the PAC endpoint and the system auto-proxy setting that names it.
type autoProxy struct {
	serve     func() (*http.Server, error)
	manager   *privateproxyconfig.Manager
	server    *http.Server
	installed bool
}

// open serves the PAC. While it cannot, the setting from before is back: any user of the computer can have taken the port while the
// guard was down, and the setting would send every browser to them.
func (p *autoProxy) open(ctx context.Context) error {
	if p.server != nil {
		return nil
	}
	server, err := p.serve()
	if err != nil {
		return errors.Join(errPACUnserved, err, p.manager.Remove(ctx))
	}
	p.server = server
	return nil
}

// keep serves the PAC for the setting a guard before this one made, and reports whether there is one.
func (p *autoProxy) keep(ctx context.Context) bool {
	if p.open(ctx) != nil {
		return false
	}
	installed, err := p.manager.Installed(ctx)
	p.installed = installed && err == nil
	return p.installed
}

// set points the system at the guard's PAC while a user has one, and puts the setting from before back otherwise.
func (p *autoProxy) set(ctx context.Context, needed bool) error {
	if err := p.open(ctx); err != nil {
		return err
	}
	if needed && p.installed {
		return p.manager.Refresh(ctx, newLeasePACURL())
	}
	err := p.manager.Recover(ctx) // also what a guard before this one left
	if err == nil && needed {
		err = p.manager.Install(ctx, newLeasePACURL())
	}
	if err == nil {
		p.installed = needed
	}
	return err
}

// startLeasePAC serves the PAC endpoint and points the system auto-proxy at it while a user has a PAC. A failure is not fatal: machine
// names keep working, private temporary tunnels stay unrouted. The setting survives a guard restart.
func (g *guardServer) startLeasePAC(ctx context.Context) func() {
	manager, err := leaseProxyManager(g.cfg.StateDir, privateproxyconfig.ExecRunner{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "private temporary tunnel system proxy not set: %v\n", err)
		return func() {}
	}
	stopProxy, err := g.startSystemProxy()
	proxied := err == nil
	if err != nil {
		fmt.Fprintf(os.Stderr, "Safari and other programs on the system's networking do not use private tunnels and the exit node: %v\n", err)
		stopProxy = func() {}
	}
	stopPAC := g.followLeasePAC(ctx, &autoProxy{serve: g.serveLeasePAC, manager: manager}, proxied)
	return func() { stopPAC(); stopProxy() }
}

// followLeasePAC keeps pac as the users' PACs need it, until the returned stop. Without proxied another program may have the port of the
// guard's proxy, which the system's reader knows from the PAC before: it has to read it again at once.
func (g *guardServer) followLeasePAC(ctx context.Context, pac *autoProxy, proxied bool) func() {
	needed := func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return len(g.pacUsers()) > 0
	}
	set := func(ctx context.Context) error { return pac.set(ctx, needed()) }
	g.pacChanged = make(chan struct{}, 1) // no daemon is connected yet
	if proxied && needed() && pac.keep(ctx) {
		g.awaitDaemons()
	} else if err := set(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "private temporary tunnel system proxy not set: %v\n", err)
		g.tellBrowsers() // tried again
	}
	announceCtx, cancel := context.WithCancel(ctx)
	announced := make(chan struct{})
	go func() {
		defer safego.Report()
		defer close(announced)
		g.announceLeasePAC(announceCtx, leasePACSettle, set)
	}()
	return func() {
		cancel()
		<-announced                     // the next guard, or an uninstall, reads the journal
		if pac.installed && !needed() { // withdrawn a moment ago. A restart or an update keeps browsers on the exit node
			last, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer done()
			if err := pac.manager.Remove(last); err != nil {
				fmt.Fprintf(os.Stderr, "the system proxy setting from before was not put back: %v\n", err)
			}
		}
		if pac.server != nil {
			_ = pac.server.Close()
		}
	}
}

// removeLeaseProxy restores the system auto-proxy setting from before Paperboat set it.
func removeLeaseProxy(ctx context.Context, stateDir string) error {
	return removeLeaseProxyWith(ctx, stateDir, privateproxyconfig.ExecRunner{})
}

func removeLeaseProxyWith(ctx context.Context, stateDir string, runner privateproxyconfig.CommandRunner) error {
	manager, err := leaseProxyManager(stateDir, runner)
	if err != nil {
		return err
	}
	if err := manager.Remove(ctx); err != nil {
		return fmt.Errorf("restore the system auto-proxy setting: %w", err)
	}
	return nil
}

// leaseProxyLeftover reports a system proxy journal purge did not clear.
func leaseProxyLeftover(stateDir string) error {
	if _, err := os.Stat(filepath.Join(stateDir, leaseProxyJournal)); err == nil {
		return fmt.Errorf("the system auto-proxy setting was not restored (%s)", leaseProxyJournal)
	}
	return nil
}

// loginUser: every user has their own hostd's PAC here, and the setting is for the whole Mac.
func (g *guardServer) loginUser(string) bool { return true }
