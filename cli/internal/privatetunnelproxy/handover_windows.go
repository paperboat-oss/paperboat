package privatetunnelproxy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/hostdproto"
	"github.com/paperboat-oss/paperboat/shared/safego"
)

// Windows cannot give a listening socket to another process. The next hostd takes a port of its own and points browsers at it, while
// the one before keeps the recorded port until they have moved: any user of the computer could take a port that is free, and would be
// sent what browsers still send there. Then the next one takes the recorded port too, for the apps people gave it by hand.

// browsersMove is how long browsers get to follow the changed setting, which Windows tells them about at once.
var browsersMove = 30 * time.Second

var errPortGivenUp = errors.New("the port is given up")

func portPipe(offer string) string { return `\\.\pipe\paperboat-access-port-` + offer }

// offerPort returns once the hostd that takes over has the browsers and the recorded port.
func (p *AccessProxy) offerPort(ctx context.Context, addressFile string) error {
	token, name := newOffer()
	listener, err := hostdproto.ListenWorkloads(portPipe(name))
	if err != nil {
		return err
	}
	defer listener.Close()
	end, err := announceOffer(addressFile, token)
	if err != nil {
		return err
	}
	defer end()
	return hostdproto.ServeHandover(ctx, hostdproto.HandoverConfig{
		Token: token, Listener: func() net.Listener { return listener },
		StopAccepting: func(context.Context) error {
			if p.taken != nil { // the recorded port is on its way to this hostd: it is given up with the other
				select {
				case <-p.taken.done:
				case <-time.After(5 * time.Second):
				}
			}
			return p.StopAccepting()
		},
		Resume: func(context.Context) error { return errPortGivenUp },
	})
}

// acceptOffer is a listener on a port of its own.
func acceptOffer(ctx context.Context, _ string, _ netip.AddrPort, token []byte) (net.Listener, *hostdproto.Handover, error) {
	handover, err := hostdproto.DialHandover(ctx, portPipe(offerName(token)), token)
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, nil, errors.Join(err, handover.Close())
	}
	return listener, handover, nil
}

func (t *takenPort) finish(p *AccessProxy) {
	defer t.handover.Close()
	select {
	case <-p.runContext.Done():
		return
	case <-time.After(browsersMove):
	}
	if err := t.handover.Commit(func() error { return nil }); err != nil && p.runContext.Err() == nil {
		slog.Warn("the last version did not say that it gave the local proxy's port up", "error", err)
	}
	var listener net.Listener
	for deadline := time.Now().Add(accessPortWait); ; {
		var err error
		if listener, err = net.Listen("tcp4", t.known.String()); err == nil {
			break
		}
		if p.runContext.Err() != nil {
			return
		}
		if time.Now().After(deadline) {
			p.mu.Lock()
			stopped := p.stopped
			p.mu.Unlock()
			if stopped { // the recorded address is the next hostd's now
				return
			}
			slog.Warn("apps that use the local proxy's SOCKS5 address need the new one (pb exit status): another program took the port", "error", err)
			if err := recordAddress(t.addressFile, p.port); err != nil {
				slog.Warn("the local proxy's address is not known to pb", "error", err)
			}
			return
		}
		select {
		case <-p.runContext.Done():
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
	second := p.accept(listener)
	p.mu.Lock()
	stopped := p.stopped
	p.second = second
	p.mu.Unlock()
	if stopped { // StopAccepting did not see it
		_ = second.Close()
		return
	}
	go func() {
		defer safego.Report()
		_ = p.server.Serve(second)
	}()
}
