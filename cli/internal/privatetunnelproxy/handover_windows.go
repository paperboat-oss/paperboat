package privatetunnelproxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

// portPipe does not show the token: every user can list the pipes.
func portPipe(token []byte) string {
	name := sha256.Sum256(token)
	return `\\.\pipe\paperboat-access-port-` + hex.EncodeToString(name[:])
}

// offerPort returns once the hostd that takes over has the browsers and the recorded port.
func (p *AccessProxy) offerPort(ctx context.Context, addressFile string) error {
	token := newOfferToken()
	listener, err := hostdproto.ListenWorkloads(portPipe(token))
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
		StopAccepting: func(context.Context) error { return p.StopAccepting() },
		Resume:        func(context.Context) error { return errPortGivenUp },
	})
}

// takePort is a listener on a port of its own once the hostd before this one offers the recorded one; nil while there is no offer.
func takePort(ctx context.Context, addressFile string, known netip.AddrPort) (net.Listener, *takenPort) {
	token := readOffer(addressFile)
	if token == nil {
		return nil, nil
	}
	handover, err := hostdproto.DialHandover(ctx, portPipe(token), token)
	if err != nil {
		return nil, nil
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		_ = handover.Close()
		return nil, nil
	}
	return listener, &takenPort{handover: handover, addressFile: addressFile, known: known}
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
	p.second = second
	p.mu.Unlock()
	if p.runContext.Err() != nil { // Close did not see it
		_ = second.Close()
		return
	}
	go func() {
		defer safego.Report()
		_ = p.server.Serve(second)
	}()
}
