//go:build linux || darwin

package privatetunnelproxy

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/hostdproto"
)

// The open socket itself goes from one hostd to the next, so the port is never free: any user of the computer could take it, and
// would be sent what browsers and other apps send the proxy.

// portSocket is short: a socket's path has at most 104 bytes on macOS.
func portSocket(addressFile, offer string) string {
	return filepath.Join(filepath.Dir(addressFile), "p"+offer[:8])
}

// offerPort gives the listener to the hostd that takes over, and returns once browsers have that one. From the moment it has the
// listener only it accepts. If it ends before, the next one gets the listener.
func (p *AccessProxy) offerPort(ctx context.Context, addressFile string) error {
	conn, ok := p.port.(syscall.Conn)
	if !ok {
		return errors.New("the listener has no descriptor")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	// Not File: its Fd would make the socket, which both hostds share, a blocking one.
	duplicate := -1
	var dupErr error
	if err := errors.Join(raw.Control(func(fd uintptr) { duplicate, dupErr = unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 0) }), dupErr); err != nil {
		return err
	}
	file := os.NewFile(uintptr(duplicate), "private-access-port")
	defer file.Close()
	token, name := newOffer()
	listener, err := hostdproto.ListenWorkloads(portSocket(addressFile, name))
	if err != nil {
		return err
	}
	defer listener.Close()
	end, err := announceOffer(addressFile, token)
	if err != nil {
		return err
	}
	defer end()
	err = hostdproto.ServeHandover(ctx, listener.(*net.UnixListener), hostdproto.HandoverConfig{
		UID: os.Geteuid(), Token: token, Start: []*os.File{file}, Commit: []*os.File{file},
		Started: func() { _ = p.StopAccepting() },
	})
	if err == nil {
		p.settled() // the one before this may still wait: browsers have the next one now
	}
	return err
}

// acceptOffer is the listener itself.
func acceptOffer(ctx context.Context, addressFile string, known netip.AddrPort, token []byte) (net.Listener, *hostdproto.Handover, error) {
	handover, files, err := hostdproto.DialHandover(ctx, portSocket(addressFile, offerName(token)), os.Geteuid(), token, 1)
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.FileListener(files[0])
	_ = files[0].Close()
	if err == nil && listener.Addr().String() != known.String() {
		err = errors.Join(errors.New("another port"), listener.Close())
	}
	if err != nil {
		return nil, nil, errors.Join(err, handover.Close())
	}
	return listener, handover, nil
}

func (t *takenPort) finish(*AccessProxy) {
	files, _ := t.handover.Commit(1) // the one before this is gone already, or goes now
	for _, file := range files {
		_ = file.Close()
	}
	_ = t.handover.Close()
}
