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

func portSocket(addressFile string) string {
	return filepath.Join(filepath.Dir(addressFile), "port.sock")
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
	listener, err := hostdproto.ListenWorkloads(portSocket(addressFile))
	if err != nil {
		return err
	}
	defer listener.Close()
	token := newOfferToken()
	end, err := announceOffer(addressFile, token)
	if err != nil {
		return err
	}
	defer end()
	return hostdproto.ServeHandover(ctx, listener.(*net.UnixListener), hostdproto.HandoverConfig{
		UID: os.Geteuid(), Token: token, Start: []*os.File{file}, Commit: []*os.File{file},
		Started: func() { _ = p.StopAccepting() },
	})
}

// takePort is the listener the hostd before this one offers; nil while there is no offer.
func takePort(ctx context.Context, addressFile string, known netip.AddrPort) (net.Listener, *takenPort) {
	token := readOffer(addressFile)
	if token == nil {
		return nil, nil
	}
	handover, files, err := hostdproto.DialHandover(ctx, portSocket(addressFile), os.Geteuid(), token, 1)
	if err != nil {
		return nil, nil
	}
	listener, err := net.FileListener(files[0])
	_ = files[0].Close()
	if err == nil && listener.Addr().String() != known.String() {
		err = errors.Join(errors.New("another port"), listener.Close())
	}
	if err != nil {
		_ = handover.Close()
		return nil, nil
	}
	return listener, &takenPort{handover: handover, addressFile: addressFile, known: known}
}

func (t *takenPort) finish(*AccessProxy) {
	files, _ := t.handover.Commit(1) // the one before this is gone already, or goes now
	for _, file := range files {
		_ = file.Close()
	}
	_ = t.handover.Close()
}
