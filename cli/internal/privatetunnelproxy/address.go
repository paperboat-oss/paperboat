package privatetunnelproxy

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/atomicfile"
	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/hostdproto"
	"github.com/paperboat-oss/paperboat/shared/safego"
)

// The proxy keeps its port across restarts, because people put its SOCKS5 address in other apps. Ports are taken from
// a small range below every system's ephemeral ports, next to the machine guard's PAC port on the Mac (17391); each OS user's
// proxy gets its own.
const (
	firstAccessPort = 17392
	accessPorts     = 16
	// accessPortWait is how long a new hostd waits for the one it replaces to give the port up (StopAccepting).
	accessPortWait = 10 * time.Second
)

// portOfferLimit is how long a hostd that ends offers its port to the next one, and how long that one waits for the offer: a
// handover may take as long.
var portOfferLimit = hostdproto.HandoverCommitTimeout

// offerSettles is how long after an offer to another hostd the port is left to that one: on Windows it takes the port a moment after
// the one before it let go, and offers it in turn.
const offerSettles = time.Second

// AddressPath is where the proxy of a runtime state root records its address, for `pb exit status`.
func AddressPath(stateRoot string) string {
	return filepath.Join(stateRoot, "private-access", "proxy-address")
}

// listenAccess is the proxy's listener and, when a hostd before this one gave it or still holds the known port, how that ends. That
// can be so without a takeover: the hostd that took over ended early, and the one before it still offers the port.
func listenAccess(ctx context.Context, port uint16, addressFile string, takeover bool) (net.Listener, *takenPort, error) {
	listen := func(port uint16) (net.Listener, error) {
		return net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
	}
	if port != 0 || addressFile == "" {
		listener, err := listen(port)
		return listener, nil, err
	}
	var taken *takenPort
	listener := func() net.Listener {
		if known, err := readAccessAddress(addressFile); err == nil {
			wait := accessPortWait
			if takeover {
				wait = portOfferLimit
			}
			var offered time.Time
			for deadline := time.Now().Add(wait); ; {
				var listener net.Listener
				var busy bool
				if listener, taken, busy = takePort(ctx, addressFile, known); taken != nil {
					return listener
				}
				if busy {
					offered = time.Now()
				}
				if time.Since(offered) > offerSettles {
					if listener, err := listen(known.Port()); err == nil {
						return listener
					}
				}
				if ctx.Err() != nil || time.Now().After(deadline) {
					break
				}
				select {
				case <-ctx.Done():
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		for port := range uint16(accessPorts) {
			if listener, err := listen(firstAccessPort + port); err == nil {
				return listener
			}
		}
		return nil
	}()
	if listener == nil {
		var err error
		if listener, err = listen(0); err != nil {
			return nil, nil, err
		}
	}
	if taken != nil { // the recorded address stays
		return listener, taken, nil
	}
	if err := recordAddress(addressFile, listener); err != nil {
		return nil, nil, errors.Join(err, listener.Close())
	}
	return listener, nil, nil
}

func recordAddress(addressFile string, listener net.Listener) error {
	if err := atomicfile.Write(addressFile, []byte(listener.Addr().String()+"\n"), atomicfile.Options{Mode: 0o600, OwnerUID: -1, OwnerGID: -1, Volatile: true}); err != nil {
		return fmt.Errorf("record the local proxy's address: %w", err)
	}
	return nil
}

// takenPort is the known port of a hostd that ends while this one starts.
type takenPort struct {
	handover    *hostdproto.Handover
	addressFile string
	known       netip.AddrPort
	once        sync.Once
	done        chan struct{} // closed once finish is through
}

const offerPrefix = "port-offer-"

// newOffer is what the two hostds show each other for one offer, and the offer's name. Each offer has files of its own: two updates
// close together make two, and one that ends must not take the other's away. Nobody can guess the name: on Windows any user could
// make a pipe of that name first.
func newOffer() (token []byte, name string) {
	token = make([]byte, 32)
	_, _ = rand.Read(token) // never fails (crypto/rand)
	return token, offerName(token)
}

// offerName does not show the token: every user of a Windows computer can list the pipes.
func offerName(token []byte) string {
	sum := sha256.Sum256(token)
	return hex.EncodeToString(sum[:])
}

// portSocket is where an offer is answered on Linux and macOS. It is short: a socket's path has at most 104 bytes on macOS.
func portSocket(addressFile, offer string) string {
	return filepath.Join(filepath.Dir(addressFile), "p"+offer[:min(8, len(offer))])
}

// announceOffer lets this user's next hostd find the offer, until the returned end.
func announceOffer(addressFile string, token []byte) (end func(), err error) {
	path := filepath.Join(filepath.Dir(addressFile), offerPrefix+offerName(token)[:16])
	if err := atomicfile.Write(path, token, atomicfile.Options{Mode: 0o600, OwnerUID: -1, OwnerGID: -1, Volatile: true}); err != nil {
		return nil, fmt.Errorf("offer the local proxy's port: %w", err)
	}
	return func() { _ = os.Remove(path) }, nil
}

// readOffers is the tokens of the offers, the newest first. One that is older than an offer can be was left by a crash, and goes.
func readOffers(addressFile string) [][]byte {
	folder := filepath.Dir(addressFile)
	entries, err := os.ReadDir(folder)
	if err != nil {
		return nil
	}
	type offer struct {
		token []byte
		made  time.Time
	}
	var offers []offer
	for _, entry := range entries {
		info, err := entry.Info()
		if !strings.HasPrefix(entry.Name(), offerPrefix) || err != nil || !info.Mode().IsRegular() {
			continue
		}
		path := filepath.Join(folder, entry.Name())
		if time.Since(info.ModTime()) > 2*portOfferLimit {
			_ = os.Remove(path)
			_ = os.Remove(portSocket(addressFile, strings.TrimPrefix(entry.Name(), offerPrefix)))
			continue
		}
		if token, err := os.ReadFile(path); err == nil && len(token) == 32 {
			offers = append(offers, offer{token, info.ModTime()})
		}
	}
	slices.SortFunc(offers, func(a, b offer) int { return b.made.Compare(a.made) })
	tokens := make([][]byte, len(offers))
	for i, offer := range offers {
		tokens[i] = offer.token
	}
	return tokens
}

// takePort is the listener of this hostd once one before it offers the known port; nil while none does. busy: there is an offer, but
// not for this one now.
func takePort(ctx context.Context, addressFile string, known netip.AddrPort) (listener net.Listener, taken *takenPort, busy bool) {
	for _, token := range readOffers(addressFile) {
		listener, handover, err := acceptOffer(ctx, addressFile, known, token)
		if err == nil {
			return listener, &takenPort{handover: handover, addressFile: addressFile, known: known, done: make(chan struct{})}, false
		}
		busy = busy || !errors.Is(err, hostdproto.ErrNoHandover)
	}
	return nil, nil, busy
}

// settled lets the hostd before this one go: browsers have this proxy now.
func (p *AccessProxy) settled() {
	if p.taken == nil {
		return
	}
	p.taken.once.Do(func() {
		go func() {
			defer safego.Report()
			defer close(p.taken.done)
			p.taken.finish(p)
		}()
	})
}

// exitRulePath is where the proxy keeps the exit node's PAC rule beside its address: a proxy that starts before the
// daemon answers then sends browsers to itself, where they are refused, instead of letting them go direct.
func exitRulePath(addressFile string) string {
	if addressFile == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(addressFile), "exit-rule")
}

func saveExitRule(path, rule string) error {
	if path == "" {
		return nil
	}
	if rule == "" {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("forget the exit node's browser rule: %w", err)
		}
		return nil
	}
	if err := atomicfile.Write(path, []byte(rule), atomicfile.CurrentOwnerOptions(0o600)); err != nil {
		return fmt.Errorf("keep the exit node's browser rule: %w", err)
	}
	return nil
}

// everythingToProxy is the exit rule when the real one cannot be read or does not fit: every host goes to the proxy, which
// refuses what the exit node may not carry. Never direct.
const everythingToProxy = "  return proxy;\n"

// readExitRule is the kept rule, "" when none was kept.
func readExitRule(path string) string {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		return everythingToProxy
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maximumLANPACBytes+1))
	if err != nil || len(data) > maximumLANPACBytes {
		return everythingToProxy
	}
	return string(data)
}

func readAccessAddress(path string) (netip.AddrPort, error) {
	file, err := os.Open(path)
	if err != nil {
		return netip.AddrPort{}, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, 64))
	if err != nil {
		return netip.AddrPort{}, err
	}
	address, err := netip.ParseAddrPort(strings.TrimSpace(string(data)))
	if err != nil || address.Addr() != netip.AddrFrom4([4]byte{127, 0, 0, 1}) || address.Port() == 0 {
		return netip.AddrPort{}, ErrAccessProxyInvalid
	}
	return address, nil
}

// SOCKSAddress is the address of this OS user's running proxy, "" when none answers SOCKS5 there for this user.
func SOCKSAddress(ctx context.Context, addressFile string) string {
	address, err := readAccessAddress(addressFile)
	if err != nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", address.String())
	if err != nil {
		return ""
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	answer := make([]byte, 2)
	if conn.SetDeadline(deadline) != nil {
		return ""
	}
	if _, err := conn.Write([]byte{socksVersion, 1, socksNoAuth}); err != nil {
		return ""
	}
	if _, err := io.ReadFull(conn, answer); err != nil || answer[0] != socksVersion || answer[1] != socksNoAuth {
		return ""
	}
	return address.String()
}
