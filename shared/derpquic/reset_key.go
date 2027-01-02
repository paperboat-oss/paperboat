package derpquic

import (
	"crypto"
	"crypto/hkdf"
	"crypto/sha256"
	"crypto/x509"
	"fmt"

	"github.com/quic-go/quic-go"
)

// statelessResetKey is the same for every process of one relay and differs between relays. A process that was killed closed none of its
// connections: with this key the next one answers their packets with a reset (RFC 9000 section 10.3), and the other end dials again at
// once, not after MaxIdleTimeout.
func statelessResetKey(private crypto.PrivateKey, nodeID string) (*quic.StatelessResetKey, error) {
	encoded, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return nil, fmt.Errorf("relay QUIC reset key: %w", err)
	}
	defer clear(encoded)
	derived, err := hkdf.Key(sha256.New, encoded, nil, "paperboat/relay-quic/stateless-reset/"+nodeID, len(quic.StatelessResetKey{}))
	if err != nil {
		return nil, fmt.Errorf("relay QUIC reset key: %w", err)
	}
	return (*quic.StatelessResetKey)(derived), nil
}
