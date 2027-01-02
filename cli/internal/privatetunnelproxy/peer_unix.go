//go:build linux || darwin

package privatetunnelproxy

import "github.com/paperboat-oss/paperboat/cli/internal/machineguard"

func init() { platformPeerOwner = machineguard.ConnectionOwnerUID }

func platformOwnSID() string { return "" }

func peerRefusalReason(err error) string { return machineguard.AttributionRefusalReason(err) }
