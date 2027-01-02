package peersessions

import (
	"context"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/shared/peernetwork"
)

// A machine that hears of a relay's new address asks once. The server process that answers it may not have heard the notification yet:
// it must not answer from the relays it read before the change, or the machine keeps the old address until its next regular renewal.
func TestARenewalNeverGetsRelaysOlderThanTheAnnouncedChangeOnPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	f := newBasisFixture(t, ctx, 2, 0, 0)
	relay := addTestRelay(t, f, "moving", "account", f.account)
	f.exec(`UPDATE paperboat.control_tunnel_nodes SET public_ingress_ipv4='8.8.4.4',public_ingress_verified_at=now() WHERE id=$1`, relay)

	var nodes []peernetwork.RegionalNode
	var grants []peernetwork.RelayGrant
	late, err := NewNetworkService(f.store, grantRecorder{grants: &grants, candidates: &nodes}, "https://issuer.example.test")
	if err != nil {
		t.Fatal(err)
	}
	late.cache.reset(true) // it listens, and nothing it is sent has arrived yet
	ask := func(endpoint, operation string, base uint64) (string, NetworkConfigResult) {
		t.Helper()
		nodes = nil
		request := f.request(endpoint)
		request.OperationID, request.BaseGeneration = "late_"+operation+"_"+f.account, base
		result, err := late.Configuration(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range nodes {
			if n.NodeID == relay {
				return n.EndpointIPv4, result
			}
		}
		return "", result
	}
	var held []uint64
	for _, endpoint := range f.endpoints {
		at, result := ask(endpoint, "before_"+endpoint, 0)
		if at != "8.8.4.4" {
			t.Fatalf("before the change the relay is at %q", at)
		}
		held = append(held, peernetwork.ConfigurationGeneration(result.Configuration))
	}
	f.exec(`WITH moved AS (UPDATE paperboat.control_tunnel_nodes SET public_ingress_ipv4='8.8.8.8' WHERE id=$1 RETURNING id)
 SELECT paperboat.publish_account_topic(ARRAY[$2],'peer_network') FROM moved`, relay, f.account)
	for i, endpoint := range f.endpoints {
		if at, result := ask(endpoint, "after_"+endpoint, held[i]); at != "8.8.8.8" {
			t.Errorf("%s asked after the change was announced and got the relay at %q (unchanged %v), want its new address", endpoint, at, result.Unchanged)
		}
	}
}
