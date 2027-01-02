package peersessions

import (
	"context"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/shared/peernetwork"
)

// A machine asks for the relay that just restarted before that one has reported itself ready, and again a second later. The answer without
// it must not be used for the second question.
func TestARestartedRelayIsListedWithItsFirstReportOnPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	f := newBasisFixture(t, ctx, 1, 0, 0)
	relay := addTestRelay(t, f, "restarted", "account", f.account)
	var nodes []peernetwork.RegionalNode
	var grants []peernetwork.RelayGrant
	service, err := NewNetworkService(f.store, grantRecorder{grants: &grants, candidates: &nodes}, "https://issuer.example.test")
	if err != nil {
		t.Fatal(err)
	}
	service.cache.reset(true)
	epoch := func(operation string) string {
		t.Helper()
		nodes = nil
		request := f.request(f.endpoints[0])
		request.OperationID = "restarted_" + operation + "_" + f.account
		if _, err := service.Configuration(ctx, request); err != nil {
			t.Fatal(err)
		}
		for _, n := range nodes {
			if n.NodeID == relay {
				return n.ProcessEpoch
			}
		}
		return ""
	}
	if got := epoch("before"); got != "epoch" {
		t.Fatalf("before the restart the relay is listed as %q", got)
	}
	f.exec(`UPDATE paperboat.control_tunnel_nodes SET state='registered',ready=false,process_epoch='epoch_again',node_generation=2 WHERE id=$1`, relay)
	service.cache.notify("relays")
	if got := epoch("started"); got != "" {
		t.Fatalf("a relay that is not ready is listed as %q", got)
	}
	f.exec(`UPDATE paperboat.control_tunnel_nodes SET state='ready',ready=true WHERE id=$1`, relay)
	service.cache.notify("relays")
	if got := epoch("ready"); got != "epoch_again" {
		t.Fatalf("a relay that is ready again is listed as %q, want epoch_again", got)
	}
}
