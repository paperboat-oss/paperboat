//go:build unix

package nodelifecycle

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/shared/derpquic"
)

// A relay that starts is on the lists with its first report: that one leaves once it listens, which is a moment after Run starts.
func TestTheFirstReportOfAStartedRelaySaysReady(t *testing.T) {
	reports := make(chan bool, 8)
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			NodeID     string `json:"node_id"`
			Expected   uint64 `json:"expected_generation"`
			Generation uint64 `json:"node_generation"`
			Epoch      string `json:"process_epoch"`
			Ready      bool   `json:"ready"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		if r.URL.Path == "/v1/relay/nodes/start" {
			in.Generation = in.Expected + 1
		} else {
			reports <- in.Ready
		}
		_ = json.NewEncoder(w).Encode(Lease{NodeID: in.NodeID, Generation: in.Generation, ProcessEpoch: in.Epoch, ExpiresAt: time.Now().Add(10 * time.Second).Unix(), Revocations: []Revocation{}})
	}))
	defer api.Close()
	c, err := New(Config{URL: api.URL, HTTP: api.Client(), Credential: strings.Repeat("test", 16), NodeID: "relay", ExpectedGeneration: 1, StatePath: filepath.Join(t.TempDir(), "state")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	lease, err := c.Start(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	public, private, _ := ed25519.GenerateKey(rand.Reader)
	server, err := derpquic.NewServer(derpquic.Verifier{Issuer: "test", NodeID: "relay", NodeGeneration: lease.Generation, ProcessEpoch: lease.ProcessEpoch, Keys: map[string]ed25519.PublicKey{"test": public}})
	if err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = c.Run(ctx, server) }()
	time.AfterFunc(50*time.Millisecond, func() {
		_ = server.Serve(ctx, socket, &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{{1}}, PrivateKey: private}}})
	})
	select {
	case ready := <-reports:
		if !ready {
			t.Fatal("the first report of a relay that starts says it is not ready")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no report")
	}
}
