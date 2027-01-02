package controlplane

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Two computers run with one edge's identity. The one that started last has the node and keeps it: the other is told so
// and does not take it back at its next heartbeat. A restart, whose process is new, is never held up, and neither is the
// replacement in an update, which has the epoch of the process it replaces. When the one that serves is gone, the other
// may have the node again.
func TestAReplacedEdgeDoesNotTakeTheNodeBack(t *testing.T) {
	f := newDrainHeartbeatFixture(t)
	now := time.Now().UTC()
	f.service.clock = func() time.Time { return now }
	register := func(epoch string) (status int, code string) {
		t.Helper()
		registration := edgeNodeRegistration{NodeID: f.node, EdgePool: f.node, Protocol: "1.0", ProcessEpoch: epoch}
		registration.Endpoint.Host, registration.Endpoint.TCPPort, registration.Endpoint.QUICPort = "edge.example.test", 7272, 7273
		body, err := json.Marshal(registration)
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/v1/nodes/register", bytes.NewReader(body)).WithContext(t.Context())
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		f.service.handleRegister(response, request)
		var answer struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(response.Body.Bytes(), &answer)
		return response.Code, answer.Code
	}
	serves := func(epoch string) {
		t.Helper()
		if _, err := f.service.Heartbeat(t.Context(), edgeNodeObservation{NodeID: f.node, ProcessEpoch: epoch, Ready: true, At: now}); err != nil {
			t.Fatalf("%s: heartbeat: %v", epoch, err)
		}
		if state, ready, _ := f.row(); state != "ready" || !ready {
			t.Fatalf("%s: state=%s ready=%v", epoch, state, ready)
		}
	}
	starts := func(epoch string) {
		t.Helper()
		if status, code := register(epoch); status != http.StatusNoContent {
			t.Fatalf("%s: start = %d %s", epoch, status, code)
		}
		serves(epoch)
	}
	refused := func(epoch, serving string) {
		t.Helper()
		if _, err := f.service.Heartbeat(t.Context(), edgeNodeObservation{NodeID: f.node, ProcessEpoch: epoch, Ready: true, At: now}); err == nil {
			t.Fatalf("%s: a replaced process's heartbeat was accepted", epoch)
		}
		if status, code := register(epoch); status != http.StatusConflict || code != "node_replaced" {
			t.Errorf("%s: a replaced process registers again = %d %q, want 409 node_replaced", epoch, status, code)
		}
		serves(serving)
	}

	starts("epoch_one")
	starts("epoch_two") // at once: a restart after a crash, or a second computer
	refused("epoch_one", "epoch_two")
	starts("epoch_two") // the replacement of an update
	starts("epoch_three")
	refused("epoch_two", "epoch_three")
	refused("epoch_one", "epoch_three") // not only the one replaced last

	now = now.Add(59 * time.Second)
	serves("epoch_three")
	refused("epoch_one", "epoch_three")
	now = now.Add(61 * time.Second) // the one that served is gone
	starts("epoch_one")
	refused("epoch_three", "epoch_one")
}
