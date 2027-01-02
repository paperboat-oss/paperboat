//go:build darwin || linux || windows

package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// The server's answer carries the on/off set of the machine's home policy; one answer applies it (no acknowledgement
// round trip), and an answer without it is refused before the readiness receipt.
func TestRuntimeObservationAppliesPolicyCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name, answer string
		ok           bool
		requests     int32
	}{
		// Managed SSH turning on changes what the observation reports (ssh_host): it is sent again at once.
		{"applied", `{"data":{"machine_capabilities":{"schema":"paperboat.machine-capabilities/v1","desired":{"managed_ssh":true,"exec":true}}}}`, true, 2},
		{"missing", `{"data":{}}`, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(tc.answer))
			}))
			defer backend.Close()
			controller := newMachineCapabilityController(nil)
			sender := &runtimeObservationSender{endpoint: backend.URL + "/v1/runtime-observations", tokens: livenessObservationTokenSource{}, proofs: livenessObservationProofSource{}, operationID: func() (string, error) { return "operation_capabilities", nil }, environmentID: "environment_fixture", machineID: "machine_fixture", reporterVersion: "test", workerGeneration: 1, client: backend.Client(), receiptPath: filepath.Join(t.TempDir(), "runtime", "server-heartbeat.json"), capabilitiesController: controller}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := sender.Send(ctx)
			_, receiptErr := os.Stat(sender.receiptPath)
			if calls.Load() != tc.requests {
				t.Fatalf("requests=%d, want %d", calls.Load(), tc.requests)
			}
			if tc.ok != (err == nil && receiptErr == nil) {
				t.Fatalf("send=%v receipt=%v", err, receiptErr)
			}
			if tc.ok && (!controller.Enabled("ssh.v1") || !controller.Enabled("exec.v1") || controller.Enabled("terminal.v1")) {
				t.Fatal("the answer's policy was not applied")
			}
		})
	}
}

// While an update hands over, an answer that left the server before SSH was turned off reaches one worker after the other
// one saved the off: it does not turn SSH on again, and the server is asked again.
func TestALateAnswerTurnsNothingOnAgain(t *testing.T) {
	answer := func(ssh string) []byte {
		return []byte(`{"data":{"machine_capabilities":{"schema":"paperboat.machine-capabilities/v1","desired":{"terminal":true,"managed_ssh":` + ssh + `}}}}`)
	}
	selection := func(ssh bool) machineCapabilityPolicy {
		return machineCapabilityPolicy{Schema: machineCapabilitiesSchemaV1, Desired: machineCapabilitySelection{Terminal: true, ManagedSSH: ssh}}
	}
	for _, tc := range []struct {
		name     string
		answers  []string // of the server; the other worker turns SSH off while the first is on its way (SSH turned on is reported at once)
		ssh, err bool
	}{
		{name: "off stays", answers: []string{"true", "false"}},
		{name: "on again since", answers: []string{"true", "true", "true"}, ssh: true},
		{name: "not asked again", answers: []string{"true"}, err: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "machine-capabilities.json")
			var turned []bool
			old := newMachineCapabilityController(func(_ context.Context, _, next machineCapabilitySelection) error {
				turned = append(turned, next.ManagedSSH)
				return nil
			})
			next := newMachineCapabilityController(nil)
			for _, worker := range []*machineCapabilityController{old, next} {
				worker.Persist(path, 4)
				if err := worker.Apply(t.Context(), selection(true)); err != nil {
					t.Fatal(err)
				}
			}
			turned = nil
			calls := 0
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls > len(tc.answers) {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				if calls == 1 {
					if err := next.Apply(r.Context(), selection(false)); err != nil {
						t.Error(err)
					}
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write(answer(tc.answers[calls-1]))
			}))
			defer backend.Close()
			sender := &runtimeObservationSender{endpoint: backend.URL + "/v1/runtime-observations", tokens: livenessObservationTokenSource{}, proofs: livenessObservationProofSource{}, operationID: func() (string, error) { return "operation_capabilities", nil }, environmentID: "environment_fixture", machineID: "machine_fixture", reporterVersion: "test", workerGeneration: 1, client: backend.Client(), capabilitiesController: old}
			if err := sender.Send(t.Context()); (err != nil) != tc.err {
				t.Fatalf("send = %v", err)
			}
			saved, _ := savedMachineCapabilities(path, 4)
			if old.Enabled("ssh.v1") != tc.ssh || saved.Desired.ManagedSSH != tc.ssh || !old.Enabled("terminal.v1") {
				t.Fatalf("SSH here %v, saved %v, want %v", old.Enabled("ssh.v1"), saved.Desired.ManagedSSH, tc.ssh)
			}
			want := []bool{false}
			if tc.ssh {
				want = append(want, true)
			}
			if !slices.Equal(turned, want) {
				t.Fatalf("SSH was turned %v, want %v", turned, want)
			}
		})
	}
}
