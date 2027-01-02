package usermachines

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paperboat-oss/paperboat/server/internal/helperruntime"
)

// slowHost reads "running" at generation, and answers about session only after meanwhile has happened.
type slowHost struct {
	session    string
	generation uint64
	meanwhile  func()
}

func (h slowHost) Terminal(_ context.Context, _, _, _, session, _ string) (helperruntime.Snapshot, error) {
	if session == h.session {
		h.meanwhile()
	}
	return helperruntime.Snapshot{ID: session, State: "running", Generation: h.generation}, nil
}

// The host's answer "running" is older than its report that the session ended: the end stands, unless the answer names a
// newer process. A session only presumed gone runs again.
func TestPostgresTerminalEndedDuringALiveLookStaysEnded(t *testing.T) {
	store := testStore(t)
	ctx := context.Background()
	service, _, owner, machine := terminalOrphanFixture(t, store)
	var environment string
	if err := store.SQL().QueryRowContext(ctx, `SELECT environment_id FROM paperboat.user_machines WHERE id=$1`, machine).Scan(&environment); err != nil {
		t.Fatal(err)
	}
	ended := func(id, state string) func() {
		return func() {
			if _, err := service.RecordTerminalStates(ctx, environment, machine, true, []TerminalStateObservation{{ID: id, State: state, Generation: 1}}); err != nil {
				t.Error(err)
			}
		}
	}
	look := func(id string) string {
		t.Helper()
		item, err := service.TerminalSessionSharing(ctx, owner, id)
		if err != nil {
			t.Fatal(err)
		}
		return item.State
	}
	sweep := func(string) string {
		t.Helper()
		if err := service.reconcileTerminalSessions(ctx); err != nil {
			t.Fatal(err)
		}
		return ""
	}
	adopt := func(id string) string {
		t.Helper()
		if _, err := service.AdoptOfflineTerminalSession(ctx, owner, machine, id); err != nil {
			t.Fatal(err)
		}
		return ""
	}
	for _, test := range []struct {
		name       string
		ask        func(string) string
		generation uint64
		gone       bool   // presumed gone before the look
		during     string // what the host reports during it
		want       string
	}{
		{"page, ended", look, 1, false, "exited", "exited"},
		{"page, started again", look, 2, false, "exited", "running"},
		{"page, presumed gone", look, 1, true, "", "running"},
		{"page, presumed gone, ended", look, 1, true, "closed", "closed"},
		{"sweep, ended", sweep, 1, false, "exited", "exited"},
		{"sweep, started again", sweep, 2, false, "exited", "running"},
		{"adoption, ended", adopt, 1, false, "exited", "exited"},
	} {
		t.Run(test.name, func(t *testing.T) {
			id := "terminal_offline_" + strings.ReplaceAll(uuid.NewString(), "-", "_")
			if test.name != "adoption, ended" { // that one makes the row itself
				insertOrphanSession(t, store, id, owner, machine, id[len(id)-12:], 24*time.Hour)
			}
			host := slowHost{session: id, generation: test.generation, meanwhile: func() {}}
			if test.during != "" {
				host.meanwhile = ended(id, test.during)
			}
			if test.gone {
				ended(id, "running")() // its process is known
				if err := service.markTerminalSessionAbsent(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			service.controlRuntime = host
			shown := test.ask(id)
			if test.generation == 2 {
				ended(id, "exited")() // the older process's report comes once more
			}
			var state string
			var closedAt sql.NullTime
			if err := store.SQL().QueryRowContext(ctx, `SELECT runtime_state,closed_at FROM paperboat.user_machine_terminal_sessions WHERE id=$1`, id).Scan(&state, &closedAt); err != nil {
				t.Fatal(err)
			}
			if state != test.want || closedAt.Valid != (test.want != "running") {
				t.Errorf("state = %s closed_at=%v, want %s", state, closedAt, test.want)
			}
			if wantShown := map[string]string{"exited": "closed", "closed": "closed", "running": "running"}[test.want]; shown != "" && shown != wantShown {
				t.Errorf("shown as %s, want %s", shown, wantShown)
			}
		})
	}
}
