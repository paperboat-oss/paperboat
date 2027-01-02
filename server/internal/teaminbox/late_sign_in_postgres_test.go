package teaminbox

import (
	"testing"
	"time"
)

// A machine's reports of its sign-in can arrive in another order than they were made: the newest stands.
func TestPostgresALateSignInReportChangesNothing(t *testing.T) {
	f := newStoredFixture(t)
	machine := "late_" + f.source
	f.machine(machine, f.sender, true)
	now := f.signIn(machine, f.sender)
	ended := "ended_" + machine
	f.exec(`INSERT INTO paperboat.cli_client_sessions(id,user_id,client_id,client_label,device_type,os,scopes,state,created_at,approved_at,revoked_at)
 VALUES($1,$2,'client','cli','desktop','linux',ARRAY['machines:connect'],'revoked',now(),now(),now())`, ended, f.sender)
	holds := func() (signedIn bool) {
		t.Helper()
		if err := f.db.SQL().QueryRowContext(f.ctx, `SELECT EXISTS(SELECT 1 FROM paperboat.user_machines h WHERE h.id=$1 AND `+signedInTo("h.id")+`)`, machine).Scan(&signedIn); err != nil {
			t.Fatal(err)
		}
		return signedIn
	}
	if !holds() {
		t.Fatal("the machine is not signed in")
	}
	for _, late := range []string{ended, ""} {
		if saved, err := f.s.ReportSignIn(f.ctx, machine, late, time.Now().Add(-time.Minute)); err != nil || saved {
			t.Errorf("the late report of %q: saved=%v, %v", late, saved, err)
		}
		if !holds() {
			t.Errorf("the late report of %q took the live sign-in away", late)
		}
	}
	for _, next := range []struct {
		session string
		want    bool
	}{{"", false}, {now, true}, {ended, false}} {
		if saved, err := f.s.ReportSignIn(f.ctx, machine, next.session, time.Now()); err != nil || !saved {
			t.Errorf("the next report of %q: saved=%v, %v", next.session, saved, err)
		}
		if holds() != next.want {
			t.Errorf("after the report of %q the machine is signed in: %v", next.session, !next.want)
		}
	}
	// What was reported after a sign-out is newer than every report before it.
	if saved, err := f.s.ReportSignIn(f.ctx, machine, now, time.Now().Add(-time.Minute)); err != nil || saved || holds() {
		t.Errorf("a late sign-in after a sign-out: saved=%v, %v", saved, err)
	}
}
