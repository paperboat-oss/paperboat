package nativeprivateaccess

import (
	"context"
	"errors"
	"testing"

	"github.com/paperboat-oss/paperboat/server/internal/db"
	"github.com/paperboat-oss/paperboat/server/internal/teams"
)

// A saved policy ends the private access sessions of its team. The relays drop what the two computers of a session hold only
// when its person lost the right: a save that changed nothing for them cut their open terminals.
func TestAPolicySaveFencesOnlyWhoLosesARightPostgres(t *testing.T) {
	f := newSavedTeam(t)
	keeps, loses, machine, nas, network, save := f.keeps, f.loses, f.machine, f.nas, f.network, f.save
	// change runs do while each of people has a connection to address open, and checks that it ends every session, moves the
	// configuration of their logins and the machine, and fences exactly the named ones.
	change := func(name, service, address string, people []string, do func(), fenced ...string) {
		t.Helper()
		sessions, before := map[string]string{}, map[string]generations{}
		for _, account := range people {
			var err error
			if sessions[account], err = f.open(account, service, address); err != nil {
				t.Fatalf("%s: %s opens %s: %v", name, account, address, err)
			}
		}
		for _, endpoint := range append([]string{machine}, people...) {
			before[endpoint] = f.read(endpoint)
		}
		do()
		cut := map[string]bool{}
		for _, endpoint := range fenced {
			cut[endpoint] = true
		}
		for account, session := range sessions {
			want := "policy_renewed"
			if cut[account] {
				want = "machine_permission_revoked"
			}
			if state, reason := f.ended(session); state != "revoked" || reason != want {
				t.Errorf("%s: %s's session is %s %q; want revoked %q", name, account, state, reason, want)
			}
		}
		for endpoint, was := range before {
			now := f.read(endpoint)
			if now.config <= was.config || (now.relay > was.config) != cut[endpoint] || !cut[endpoint] && now.relay != was.relay {
				t.Errorf("%s: %s went from %+v to %+v, want its configuration moved and fenced=%v", name, endpoint, was, now, cut[endpoint])
			}
		}
	}

	both := []string{keeps, loses}
	nasRule := func(account string) string { return allow(user(account), "service:gateway/nas") }
	save(nasRule(keeps), nasRule(loses))()
	change("a save that changes nothing for them", nas, "192.168.1.10:80", both, save(nasRule(keeps), nasRule(loses)))
	change("a save that takes one person's right", nas, "192.168.1.10:80", both, save(nasRule(keeps)), loses, machine)
	if _, err := f.open(loses, nas, "192.168.1.10:80"); !errors.Is(err, ErrDenied) {
		t.Errorf("who lost the right opens it again: %v", err)
	}
	change("a save that takes the only right", nas, "192.168.1.10:80", []string{keeps}, save(), keeps, machine)

	// The session of a network does not say to which address it went.
	address := func(ip string) string { return allow(user(keeps), "service:gateway/office/"+ip) }
	save(address("10.1.0.7"))()
	change("a rule moved to another address of a network", network, "10.1.0.7:80", []string{keeps}, save(address("10.1.0.8")), keeps, machine)
	if _, err := f.open(keeps, network, "10.1.0.7:80"); !errors.Is(err, ErrDenied) {
		t.Errorf("the address whose rule moved away: %v", err)
	}
	if _, err := f.open(keeps, network, "10.1.0.8:80"); err != nil {
		t.Errorf("the address the rule moved to: %v", err)
	}

	save(nasRule(keeps), nasRule(loses))()
	change("a member removed", nas, "192.168.1.10:80", []string{loses}, func() {
		if err := f.store.InTx(f.ctx, func(ctx context.Context, tx *db.Tx) error {
			if err := teams.Lock(ctx, tx); err != nil {
				return err
			}
			return teams.RemoveMemberTx(ctx, tx, f.team, loses)
		}); err != nil {
			t.Fatal(err)
		}
	}, loses, machine)
	change("the machine taken out of the team", nas, "192.168.1.10:80", []string{keeps}, func() {
		f.exec(`UPDATE paperboat.team_resource_bindings SET active=false,generation=generation+1 WHERE resource_kind='machine' AND resource_id=$1`, machine)
	}, keeps, machine)
}
