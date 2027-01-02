package nativeprivateaccess

import (
	"cmp"
	"context"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/db"
	"github.com/paperboat-oss/paperboat/server/internal/teams"
)

// destination is where a private connection goes: a service of savedTeam.open and an address.
type destination struct{ service, address string }

// saveByRole lets members use the machine's port, its exit node, the published host and one address of the network; another one is the
// admins', and more rules may open more.
func (f *savedTeam) saveByRole(more ...string) {
	f.t.Helper()
	f.save(append(more, allow("role:member", "service:gateway/nas"), allow("role:member", "service:gateway/office/10.1.0.8"), allow("role:admin", "service:gateway/office/10.1.0.7"),
		`{"src": ["role:member"], "dst": ["machine:gateway"], "allow": ["private_access"], "ports": [8080]}`,
		`{"src": ["role:member"], "dst": ["machine:gateway"], "allow": ["exit_node"]}`)...)()
}

func (f *savedTeam) forMembers() []destination {
	return []destination{{ownPort, "127.0.0.1:8080"}, {exitNode, "93.184.216.34:443"}, {f.nas, "192.168.1.10:80"}, {f.network, "10.1.0.8:80"}}
}

// connect opens account's sessions to these places.
func (f *savedTeam) connect(account string, to ...destination) map[destination]string {
	f.t.Helper()
	sessions := map[destination]string{}
	for _, d := range to {
		session, err := f.open(account, d.service, d.address)
		if err != nil {
			f.t.Fatalf("%s opens %+v: %v", account, d, err)
		}
		sessions[d] = session
	}
	return sessions
}

// stays checks that account's sessions go on, and that the next connection takes the same ones.
func (f *savedTeam) stays(name, account string, sessions map[destination]string) {
	f.t.Helper()
	for d, session := range sessions {
		if state, reason := f.ended(session); state != "active" {
			f.t.Errorf("%s: %s's session to %+v is %s %q", name, account, d, state, reason)
		}
		if again, err := f.open(account, d.service, d.address); err != nil || again != session {
			f.t.Errorf("%s: %s's next connection to %+v has session %s, %v; want %s", name, account, d, again, err, session)
		}
	}
}

// number moves the team's number, as every change of a team does.
func (f *savedTeam) number(ctx context.Context, tx *db.Tx) error {
	return teams.AdvanceTx(ctx, tx, f.team)
}

// A change of the team that takes nothing from a member leaves their private connections alone. Each ended the sessions of the whole
// team, and the relays dropped what its people and machines held.
func TestATeamChangeLeavesTheConnectionsOfOthersPostgres(t *testing.T) {
	f := newSavedTeam(t)
	f.saveByRole()
	sessions := f.connect(f.keeps, f.forMembers()...)
	generation := func() uint64 {
		t.Helper()
		team, err := f.service.Get(f.ctx, f.owner, f.team)
		f.must(err)
		return team.Generation
	}
	mutate := func(r teams.MutationRequest) func() error {
		return func() error {
			r.OperationID, r.ExpectedGeneration = "op-"+r.Action+r.Role+f.suffix, generation()
			_, err := f.service.Mutate(f.ctx, f.owner, f.team, r)
			return err
		}
	}
	machine := func(action string) func() error {
		return func() error {
			_, err := f.service.Machine(f.ctx, f.owner, f.team, teams.MachineRequest{OperationID: "op-" + action + f.suffix, ExpectedGeneration: generation(), MachineID: f.other, Action: action})
			return err
		}
	}
	var invitation teams.Invitation
	for _, change := range []struct {
		name string
		do   func() error
	}{
		{"an invitation", func() (err error) {
			invitation, err = f.service.Invite(f.ctx, f.owner, f.team, teams.InviteRequest{OperationID: "op-invite" + f.suffix, ExpectedGeneration: generation(), AccountID: f.joins})
			return err
		}},
		{"a member added", func() error {
			_, err := f.service.Accept(f.ctx, f.joins, invitation.InvitationID, teams.AcceptRequest{OperationID: "op-accept" + f.suffix})
			return err
		}},
		{"a machine added", machine("share")},
		{"another machine taken out", machine("unshare")},
		{"a new name", mutate(teams.MutationRequest{Action: "rename", Name: "Crew"})},
		{"another member made admin", mutate(teams.MutationRequest{Action: "role", AccountID: f.loses, Role: "admin"})},
		{"another member made member", mutate(teams.MutationRequest{Action: "role", AccountID: f.loses, Role: "member"})},
		{"another member removed", mutate(teams.MutationRequest{Action: "remove", AccountID: f.loses})},
	} {
		person, host, number := f.read(f.keeps), f.read(f.machine), generation()
		if err := change.do(); err != nil {
			t.Fatalf("%s: %v", change.name, err)
		}
		if generation() == number {
			t.Errorf("%s: the team's number stays, so this checks nothing", change.name)
		}
		f.stays(change.name, f.keeps, sessions)
		if p, h := f.read(f.keeps), f.read(f.machine); p.relay != person.relay || h.relay != host.relay {
			t.Errorf("%s: the relays drop what %s and the machine hold: %+v to %+v, %+v to %+v", change.name, f.keeps, person, p, host, h)
		}
	}
}

// hasMoreRights makes the one who loses an admin and a member of a group of the company, and returns the group's rule.
func (f *savedTeam) hasMoreRights() string {
	f.t.Helper()
	domain := "net" + f.suffix + ".example.test"
	f.exec(`UPDATE paperboat.team_members SET role='admin' WHERE team_id=$1 AND account_id=$2`, f.team, f.loses)
	f.exec(`INSERT INTO paperboat.team_sso_domains(domain,team_id) VALUES($1,$2)`, domain, f.team)
	f.exec(`INSERT INTO paperboat.team_scim(team_id) VALUES($1)`, f.team)
	f.exec(`INSERT INTO paperboat.team_scim_groups(team_id,id,name) VALUES($1,'scg_net','Net')`, f.team)
	f.exec(`INSERT INTO paperboat.team_scim_users(team_id,id,user_name,email,active,attributes) VALUES($1,'scu_loses','loses',$2||'@example.test',true,'{}')`, f.team, f.loses)
	f.exec(`INSERT INTO paperboat.team_scim_members(team_id,group_id,user_id) VALUES($1,'scg_net','scu_loses')`, f.team)
	return allow("group:Net@"+domain, "service:gateway/office/10.1.0.9")
}

// leavesGroup takes the one who loses out of the company's group.
func (f *savedTeam) leavesGroup(ctx context.Context, tx *db.Tx) error {
	if _, err := tx.Exec(ctx, `DELETE FROM team_scim_members WHERE team_id=$1`, f.team); err != nil {
		return err
	}
	_, err := teams.FollowProviderGroupsTx(ctx, tx, f.team)
	return err
}

// together runs both at once: second starts while first has changed everything and has not committed, and has to wait for it.
func (f *savedTeam) together(first, second func(context.Context, *db.Tx) error) {
	f.t.Helper()
	done := make(chan error, 1)
	f.must(f.store.InTxOnce(f.ctx, func(ctx context.Context, tx *db.Tx) error {
		if err := first(ctx, tx); err != nil {
			return err
		}
		go func() { done <- f.store.InTx(f.ctx, second) }()
		for {
			var waits bool
			if err := f.store.SQL().QueryRowContext(f.ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock')`).Scan(&waits); err != nil || waits {
				return err
			}
			select {
			case err := <-done:
				f.t.Errorf("the second change did not wait for the first: %v", err)
				done <- err
				return nil
			case <-time.After(5 * time.Millisecond):
			}
		}
	}))
	f.must(<-done)
}

// Whoever loses a right is cut from it, and the relays drop what they and the machine hold, whichever of the lost right and the
// team's number moves first, in one transaction or in two at the same time.
func TestALostRightIsCutWithAnyOtherTeamChangePostgres(t *testing.T) {
	sql := func(query string) func(*savedTeam, context.Context, *db.Tx) error {
		return func(f *savedTeam, ctx context.Context, tx *db.Tx) error {
			_, err := tx.Exec(ctx, query, f.team)
			return err
		}
	}
	for _, lost := range []struct {
		name     string
		to       func(*savedTeam) []destination // what is lost with it; forMembers when nil
		do       func(*savedTeam, context.Context, *db.Tx) error
		unlocked bool   // the writer does not take the team's lock
		everyone bool   // the others lose it too
		reason   string // why the sessions end; machine_permission_revoked when empty
	}{
		{name: "the member is removed", do: func(f *savedTeam, ctx context.Context, tx *db.Tx) error {
			return teams.RemoveMemberTx(ctx, tx, f.team, f.loses)
		}},
		// The network and the exit node stay open to a member, but not every address behind them.
		{name: "an admin is made member", to: func(f *savedTeam) []destination {
			return []destination{{f.network, "10.1.0.7:80"}, {exitNode, "93.184.216.34:443"}}
		}, do: func(f *savedTeam, ctx context.Context, tx *db.Tx) error {
			_, err := tx.Exec(ctx, `UPDATE team_members SET role='member' WHERE team_id=$1 AND account_id=$2`, f.team, f.loses)
			return err
		}},
		{name: "the company takes them out of a group", to: func(f *savedTeam) []destination { return []destination{{f.network, "10.1.0.9:80"}} },
			do: (*savedTeam).leavesGroup},
		{name: "private access is turned off", to: func(f *savedTeam) []destination {
			return []destination{{ownPort, "127.0.0.1:8080"}, {f.nas, "192.168.1.10:80"}, {f.network, "10.1.0.8:80"}}
		}, do: func(f *savedTeam, ctx context.Context, tx *db.Tx) error {
			return teams.SetAllowPrivateAccessTx(ctx, tx, config.Default().WorkspacePolicy, f.team, f.owner, false)
		}, everyone: true},
		{name: "the machine leaves the team", do: sql(`UPDATE team_resource_bindings SET active=false,generation=generation+1 WHERE team_id=$1 AND resource_kind='machine' AND active`), everyone: true},
		{name: "the team is suspended", do: sql(`UPDATE teams SET suspended=true,suspended_at=now(),suspended_by=owner_account WHERE team_id=$1`), everyone: true},
		{name: "the company sign-in is due", do: sql(`UPDATE teams SET sso_required=true,sso_session_seconds=3600 WHERE team_id=$1`), everyone: true},
		{name: "the plan ends", do: sql(`UPDATE billing_workspaces SET state='canceled' WHERE team_id=$1`), unlocked: true, everyone: true},
		// Its machine goes first.
		{name: "the team is deleted", do: func(f *savedTeam, ctx context.Context, tx *db.Tx) error { return teams.DeleteTeamTx(ctx, tx, f.team) }, everyone: true,
			reason: "user_machine_revoked"},
	} {
		for order, run := range map[string]func(f *savedTeam, loss, number func(context.Context, *db.Tx) error){
			"the number first, in one": func(f *savedTeam, loss, number func(context.Context, *db.Tx) error) {
				f.must(f.store.InTx(f.ctx, func(ctx context.Context, tx *db.Tx) error {
					if err := number(ctx, tx); err != nil {
						return err
					}
					return loss(ctx, tx)
				}))
			},
			"the number last, in one": func(f *savedTeam, loss, number func(context.Context, *db.Tx) error) {
				f.must(f.store.InTx(f.ctx, func(ctx context.Context, tx *db.Tx) error {
					if err := loss(ctx, tx); err != nil {
						return err
					}
					return number(ctx, tx)
				}))
			},
			"at once, the number first": func(f *savedTeam, loss, number func(context.Context, *db.Tx) error) { f.together(number, loss) },
			"at once, the number last":  func(f *savedTeam, loss, number func(context.Context, *db.Tx) error) { f.together(loss, number) },
		} {
			t.Run(lost.name+"/"+order, func(t *testing.T) {
				f := newSavedTeam(t)
				f.saveByRole(f.hasMoreRights())

				to := f.forMembers()
				if lost.to != nil {
					to = lost.to(f)
				}
				sessions, others := f.connect(f.loses, to...), f.connect(f.keeps, f.forMembers()...)
				person, host, other := f.read(f.loses), f.read(f.machine), f.read(f.keeps)
				locked := func(do func(context.Context, *db.Tx) error) func(context.Context, *db.Tx) error {
					return func(ctx context.Context, tx *db.Tx) error {
						if err := teams.Lock(ctx, tx); err != nil {
							return err
						}
						return do(ctx, tx)
					}
				}
				loss := func(ctx context.Context, tx *db.Tx) error { return lost.do(f, ctx, tx) }
				if !lost.unlocked {
					loss = locked(loss)
				}
				run(f, loss, locked(f.number))

				want := cmp.Or(lost.reason, "machine_permission_revoked")
				for d, session := range sessions {
					if state, reason := f.ended(session); state != "revoked" || reason != want {
						t.Errorf("the session to %+v is %s %q, want revoked %q", d, state, reason, want)
					}
				}
				for endpoint, was := range map[string]generations{f.loses: person, f.machine: host} {
					var holds bool // a grant from before; a machine that is gone holds none
					f.must(f.store.SQL().QueryRowContext(f.ctx, `SELECT EXISTS(SELECT 1 FROM paperboat.peer_network_identities WHERE endpoint_id=$1 AND relay_revocation_generation<=$2)`, endpoint, was.config).Scan(&holds))
					if holds {
						t.Errorf("the relays keep what %s holds", endpoint)
					}
				}
				if _, err := f.open(f.loses, to[0].service, to[0].address); err == nil {
					t.Errorf("the next connection to %+v opens", to[0])
				}
				if lost.everyone {
					return
				}
				f.stays("who loses nothing", f.keeps, others)
				if now := f.read(f.keeps); now.relay != other.relay {
					t.Errorf("the relays drop what %s holds: %+v to %+v", f.keeps, other, now)
				}
			})
		}
	}
}

// A policy save ends the sessions of whoever keeps the right, and the relays keep what they hold until they open the next one. Who loses
// the right before that is cut as from an open session, and a change that takes nothing cuts nobody.
func TestARightLostAfterAPolicySaveIsCutPostgres(t *testing.T) {
	sql := func(query string) func(*savedTeam, context.Context, *db.Tx) error {
		return func(f *savedTeam, ctx context.Context, tx *db.Tx) error {
			_, err := tx.Exec(ctx, query, f.machine)
			return err
		}
	}
	unshare := sql(`UPDATE team_resource_bindings SET active=false,generation=generation+1 WHERE resource_kind='machine' AND resource_id=$1`)
	for _, lost := range []struct {
		name     string
		from     func(*savedTeam) []destination // the sessions that the loss ends; each when nil
		do       func(*savedTeam, context.Context, *db.Tx) error
		save     bool // the loss is another save
		at       bool // the save and the loss are one change
		everyone bool // the others lose it too
	}{
		{name: "the machine is unshared", do: unshare, everyone: true},
		{name: "the machine is unshared with the save", at: true, everyone: true, do: func(f *savedTeam, ctx context.Context, tx *db.Tx) error {
			if _, err := tx.Exec(ctx, `UPDATE workspace_policies SET version=version+1 WHERE team_id=$1`, f.team); err != nil {
				return err
			}
			return unshare(f, ctx, tx)
		}},
		{name: "another save takes the rule", save: true, everyone: true},
		{name: "the service is taken away", do: sql(`DELETE FROM machine_port_names WHERE machine_id=$1 AND name='nas'`), everyone: true,
			from: func(f *savedTeam) []destination { return []destination{{f.nas, "192.168.1.10:80"}} }},
		{name: "the exit node is taken away", do: sql(`DELETE FROM machine_exit_offers WHERE machine_id=$1`), everyone: true,
			from: func(*savedTeam) []destination { return []destination{{exitNode, "93.184.216.34:443"}} }},
		{name: "an admin is made member", from: func(*savedTeam) []destination { return []destination{{exitNode, "93.184.216.34:443"}} },
			do: func(f *savedTeam, ctx context.Context, tx *db.Tx) error {
				_, err := tx.Exec(ctx, `UPDATE team_members SET role='member' WHERE team_id=$1 AND account_id=$2`, f.team, f.loses)
				return err
			}},
		{name: "the company takes them out of a group", do: (*savedTeam).leavesGroup,
			from: func(*savedTeam) []destination { return []destination{{exitNode, "93.184.216.34:443"}} }},
	} {
		t.Run(lost.name, func(t *testing.T) {
			f := newSavedTeam(t)
			group := f.hasMoreRights()
			f.saveByRole(group)
			to := []destination{{ownPort, "127.0.0.1:8080"}, {exitNode, "93.184.216.34:443"}, {f.nas, "192.168.1.10:80"}}
			sessions := f.connect(f.loses, to...)
			f.connect(f.keeps, to...)
			change := func(do func(context.Context, *db.Tx) error) {
				t.Helper()
				f.must(f.store.InTx(f.ctx, func(ctx context.Context, tx *db.Tx) error {
					if err := teams.Lock(ctx, tx); err != nil {
						return err
					}
					return do(ctx, tx)
				}))
			}
			all := []string{f.loses, f.keeps, f.machine}
			before := map[string]generations{}
			for _, endpoint := range all {
				before[endpoint] = f.read(endpoint)
			}
			if !lost.at {
				f.saveByRole(group)
				f.saveByRole(group) // and one more, after which the right is still there
				change(f.number)
				for d, session := range sessions {
					if state, reason := f.ended(session); state != "revoked" || reason != "policy_renewed" {
						t.Fatalf("after the saves the session to %+v is %s %q, so this checks nothing", d, state, reason)
					}
				}
				for _, endpoint := range all {
					now := f.read(endpoint)
					if now.relay != before[endpoint].relay {
						t.Errorf("saves that take nothing cut %s: %+v to %+v", endpoint, before[endpoint], now)
					}
					before[endpoint] = now
				}
			}

			if lost.save {
				f.save(group)()
			} else {
				change(func(ctx context.Context, tx *db.Tx) error { return lost.do(f, ctx, tx) })
			}
			if lost.from != nil {
				to = lost.from(f)
			}
			for _, d := range to {
				if state, reason := f.ended(sessions[d]); state != "revoked" || reason != "machine_permission_revoked" {
					t.Errorf("the session to %+v is %s %q, want it ended for the lost right", d, state, reason)
				}
			}
			for _, endpoint := range []string{f.loses, f.machine} {
				if now := f.read(endpoint); now.relay <= before[endpoint].config {
					t.Errorf("the relays keep what %s holds: %+v to %+v", endpoint, before[endpoint], now)
				}
			}
			if now := f.read(f.keeps); !lost.everyone && now.relay != before[f.keeps].relay {
				t.Errorf("the relays drop what %s holds: %+v to %+v", f.keeps, before[f.keeps], now)
			}
			once := f.read(f.loses)
			change(f.number)
			if now := f.read(f.loses); now.relay != once.relay {
				t.Errorf("the next change of the team cuts %s again: %+v to %+v", f.loses, once, now)
			}
		})
	}
}
