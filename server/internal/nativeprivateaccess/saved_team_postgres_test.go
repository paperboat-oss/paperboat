package nativeprivateaccess

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/db"
	"github.com/paperboat-oss/paperboat/server/internal/teams"
)

// savedTeam is a team with one machine, which publishes a host (nas) and a network (network), serves a port of its own (8080) and is
// the team's exit node. Its people open private connections as pb does.
type savedTeam struct {
	t                           *testing.T
	ctx                         context.Context
	store                       *db.DB
	service                     *teams.Service
	resolver                    *SQLResolver
	suffix, owner, keeps, loses string
	joins                       string // has an account and is not in the team
	team, machine, other        string // other is the owner's own machine
	nas, network                string
	saves                       int
}

func newSavedTeam(t *testing.T) *savedTeam {
	t.Helper()
	dsn := os.Getenv("PAPERBOAT_TEST_DATABASE_DSN")
	if dsn == "" {
		t.Skip("set PAPERBOAT_TEST_DATABASE_DSN")
	}
	if err := db.ValidateIsolatedTestDSN(dsn, os.Getenv("PAPERBOAT_DATABASE_DSN")); err != nil {
		t.Fatal(err)
	}
	store, err := db.Open(config.Database{Driver: "postgres", DSN: dsn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if err := db.Migrate(context.Background(), store); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	s := fmt.Sprint(time.Now().UnixNano())
	f := &savedTeam{t: t, ctx: ctx, store: store, service: teams.NewService(store), suffix: s, owner: "ps-owner-" + s, keeps: "ps-keeps-" + s, loses: "ps-loses-" + s,
		joins: "ps-joins-" + s, team: "ps-team-" + s, machine: "ps-m-" + s, other: "ps-o-" + s, nas: "pn_nas" + s, network: "pn_net" + s}
	f.service.ConfigureMail(config.Default().Mail)
	if f.resolver, err = NewSQLResolver(store); err != nil {
		t.Fatal(err)
	}
	accounts, machines := []string{f.owner, f.keeps, f.loses, f.joins}, []string{f.machine, f.other}
	f.exec(`INSERT INTO paperboat.users(id,workos_subject,primary_email,status,email_verified) SELECT u,u,u||'@example.test','active',true FROM unnest($1::text[]) u`, accounts)
	f.exec(`INSERT INTO paperboat.cli_client_sessions(id,user_id,client_id,client_label,device_type,os,scopes,state,created_at,approved_at)
 SELECT u,u,u,'x','desktop','linux',ARRAY['machines:connect'],'active',now(),now() FROM unnest($1::text[]) u`, accounts)
	f.exec(`INSERT INTO paperboat.control_environments(id,workspace_id,owner_user_id) SELECT m,m,$2 FROM unnest($1::text[]) m`, machines, f.owner)
	f.exec(`INSERT INTO paperboat.teams(team_id,owner_account,generation) VALUES($1,$2,1)`, f.team, f.owner)
	f.exec(`INSERT INTO paperboat.billing_workspaces(id,team_id,state,product_code,quantity,period_start,period_end) VALUES('bw-'||$1,$1,'active','team-pro',9,now()-interval '1 hour',now()+interval '1 hour')`, f.team)
	f.exec(`INSERT INTO paperboat.team_members(team_id,account_id,membership_generation,role,active) VALUES($1,$2,1,'admin',true),($1,$3,1,'member',true),($1,$4,1,'member',true)`, f.team, f.owner, f.keeps, f.loses)
	f.exec(`INSERT INTO paperboat.user_machines(id,user_id,environment_id,alias,platform,architecture,workspace_root,state,seat_state,online,installation_generation,owner_team_id)
 VALUES($1,$3,$1,'gateway','linux','amd64','/w','online','occupied',true,1,$4),($2,$3,$2,'laptop','linux','amd64','/w','online','occupied',true,1,NULL)`, f.machine, f.other, f.owner, f.team)
	f.exec(`INSERT INTO paperboat.machine_service_snapshots(machine_id,installation_generation,boot_id,started_at,generation,services,expires_at,updated_at) VALUES($1,1,'boot-012345678901',now(),1,'[{"port":8080,"address_family":"ipv4"}]'::jsonb,now()+interval '1 hour',now())`, f.machine)
	f.exec(`INSERT INTO paperboat.team_resource_bindings(team_id,resource_kind,resource_id,owner_account) VALUES($1,'machine',$2,$3) ON CONFLICT DO NOTHING`, f.team, f.machine, f.owner)
	f.exec(`INSERT INTO paperboat.machine_port_names(id,scope,owner_team_id,name,machine_id,created_by,kind,target,address) VALUES($1,'machine',$5,'nas',$3,$4,'host','192.168.1.10','127.100.128.1'),($2,'machine',$5,'office',$3,$4,'subnet','10.1.0.0/24',NULL)`, f.nas, f.network, f.machine, f.owner, f.team)
	f.exec(`INSERT INTO paperboat.machine_exit_offers(machine_id,team_id) VALUES($1,$2)`, f.machine, f.team)
	// What the relays and the computers' configuration are fenced by, one row for each login and the machine.
	f.exec(`INSERT INTO paperboat.peer_endpoint_certificates(fingerprint,user_id,endpoint_id,role,generation,serial,certificate,quic_public_key,issued_at,expires_at,key_id,signer_public_key)
 SELECT sha256(convert_to('q'||e,'UTF8')),u,e,r,1,1,decode(repeat('00',200),'hex'),sha256(convert_to('k'||e,'UTF8')),now()-interval '1 minute',now()+interval '1 day','key',sha256(convert_to('s'||e,'UTF8'))
 FROM (SELECT u,u AS e,'cli' AS r FROM unnest($1::text[]) u UNION ALL SELECT $2,$3,'machine') v`, accounts, f.owner, f.machine)
	f.exec(`INSERT INTO paperboat.peer_network_identities(user_id,endpoint_id,role,machine_id,endpoint_generation,machine_generation,key_generation,wireguard_public_key,quic_certificate_fingerprint,virtual_address,created_at,updated_at)
 SELECT u,e,r,m,1,CASE WHEN m IS NULL THEN 0 ELSE 1 END,1,sha256(convert_to(e,'UTF8')),sha256(convert_to('q'||e,'UTF8')),('fd7a:115c:a1e0::'::inet+nextval('paperboat.peer_network_virtual_address_seq')),now(),now()
 FROM (SELECT u,u AS e,'cli' AS r,NULL::text AS m FROM unnest($1::text[]) u UNION ALL SELECT $2,$3,'machine',$3) v`, accounts, f.owner, f.machine)
	t.Cleanup(func() {
		c, done := context.WithTimeout(context.Background(), 20*time.Second)
		defer done()
		for _, q := range []string{`DELETE FROM paperboat.native_usage_authorities WHERE machine_id=ANY($1)`, `DELETE FROM paperboat.user_machine_access_sessions WHERE user_machine_id=ANY($1)`,
			`DELETE FROM paperboat.team_resource_bindings WHERE resource_id=ANY($1)`, `DELETE FROM paperboat.machine_port_names WHERE machine_id=ANY($1)`,
			`DELETE FROM paperboat.machine_service_snapshots WHERE machine_id=ANY($1)`, `DELETE FROM paperboat.user_machines WHERE id=ANY($1)`} {
			_, _ = store.SQL().ExecContext(c, q, machines)
		}
		_, _ = store.SQL().ExecContext(c, `DELETE FROM paperboat.teams WHERE team_id=$1`, f.team)
		_, _ = store.SQL().ExecContext(c, `DELETE FROM paperboat.cli_client_sessions WHERE user_id=ANY($1)`, accounts)
		_, _ = store.SQL().ExecContext(c, `DELETE FROM paperboat.users WHERE id=ANY($1)`, accounts)
	})
	return f
}

func (f *savedTeam) exec(q string, args ...any) {
	f.t.Helper()
	if _, err := f.store.SQL().ExecContext(f.ctx, q, args...); err != nil {
		f.t.Fatalf("%v\n%s", err, q)
	}
}

func (f *savedTeam) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

// allow is a rule that lets src use private access on target.
func allow(src, target string) string {
	return `{"src": ["` + src + `"], "dst": ["` + target + `"], "allow": ["private_access"]}`
}

func user(account string) string { return "user:" + account + "@example.test" }

// save returns a function that saves a policy of these rules, confirmed.
func (f *savedTeam) save(rules ...string) func() {
	return func() {
		f.t.Helper()
		f.saves++
		current, err := f.service.Policy(f.ctx, f.owner, f.team, 0)
		f.must(err)
		request := teams.PolicySaveRequest{ExpectedVersion: current.Version,
			Policy: fmt.Sprintf(`{"allow_private_access": true, "tags": {"tag:save-%d": []}, "rules": [%s]}`, f.saves, strings.Join(rules, ","))}
		_, err = f.service.SavePolicy(f.ctx, f.owner, f.team, request)
		var unconfirmed *teams.PolicyUnconfirmedError
		if errors.As(err, &unconfirmed) {
			request.Confirm = unconfirmed.Confirm
			_, err = f.service.SavePolicy(f.ctx, f.owner, f.team, request)
		}
		f.must(err)
	}
}

// The machine's own port and its exit node as the service of open.
const ownPort, exitNode = "port", "exit"

// open gives account's session to address through service: a published one's id, ownPort or exitNode.
func (f *savedTeam) open(account, service, address string) (string, error) {
	_, port, _ := net.SplitHostPort(address)
	in := Request{AccountID: account, UserID: account, CLIClientSessionID: account, OperationID: "ps-" + account,
		ResourceKind: "machine_lan_service", ResourceID: f.machine, RouteID: "tcp:" + port, Protocol: "tcp", ServiceID: service, TargetAddress: address}
	switch service {
	case ownPort:
		in.ResourceKind, in.ServiceID, in.TargetAddress = "machine_service", "", ""
	case exitNode:
		in.ResourceKind, in.ServiceID, in.Workspace = "machine_exit", "", f.team
	}
	target, err := f.resolver.ResolveNativePrivate(f.ctx, in)
	return target.AccessSessionID, err
}

// generations are an endpoint's: config moves when it must read its configuration again, relay when the relays drop what it holds.
type generations struct{ config, relay int64 }

func (f *savedTeam) read(endpoint string) (g generations) {
	f.t.Helper()
	f.must(f.store.SQL().QueryRowContext(f.ctx, `SELECT config_generation,relay_revocation_generation FROM paperboat.peer_network_identities WHERE endpoint_id=$1`, endpoint).Scan(&g.config, &g.relay))
	return g
}

// ended is a session's state and why it ended.
func (f *savedTeam) ended(session string) (state, reason string) {
	f.t.Helper()
	f.must(f.store.SQL().QueryRowContext(f.ctx, `SELECT state,coalesce(revocation_reason,'') FROM paperboat.user_machine_access_sessions WHERE id=$1`, session).Scan(&state, &reason))
	return state, reason
}
