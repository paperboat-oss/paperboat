package lazyaccess

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/db"
)

// A machine joined with another key. Its saved port address is no longer listed, so a person allows the port as if it were new:
// one step, and the address is the same.
func TestAPortOfAReinstalledMachineIsAllowedAgainInOneStepPostgres(t *testing.T) {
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
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	if err = db.Migrate(ctx, store); err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := store.SQL().ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	x := fmt.Sprint(time.Now().UnixNano())
	owner, machine := "lap_re_owner_"+x, "lap_re_machine_"+x
	exec(`INSERT INTO paperboat.users(id,workos_subject,primary_email,status) VALUES($1,$1,$1||'@example.test','active')`, owner)
	exec(`INSERT INTO paperboat.user_machines(id,user_id,environment_id,platform,architecture,workspace_root,state,seat_state,installation_generation) VALUES($1,$2,'env_'||$1,'linux','amd64','/workspace','online','occupied',1)`, machine, owner)
	t.Cleanup(func() {
		exec(`DELETE FROM paperboat.lazy_access_policies WHERE machine_id=$1`, machine)
		exec(`DELETE FROM paperboat.user_machines WHERE id=$1`, machine)
	})
	svc, err := NewService(store, "tunnel.example.test")
	if err != nil {
		t.Fatal(err)
	}
	in := UpsertRequest{MachineID: machine, Target: Target{Scheme: "http", Address: "127.0.0.1:3210"}, AccessMode: "private", ExpiresAt: time.Now().Add(time.Hour)}
	before, err := svc.Upsert(ctx, owner, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Upsert(ctx, owner, in); !errors.Is(err, ErrConflict) {
		t.Fatalf("a port that is allowed already: %v", err)
	}
	exec(`UPDATE paperboat.user_machines SET installation_generation=2 WHERE id=$1`, machine)
	if listed, err := svc.List(ctx, owner); err != nil || len(listed) != 0 {
		t.Fatalf("listed after the new installation: %+v, %v", listed, err)
	}
	again, err := svc.Upsert(ctx, owner, in)
	if err != nil || again.ID == before.ID || again.Hostname != before.Hostname || again.InstallationGeneration != 2 {
		t.Fatalf("allowed again = %+v, %v", again, err)
	}
	in.ID, in.ExpectedGeneration = before.ID, before.Generation
	if _, err = svc.Upsert(ctx, owner, in); !errors.Is(err, ErrConflict) {
		t.Errorf("the replaced one is saved under its id: %v", err)
	}
	if listed, err := svc.List(ctx, owner); err != nil || len(listed) != 1 || listed[0].ID != again.ID {
		t.Errorf("listed = %+v, %v", listed, err)
	}
}
