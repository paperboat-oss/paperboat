package browseraccess

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/db"
	"github.com/paperboat-oss/paperboat/server/internal/machineservices"
)

// A kept machine joins with another key. Its automatic port addresses open again, as new ones, for whoever may reach the machine
// now. A saved one refuses until it is saved again; one that somebody removed stays removed.
func TestPortAddressesOfAReinstalledMachineOpenAgainPostgres(t *testing.T) {
	dsn := os.Getenv("PAPERBOAT_TEST_DATABASE_DSN")
	if dsn == "" {
		t.Skip("requires isolated PostgreSQL")
	}
	if err := db.ValidateIsolatedTestDSN(dsn, os.Getenv("PAPERBOAT_DATABASE_DSN")); err != nil {
		t.Fatal(err)
	}
	store, err := db.Open(config.Database{Driver: "postgres", DSN: dsn})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	if err := db.Migrate(ctx, store); err != nil {
		t.Fatal(err)
	}
	x := fmt.Sprint(time.Now().UnixNano())
	owner, stranger, machine := "re-owner-"+x, "re-other-"+x, "re-machine-"+x
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := store.SQL().ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO paperboat.users(id,workos_subject,primary_email,status) VALUES($1,$1,$1||'@example.test','active'),($2,$2,$2||'@example.test','active')`, owner, stranger)
	exec(`INSERT INTO paperboat.user_machines(id,user_id,environment_id,alias,platform,architecture,workspace_root,state,seat_state,online,installation_generation) VALUES($1,$2,'env-'||$1,'office','linux','amd64','/workspace','offline','occupied',false,1)`, machine, owner)
	exec(`UPDATE paperboat.user_machines SET seat_state='occupied' WHERE id=$1`, machine)
	reserve := func(port int) (host string) {
		t.Helper()
		tx, err := store.SQL().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if host, err = machineservices.ReserveBrowserHostname(ctx, tx, machine, port, "tunnel.example.test"); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return host
	}
	open := func(actor, host string) (out authority, err error) {
		err = store.InTx(ctx, func(ctx context.Context, tx *db.Tx) error {
			out, err = resolveAuthority(ctx, tx, host, actor, time.Now().UTC(), "tunnel.example.test")
			return err
		})
		return out, err
	}
	count := func(where string, args ...any) (n int) {
		t.Helper()
		if err := store.SQL().QueryRowContext(ctx, `SELECT count(*) FROM paperboat.lazy_access_policies WHERE `+where, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	hosts, before := map[string]string{"automatic": reserve(3000), "saved": reserve(3001), "removed": reserve(3002)}, map[string]authority{}
	for name, host := range hosts {
		if before[name], err = open(owner, host); err != nil {
			t.Fatalf("%s before: %v", name, err)
		}
	}
	exec(`UPDATE paperboat.lazy_access_policies SET authorization_source='explicit' WHERE id=$1`, before["saved"].id)
	exec(`UPDATE paperboat.lazy_access_policies SET deleted_at=now() WHERE id=$1`, before["removed"].id)
	exec(`UPDATE paperboat.user_machines SET alias='office-2',installation_generation=installation_generation WHERE id=$1`, machine)
	if count(`machine_id=$1 AND deleted_at IS NULL`, machine) != 2 {
		t.Fatal("an update that changes no installation ended a port address")
	}
	for range 2 { // and once more
		exec(`UPDATE paperboat.user_machines SET installation_generation=installation_generation+1 WHERE id=$1`, machine)
		if n := count(`machine_id=$1 AND authorization_source='machine_service' AND deleted_at IS NULL`, machine); n != 0 {
			t.Errorf("%d automatic port addresses of the old installation stand in the way", n)
		}
		after, err := open(owner, hosts["automatic"])
		if err != nil || after.id == before["automatic"].id || after.machine != machine {
			t.Errorf("the automatic one opened again = %+v, %v", after, err)
		}
		before["automatic"] = after
		for _, refused := range []struct{ actor, name string }{{stranger, "automatic"}, {owner, "saved"}, {owner, "removed"}} {
			if _, err := open(refused.actor, hosts[refused.name]); err != ErrNotAuthorized {
				t.Errorf("%s opens the %s one: %v", refused.actor, refused.name, err)
			}
		}
	}
}
