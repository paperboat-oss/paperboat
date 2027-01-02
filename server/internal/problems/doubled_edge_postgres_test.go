package problems

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/db"
)

// An edge whose identity a second computer uses is a problem while that one asks for the node, and over soon after.
func TestAnEdgeThatRunsTwiceIsAProblemOnPostgres(t *testing.T) {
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
	t.Cleanup(func() { _ = store.Close() })
	if err = db.Migrate(t.Context(), store); err != nil {
		t.Fatal(err)
	}
	node, region := "doubled_"+uuid.NewString(), "region_"+uuid.NewString()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := store.Pool().Exec(context.Background(), query, args...); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		exec(`DELETE FROM paperboat.selfhost_installations WHERE node_id=$1`, node)
		exec(`DELETE FROM paperboat.control_tunnel_nodes WHERE id=$1`, node)
		exec(`DELETE FROM paperboat.operator_regions WHERE id=$1`, region)
	})
	exec(`INSERT INTO paperboat.operator_regions(id,display_name) VALUES($1,'Doubled')`, region)
	exec(`INSERT INTO paperboat.control_tunnel_nodes(id,edge_pool,protocol_version,process_epoch,state,ready,last_heartbeat_at,region,failure_domain,roles,transports,capacity_used,capacity_observed_at,registry_expires_at) VALUES($1,$1,'1.0','epoch','ready',true,now(),$2,'domain',ARRAY['edge'],ARRAY['http3','http2'],0,now(),now()+interval '1 hour')`, node, region)
	exec(`INSERT INTO paperboat.selfhost_installations(id,node_id,installation_public_key,runtime_hash,runtime_ciphertext,name,capability,scope_kind,scope_id,claim_id,claim_complete) VALUES($1,$1,decode(md5($1)||md5($1),'hex'),decode(md5($1)||md5($1),'hex'),'test','fixture','tunnel','global','global',$1,true)`, node)
	service := &Service{Store: store}
	found := func() bool {
		t.Helper()
		now := time.Now()
		nodes, err := service.nodes(t.Context(), now)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(Findings(World{Now: now, Nodes: nodes}), func(f Finding) bool { return f.Key == "doubled:edge:"+node && f.After > 0 })
	}
	if found() {
		t.Fatal("one edge alone is a problem")
	}
	exec(`UPDATE paperboat.control_tunnel_nodes SET replaced_asked_at=now() WHERE id=$1`, node)
	if !found() {
		t.Fatal("two computers with one identity are no problem")
	}
	exec(`UPDATE paperboat.control_tunnel_nodes SET replaced_asked_at=now()-interval '3 minutes' WHERE id=$1`, node)
	if found() {
		t.Fatal("the problem stays after the second one stopped")
	}
}
