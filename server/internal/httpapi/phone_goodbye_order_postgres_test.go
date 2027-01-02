package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/db"
	"github.com/paperboat-oss/paperboat/server/internal/metering"
)

// A goodbye that was held up on its way arrives after the phone is back. It names the visit it ends, so it takes
// nothing from a later one, whether or not the server has written that one down yet.
func TestALateGoodbyeLeavesAPhoneThatIsBackOnlinePostgres(t *testing.T) {
	store, err := db.Open(config.Database{Driver: "postgres", DSN: postgresDSN(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	presence := metering.NewRuntimeRepository(store, 45*time.Second)
	f := newSendPrepareFixture(t, func(o *Options) {
		o.MeteringRepo, o.AccountEventWaiter = presence, &accountEventWaiterFake{}
	})
	email := "late-goodbye-" + f.suffix + "@invalid.test"
	bearer := authorizeCLI(t, f.router, loginCookies(t, f.router, "late_goodbye_"+f.suffix+":"+email+":Phone")).AccessToken
	user, phone := userIDByEmail(t, f.store, email), "machine_late_goodbye"
	f.exec(`UPDATE paperboat.cli_client_sessions SET device_type='app',os='android' WHERE user_id=$1`, user)
	f.exec(`INSERT INTO paperboat.phones(id,user_id,installation_hash,session_id,name,os,created_at) SELECT $1,user_id,id,id,'Pocket','android',now() FROM paperboat.cli_client_sessions WHERE user_id=$2`, phone, user)
	send := func(method, path, body string, visit int64) {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+bearer)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Paperboat-Phone-Visit", strconv.FormatInt(visit, 10))
		w := httptest.NewRecorder()
		f.router.ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			t.Fatalf("%s %s = %d %s", method, path, w.Code, w.Body.String())
		}
	}
	hello := func(visit int64) { t.Helper(); send("POST", AccountEventsPath, `{"topics":{"inventory":0}}`, visit) }
	goodbye := func(visit int64) {
		t.Helper()
		send("PUT", "/v1/apps/"+phone+"/device", `{"offline":true}`, visit)
	}
	waits := func() (held bool) {
		t.Helper()
		if err := presence.FlushPresence(f.ctx); err != nil {
			t.Fatal(err)
		}
		if err := f.store.SQL().QueryRowContext(f.ctx, `SELECT presence_server IS NOT NULL FROM paperboat.phones WHERE id=$1`, phone).Scan(&held); err != nil {
			t.Fatal(err)
		}
		return held
	}

	hello(100)
	if !waits() {
		t.Fatal("a phone that waits is not online")
	}
	hello(200)
	if !waits() {
		t.Fatal("a phone on its second visit is not online")
	}
	goodbye(100)
	if !waits() {
		t.Error("the goodbye of the first visit ended the second")
	}
	goodbye(200)
	if waits() {
		t.Error("the goodbye of this visit did not end it")
	}
	hello(300)
	goodbye(200) // before the third visit is written down
	if !waits() {
		t.Error("a late goodbye dropped a visit that was not written down yet")
	}
	goodbye(300)
	if waits() {
		t.Error("the goodbye of the last visit did not end it")
	}
}
