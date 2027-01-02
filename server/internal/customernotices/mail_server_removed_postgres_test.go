package customernotices

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/transactionalmail"
	"github.com/paperboat-oss/paperboat/server/internal/transactionalmail/mailtest"
)

// The mail server is removed while a notice is being sent: the operator hears so, the notice does not count as queued, and
// sending it again under the same key mails everybody once, also those whose waiting mail the removal dropped.
func TestANoticeWhoseMailServerIsRemovedIsNotSent(t *testing.T) {
	store := testDB(t)
	ctx := context.Background()
	s := New(store)
	s.ConfigureMail(config.TransactionalMail{})
	x := fmt.Sprint(time.Now().UnixNano())
	operator, user := "operator_"+uuid.NewString(), "nt_gone_"+x
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := store.SQL().ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO paperboat.operator_accounts(id,email,password_hash,status,role) VALUES($1,$1||'@test.invalid','x','active','admin')`, operator)
	exec(`INSERT INTO paperboat.users(id,workos_subject,primary_email,email_verified,status,role) VALUES($1,'wo_'||$1,$1||'@example.test',true,'active','user')`, user)
	t.Cleanup(mailtest.On(t, store))
	t.Cleanup(func() {
		exec(`DELETE FROM paperboat.transactional_mail_outbox WHERE mail_id LIKE 'notice:%:'||$1`, user)
		exec(`DELETE FROM paperboat.customer_notices WHERE created_by=$1`, operator)
	})
	breach := Input{Kind: "breach", AudienceKind: "user", AudienceValue: user, AwareAt: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), What: "w", Data: "d", Actions: "a", Contact: "privacy@example.test"}
	state := func(id string) (queued bool, mail string) {
		t.Helper()
		if err := store.SQL().QueryRowContext(ctx, `SELECT queued_at IS NOT NULL,coalesce((SELECT state FROM paperboat.transactional_mail_outbox WHERE mail_id='notice:'||n.id||':'||$2),'') FROM paperboat.customer_notices n WHERE id=$1`, id, user).Scan(&queued, &mail); err != nil {
			t.Fatal(err)
		}
		return queued, mail
	}

	// Removed after the check and before the first mail: with the notice's own row.
	function := "paperboat.test_mail_gone_" + x
	exec(`CREATE FUNCTION ` + function + `() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN DELETE FROM paperboat.installation_settings WHERE name='mail_server'; RETURN NULL; END $$`)
	t.Cleanup(func() { exec(`DROP FUNCTION IF EXISTS ` + function + ` CASCADE`) })
	exec(`CREATE TRIGGER test_mail_gone AFTER INSERT ON paperboat.customer_notices FOR EACH ROW EXECUTE FUNCTION ` + function + `()`)
	if out, err := s.Send(ctx, operator, "gone-"+x, breach); !errors.Is(err, ErrMailStopped) {
		t.Errorf("send while the mail server goes = %+v, %v; want ErrMailStopped", out, err)
	}
	exec(`DROP FUNCTION ` + function + ` CASCADE`)
	var id string
	if err := store.SQL().QueryRowContext(ctx, `SELECT id FROM paperboat.customer_notices WHERE created_by=$1`, operator).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if queued, mail := state(id); queued || mail != "" {
		t.Errorf("the notice nobody got: queued=%v mail=%q", queued, mail)
	}

	// Removed after its mail was queued, and set again.
	mailtest.On(t, store)
	if out, err := s.Send(ctx, operator, "gone-"+x, breach); err != nil || out.ID != id || out.Recipients != 1 {
		t.Fatalf("sent again = %+v, %v", out, err)
	}
	if err := (&transactionalmail.Service{DB: store}).RemoveServer(ctx, operator); err != nil {
		t.Fatal(err)
	}
	if _, mail := state(id); mail != "cancelled" {
		t.Fatalf("the waiting mail after the removal is %q", mail)
	}
	mailtest.On(t, store)
	if _, err := s.Send(ctx, operator, "gone-"+x, breach); err != nil {
		t.Fatal(err)
	}
	if queued, mail := state(id); !queued || mail != "queued" {
		t.Errorf("sent once more: queued=%v mail=%q", queued, mail)
	}
}
