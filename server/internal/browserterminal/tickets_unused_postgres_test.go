package browserterminal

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

// A tab whose edge does not answer fills its sign-in's tickets. Another terminal's tab takes the place of the oldest one
// that went unused; one just issued, a used one and another sign-in's keep theirs, and there are never more than the limit.
func TestUnusedTicketsGiveWayToAnotherTerminalPostgres(t *testing.T) {
	dsn := os.Getenv("PAPERBOAT_TEST_DATABASE_DSN")
	if dsn == "" {
		t.Skip("set PAPERBOAT_TEST_DATABASE_DSN")
	}
	if err := db.ValidateIsolatedTestDSN(dsn, os.Getenv("PAPERBOAT_DATABASE_DSN")); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	store, err := db.Open(config.Database{Driver: "postgres", DSN: dsn})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := db.Migrate(ctx, store); err != nil {
		t.Fatal(err)
	}
	x := fmt.Sprint(time.Now().UnixNano())
	user, session, other, machine, stuck, live := "usr_btu_"+x, "ses_btu_"+x, "ses_btu2_"+x, "mch_btu_"+x, "term_btu_a_"+x, "term_btu_b_"+x
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := store.SQL().ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO users (id,workos_subject,primary_email,status) VALUES ($1,$1,$1||'@example.test','active')`, user)
	defer store.SQL().ExecContext(ctx, `DELETE FROM users WHERE id=$1`, user)
	for _, id := range []string{session, other} {
		exec(`INSERT INTO sessions (id,user_id,session_hash,csrf_hash,expires_at) VALUES ($1,$2,$1||'_s',$1||'_c',now()+interval '1 hour')`, id, user)
	}
	exec(`INSERT INTO user_machines (id,user_id,environment_id,alias,platform,architecture,workspace_root,state,seat_state) VALUES ($1,$2,$1,'btu','linux','amd64','/w','offline','released')`, machine, user)
	for _, id := range []string{stuck, live} {
		exec(`INSERT INTO user_machine_terminal_sessions (id,user_machine_id,name,owner_account) VALUES ($1,$2,$1,$3)`, id, machine, user)
	}
	tickets := TicketStore{DB: store}
	const origin = "https://dashboard.example.test"
	issue := func(session, terminal string) (Ticket, error) {
		return tickets.Issue(ctx, Ticket{UserID: user, BrowserSessionID: session, TerminalSessionID: terminal, Origin: origin, Role: "owner", PolicyGeneration: 1, BrowserPublicKeySHA256: testBrowserKeyDigest})
	}
	must := func(session, terminal string) Ticket {
		t.Helper()
		out, err := issue(session, terminal)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	// age makes a ticket older by seconds; its lifetime stays.
	age := func(ticket Ticket, seconds int) {
		t.Helper()
		hash, _ := ticketHash(ticket.Value)
		exec(`UPDATE browser_terminal_tickets SET created_at=created_at-make_interval(secs=>$2) WHERE token_hash=$1`, hash[:], seconds)
	}
	used, elsewhere := must(session, stuck), must(other, stuck)
	if _, err := tickets.ConsumeEdge(ctx, used.Value, origin, "attachment_btu_"+x); err != nil {
		t.Fatal(err)
	}
	age(used, 20)
	age(elsewhere, 20)
	var unused []Ticket
	for range maxPendingTickets {
		unused = append(unused, must(session, stuck))
	}
	var pending TooManyPendingTicketsError
	if _, err := issue(session, live); !errors.As(err, &pending) || pending.RetryAfter > ticketUnusedFor {
		t.Fatalf("a ticket past the limit while all are fresh: %v, want a refusal of at most %s", err, ticketUnusedFor)
	}
	age(unused[3], 10)
	age(unused[5], 8)
	got := must(session, live)
	if _, err := tickets.Consume(ctx, unused[3].Value, origin, stuck); !errors.Is(err, ErrTicketInvalid) {
		t.Fatalf("the replaced ticket: %v, want it refused", err)
	}
	var count int
	if err := store.SQL().QueryRowContext(ctx, `SELECT count(*) FROM browser_terminal_tickets WHERE browser_session_id=$1 AND consumed_at IS NULL`, session).Scan(&count); err != nil || count != maxPendingTickets {
		t.Fatalf("%d unused tickets, %v; want the limit %d", count, err, maxPendingTickets)
	}
	if _, err := tickets.ResumeEdge(ctx, used.Value, origin, "attachment_btu_"+x); err != nil {
		t.Fatalf("the used ticket: %v", err)
	}
	if _, err := tickets.Consume(ctx, elsewhere.Value, origin, stuck); err != nil {
		t.Fatalf("the other sign-in's ticket: %v", err)
	}
	if _, err := tickets.Consume(ctx, got.Value, origin, stuck); !errors.Is(err, ErrTicketInvalid) {
		t.Fatalf("the new ticket opened another terminal: %v", err)
	}
	if _, err := tickets.Consume(ctx, got.Value, origin, live); err != nil {
		t.Fatalf("the new ticket: %v", err)
	}
	if _, err := tickets.Consume(ctx, unused[5].Value, origin, stuck); err != nil {
		t.Fatalf("a ticket that kept its place: %v", err)
	}
}
