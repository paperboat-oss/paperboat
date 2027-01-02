package agenttokens

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/paperboat-oss/paperboat/server/internal/audit"
	"github.com/paperboat-oss/paperboat/server/internal/config"
	"github.com/paperboat-oss/paperboat/server/internal/db"
	"github.com/paperboat-oss/paperboat/server/internal/mcpauth"
)

type refreshFixture struct {
	*testing.T
	store        *db.DB
	s            *Service
	user, client string
}

func newRefreshFixture(t *testing.T) *refreshFixture {
	t.Helper()
	dsn := os.Getenv("PAPERBOAT_TEST_DATABASE_DSN")
	if dsn == "" {
		t.Skip("requires isolated remote PostgreSQL")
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
	f := &refreshFixture{T: t, store: store, user: "user_" + uuid.NewString(), s: &Service{DB: store, Issuer: "https://api.example.test",
		ConsoleOrigin: "https://console.example.test", Resource: "https://api.example.test/v1/mcp", Key: []byte("test-key")}}
	f.exec(`INSERT INTO paperboat.users(id,workos_subject,primary_email,email_verified,display_name,status) VALUES($1,$1,$1||'@example.test',true,'Agent test','active')`, f.user)
	f.client = f.register()
	return f
}

func (f *refreshFixture) exec(query string, args ...any) {
	f.Helper()
	if _, err := f.store.Pool().Exec(f.Context(), query, args...); err != nil {
		f.Fatal(err)
	}
}

func (f *refreshFixture) count(query string, args ...any) (n int) {
	f.Helper()
	if err := f.store.Pool().QueryRow(f.Context(), query, args...).Scan(&n); err != nil {
		f.Fatal(err)
	}
	return n
}

const agentAddress = "http://127.0.0.1/cb"

func (f *refreshFixture) register() string {
	f.Helper()
	client, err := f.s.Register(f.Context(), "An agent", []string{agentAddress})
	if err != nil {
		f.Fatal(err)
	}
	return client
}

// connect signs the agent in and returns its first tokens and what they say.
func (f *refreshFixture) connect() (Tokens, mcpauth.Claims) {
	f.Helper()
	verifier := strings.Repeat("v", 43)
	sum := sha256.Sum256([]byte(verifier))
	page, err := f.s.Authorize(f.Context(), Ask{ClientID: f.client, RedirectURI: agentAddress, ResponseType: "code", Challenge: base64.RawURLEncoding.EncodeToString(sum[:]), ChallengeMethod: "S256"})
	if err != nil {
		f.Fatal(err)
	}
	u, _ := url.Parse(page)
	answer, err := f.s.Decide(f.Context(), u.Query().Get("request"), f.user, true, nil)
	if err != nil {
		f.Fatal(err)
	}
	u, _ = url.Parse(answer)
	out, err := f.s.Exchange(f.Context(), f.client, u.Query().Get("code"), agentAddress, verifier)
	if err != nil {
		f.Fatal(err)
	}
	claims, err := f.s.Verify(f.Context(), out.AccessToken)
	if err != nil {
		f.Fatal(err)
	}
	return out, claims
}

func (f *refreshFixture) refresh(what string, token string) Tokens {
	f.Helper()
	out, err := f.s.Refresh(f.Context(), f.client, token)
	if err != nil {
		f.Fatalf("%s: %v", what, err)
	}
	if _, err = f.s.Verify(f.Context(), out.AccessToken); err != nil {
		f.Fatalf("%s: its access token: %v", what, err)
	}
	return out
}

// later makes every replacement of the sign-in d older.
func (f *refreshFixture) later(consent string, d time.Duration) {
	f.Helper()
	f.exec(`UPDATE paperboat.agent_tokens SET used_at=used_at-make_interval(secs=>$2) WHERE consent_id=$1 AND used_at IS NOT NULL`, consent, d.Seconds())
}

// ended: the token is refused and nothing of the sign-in is left.
func (f *refreshFixture) ended(client, token, consent string) {
	f.Helper()
	var known *Error
	if _, err := f.s.Refresh(f.Context(), client, token); !errors.As(err, &known) || known.Code != "invalid_grant" {
		f.Errorf("refresh = %v, want invalid_grant", err)
	}
	if n := f.count(`SELECT count(*) FROM paperboat.agent_tokens WHERE consent_id=$1`, consent); n != 0 {
		f.Errorf("%d tokens of the sign-in are left", n)
	}
}

// An agent whose answer got lost sends the same refresh token again and gets the same next one. Nothing of the burst
// replaces a token twice, so there is one line of refresh tokens and never a second.
func TestARefreshWhoseAnswerGotLostIsAnsweredAgain(t *testing.T) {
	f := newRefreshFixture(t)
	first, claims := f.connect()
	lost := f.refresh("first refresh", first.RefreshToken)
	again := f.refresh("the same token again", first.RefreshToken)
	if again.RefreshToken != lost.RefreshToken || again.RefreshToken == first.RefreshToken {
		t.Fatal("the second answer has another refresh token than the lost one")
	}
	if _, err := f.s.Verify(t.Context(), lost.AccessToken); err != nil {
		t.Fatalf("the access token of the first answer: %v", err)
	}
	if burst := f.refresh("the new token within the burst", lost.RefreshToken); burst.RefreshToken != lost.RefreshToken {
		t.Fatal("a burst replaced the new token too")
	}
	f.refresh("the old token once more", first.RefreshToken)
	if n := f.count(`SELECT count(*) FROM paperboat.agent_tokens WHERE consent_id=$1 AND kind='refresh' AND used_at IS NULL`, claims.ConsentID); n != 1 {
		t.Fatalf("%d refresh tokens can still be used, want 1", n)
	}
	f.later(claims.ConsentID, 31*time.Second)
	if next := f.refresh("the new token later", lost.RefreshToken); next.RefreshToken == lost.RefreshToken {
		t.Fatal("after the burst the token is not replaced any more")
	}
}

// Whatever else comes a second time ends the connection, as a stolen copy does.
func TestOnlyTheTokenReplacedLastIsAnsweredAgain(t *testing.T) {
	f := newRefreshFixture(t)
	t.Run("later than 30 seconds", func(t *testing.T) {
		f := *f
		f.T = t
		first, claims := f.connect()
		f.refresh("refresh", first.RefreshToken)
		f.later(claims.ConsentID, 31*time.Second)
		f.ended(f.client, first.RefreshToken, claims.ConsentID)
	})
	t.Run("from another agent", func(t *testing.T) {
		f := *f
		f.T = t
		first, claims := f.connect()
		f.refresh("refresh", first.RefreshToken)
		f.ended(f.register(), first.RefreshToken, claims.ConsentID)
	})
	t.Run("replaced before the last", func(t *testing.T) {
		f := *f
		f.T = t
		first, claims := f.connect()
		second := f.refresh("refresh", first.RefreshToken)
		f.later(claims.ConsentID, 31*time.Second)
		f.refresh("second refresh", second.RefreshToken)
		f.exec(`UPDATE paperboat.agent_tokens SET used_at=now() WHERE consent_id=$1 AND used_at IS NOT NULL`, claims.ConsentID)
		f.ended(f.client, first.RefreshToken, claims.ConsentID)
	})
	t.Run("signed out", func(t *testing.T) {
		f := *f
		f.T = t
		first, claims := f.connect()
		second := f.refresh("refresh", first.RefreshToken)
		if err := f.s.Revoke(t.Context(), second.AccessToken); err != nil {
			t.Fatal(err)
		}
		f.ended(f.client, first.RefreshToken, claims.ConsentID)
	})
	t.Run("disconnected by its person", func(t *testing.T) {
		f := *f
		f.T = t
		first, claims := f.connect()
		f.refresh("refresh", first.RefreshToken)
		agents := &mcpauth.Authorizer{DB: f.store, Audit: audit.NewWriter(f.store), Revoker: f.s, MaxAge: time.Hour}
		if _, err := agents.Grant(t.Context(), claims, ""); err != nil {
			t.Fatal(err)
		}
		// The consent has ended and its tokens are not deleted yet.
		f.exec(`UPDATE paperboat.mcp_authorizations SET revoked_at=now() WHERE consent_id=$1`, claims.ConsentID)
		f.ended(f.client, first.RefreshToken, claims.ConsentID)
	})
}

// held holds the token's row until n others wait for it, one behind the other, and then lets them go.
func (f *refreshFixture) held(token string, start ...func()) {
	f.Helper()
	ctx, cancel := context.WithTimeout(f.Context(), 30*time.Second)
	defer cancel()
	tx, err := f.store.Pool().Begin(ctx)
	if err != nil {
		f.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var holder int32
	hash := sha256.Sum256([]byte(token))
	if err = tx.QueryRow(ctx, `SELECT pg_backend_pid() FROM paperboat.agent_tokens WHERE token_hash=$1 FOR UPDATE`, hash[:]).Scan(&holder); err != nil {
		f.Fatal(err)
	}
	for i, run := range start {
		go run()
		for f.count(`WITH waits AS (SELECT pid,pg_blocking_pids(pid) AS behind FROM pg_stat_activity WHERE wait_event_type='Lock'),
 first AS (SELECT pid FROM waits WHERE $1=ANY(behind))
 SELECT count(*) FROM waits WHERE $1=ANY(behind) OR behind && ARRAY(SELECT pid FROM first)`, holder) <= i {
			if ctx.Err() != nil {
				f.Fatalf("number %d never waited for the token", i+1)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		f.Fatal(err)
	}
}

// Two processes of one agent refresh at the same moment: both stay connected, with the same next token.
func TestTwoRefreshesAtOnceGetTheSameToken(t *testing.T) {
	f := newRefreshFixture(t)
	first, claims := f.connect()
	type result struct {
		out Tokens
		err error
	}
	results := make(chan result, 2)
	refresh := func() {
		out, err := f.s.Refresh(t.Context(), f.client, first.RefreshToken)
		results <- result{out, err}
	}
	f.held(first.RefreshToken, refresh, refresh)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.out.RefreshToken != b.out.RefreshToken {
		t.Fatalf("errors %v and %v, the same token: %v", a.err, b.err, a.out.RefreshToken == b.out.RefreshToken)
	}
	for _, r := range []result{a, b} {
		if _, err := f.s.Verify(t.Context(), r.out.AccessToken); err != nil {
			t.Fatal(err)
		}
	}
	if n := f.count(`SELECT count(*) FROM paperboat.agent_tokens WHERE consent_id=$1 AND kind='refresh'`, claims.ConsentID); n != 2 {
		t.Fatalf("%d refresh tokens, want the old and the new one", n)
	}
}

// A person disconnects the agent while it refreshes: no token outlives that.
func TestARefreshDuringADisconnectLeavesNoToken(t *testing.T) {
	f := newRefreshFixture(t)
	first, claims := f.connect()
	done := make(chan error, 2)
	f.held(first.RefreshToken, func() {
		_, _ = f.s.Refresh(t.Context(), f.client, first.RefreshToken) // may win or lose
		done <- nil
	}, func() { done <- f.s.RevokeAuthorizedApplication(t.Context(), f.user, f.client) })
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	f.ended(f.client, first.RefreshToken, claims.ConsentID)
}
