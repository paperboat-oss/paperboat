package browserterminal

import (
	"fmt"
	"net/url"
	"testing"
)

func TestGatewayAttachmentBoundAndRelease(t *testing.T) {
	gateway := Gateway{MaxPerSession: func() int { return 8 }}
	for i := 0; i < 8; i++ {
		if !gateway.acquire("browser_session_1") {
			t.Fatalf("attachment %d rejected before limit", i)
		}
	}
	if gateway.acquire("browser_session_1") {
		t.Fatal("ninth attachment exceeded per-session limit")
	}
	if !gateway.acquire("browser_session_2") {
		t.Fatal("another browser session was blocked by per-session limit")
	}
	gateway.release("browser_session_1")
	if !gateway.acquire("browser_session_1") {
		t.Fatal("detached attachment did not release capacity")
	}
}

// A Pro account holds 100 browser terminals through one console login, and logins of other accounts do not
// share a server-wide ceiling (it was 8 per login and 256 in all, far under the plan limits).
func TestGatewayAdmitsAPlanFullOfAttachmentsAcrossManyLogins(t *testing.T) {
	gateway := Gateway{MaxPerSession: func() int { return 1000 }}
	for login := 0; login < 5; login++ {
		for i := 0; i < 100; i++ {
			if !gateway.acquire(fmt.Sprintf("browser_session_%d", login)) {
				t.Fatalf("login %d attachment %d rejected under a limit of 1000 per login", login, i)
			}
		}
	}
	for i := 100; i < 1000; i++ {
		gateway.acquire("browser_session_0")
	}
	if gateway.acquire("browser_session_0") {
		t.Fatal("the 1001st attachment of one login exceeded MaxPerSession")
	}
}

// Access stands through an invitation, and ends for good with a suspension of its team, each time anew.
func TestAccessFromBeforeASuspensionStaysEnded(t *testing.T) {
	host := &url.URL{Scheme: "wss", Host: "machine.runtime.example.test", Path: "/v1/browser-terminal"}
	at := func(number, suspended int64) Decision {
		return Decision{UserID: "account", OwnerAccountID: "owner", WorkspaceID: "team", TerminalSessionID: "terminal", MachineID: "machine", EnvironmentID: "environment",
			HostWSSURL: host.String(), Role: "viewer", PolicyGeneration: 1, TeamGeneration: number, SuspendedGeneration: suspended}
	}
	for _, c := range []struct {
		name           string
		opened         int64 // the team's number when the access was given
		suspended, now int64
		stands         bool
	}{
		{"never suspended", 1, 0, 1, true},
		{"somebody was invited", 1, 0, 2, true},
		{"suspended and back", 1, 2, 3, false},
		{"opened after it", 3, 2, 3, true},
		{"opened after it, somebody was invited", 3, 2, 4, true},
		{"opened after it, suspended and back again", 3, 5, 6, false},
		{"not through a team", 0, 0, 0, true},
	} {
		now := at(c.now, c.suspended)
		if sameAccess(at(c.opened, 0), now) != c.stands {
			t.Errorf("%s: an open terminal stands: %v", c.name, !c.stands)
		}
		for who, ticket := range map[string]Ticket{"a browser": {BrowserSessionID: "sign-in"}, "pb": {CLISessionID: "sign-in"}} {
			ticket.UserID, ticket.TerminalSessionID, ticket.Role, ticket.PolicyGeneration, ticket.TeamGeneration = "account", "terminal", "viewer", 1, c.opened
			if matchesTicket(now, ticket, host) != c.stands {
				t.Errorf("%s: a ticket of %s stands: %v", c.name, who, !c.stands)
			}
		}
	}
}
