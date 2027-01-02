//go:build !js

package browserterminal

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/cli/internal/api"
	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/pty"
	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/session"
	"github.com/paperboat-oss/paperboat/cli/internal/tunnel"
)

// typist types into a shared terminal of a real machine over an edge whose connection the test can spoil.
type typist struct {
	t        *testing.T
	ctx      context.Context
	m        *drainMachine
	edge     *wireEdge
	person   *Joiner
	role     string
	scope    string
	terminal *Terminal
	seen     *pbReader
}

func newTypist(t *testing.T) *typist {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	p := &typist{t: t, ctx: ctx, m: newDrainMachine(t, ctx, t.TempDir(), drainEdge{}), role: "interactive", scope: "terminal:control"}
	arguments := []string{"-c", `while read -r line; do eval "$line"; done`}
	if runtime.GOOS == "windows" {
		arguments = []string{"/d", "/q"}
	}
	var err error
	p.m.created, err = p.m.sessions.Create(ctx, session.CreateRequest{ID: "typed", Name: "typed", Command: pty.Command{Path: p.m.shell, Args: arguments, CWD: p.m.root, Env: p.m.environment, Dimensions: pty.Dimensions{Columns: 80, Rows: 24}}})
	if err != nil {
		t.Fatal(err)
	}
	p.edge = newWireEdge(t, ctx, p.m, p.m.terminalID)
	p.person = p.edge.joiner(t, p.m, &p.role, func() string { return p.scope })
	p.dial()
	return p
}

func (p *typist) dial() {
	p.t.Helper()
	terminal, err := p.person.Dial(p.ctx)
	if err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { _ = terminal.Close() })
	p.terminal, p.seen = terminal, readPB(terminal)
}

// say types a command whose output is "said-" and the word; what is typed does not read like it.
func (p *typist) say(word string) {
	p.t.Helper()
	quiet := `\`
	if runtime.GOOS == "windows" {
		quiet = "^"
	}
	if _, err := p.terminal.Write([]byte("echo said-" + quiet + word + "\r")); err != nil {
		p.t.Fatal(err)
	}
}

func (p *typist) shows(text string) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(p.ctx, 15*time.Second)
	defer cancel()
	p.seen.wait(p.t, ctx, text)
}

func (p *typist) again() {
	p.t.Helper()
	p.edge.hangUp()
	if _, err := p.terminal.Wait(); !errors.Is(err, tunnel.ErrTransportLost) {
		p.t.Fatalf("a lost connection ended with %v", err)
	}
	p.edge.deaf.Store(false)
	p.edge.mute.Store(false)
	p.dial()
}

// Typing that was under way when its connection was lost goes again on the next one, and the program gets it once and
// in order, whether the typing itself or only the machine's answer was lost.
func TestTypingOfALostConnectionArrivesOnce(t *testing.T) {
	p := newTypist(t)
	p.say("first")
	p.shows("said-first")

	p.edge.deaf.Store(true)
	p.say("lost")
	p.say("next")
	time.Sleep(200 * time.Millisecond) // it left
	p.again()
	p.shows("said-next")

	p.edge.mute.Store(true)
	p.say("unanswered")
	p.shows("said-unanswered") // the program had it; the output has a way of its own
	p.again()

	p.edge.deaf.Store(true)
	p.say("away")
	p.edge.hangUp()
	if _, err := p.terminal.Wait(); !errors.Is(err, tunnel.ErrTransportLost) {
		t.Fatalf("a lost connection ended with %v", err)
	}
	p.edge.deaf.Store(false)
	ticket := p.person.Ticket
	p.person.Ticket = func(context.Context, string) (api.TerminalTicket, error) {
		return api.TerminalTicket{}, errors.New("the server is away")
	}
	if _, err := p.person.Dial(p.ctx); err == nil {
		t.Fatal("a terminal without a ticket")
	}
	p.person.Ticket = ticket
	p.say("waiting") // into the connection that is over
	p.dial()
	p.say("last")
	p.shows("said-last")

	all := p.seen.all.String()
	screen := all[strings.LastIndex(all, "\x1bc")+1:]
	at := -1
	for _, word := range []string{"first", "lost", "next", "unanswered", "away", "waiting", "last"} {
		if n := strings.Count(screen, "said-"+word); n != 1 {
			t.Errorf("the program got %q %d times", word, n)
		}
		if next := strings.Index(screen, "said-"+word); next < at {
			t.Errorf("%q came out of order", word)
		} else {
			at = next
		}
	}
	if strings.Contains(screen, "What you typed") {
		t.Errorf("typing that arrived is called lost")
	}
	if t.Failed() {
		t.Logf("screen: %q", screen)
	}
}

// Typing the machine refuses is no typing that arrived: its person is told, and it never goes again.
func TestRefusedTypingIsSaid(t *testing.T) {
	p := newTypist(t)
	p.scope = "terminal:view" // the machine knows already that they only watch
	p.again()
	p.say("refused")
	p.shows("What you typed last was not taken.")
	p.role = "viewer"
	p.again()
	p.shows("What you typed last was not taken.")
	p.role, p.scope = "interactive", "terminal:control"
	p.again()
	p.say("after")
	p.shows("said-after")
	if all := p.seen.all.String(); strings.Contains(all, "said-refused") {
		t.Fatalf("refused typing went again: %q", all)
	}
}
