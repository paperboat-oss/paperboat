package browserterminal

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/protocol"
)

// typingLink is one connection of kept to a machine that runs generation and had its input up to last.
type typingLink struct {
	*client
	t    *testing.T
	told []string
}

func linkTyping(t *testing.T, kept *typing, generation, last uint64) *typingLink {
	t.Helper()
	if name, err := kept.open(false); err != nil || name == "" {
		t.Fatalf("name %q, %v", name, err)
	}
	link := &typingLink{t: t}
	link.client = &client{typing: kept, streamID: 7, event: func(_ string, values map[string]any) { link.told = append(link.told, values["lost"].(string)) }}
	link.startTyping(terminalAttachState{Generation: generation, InputSequence: last})
	return link
}

func (l *typingLink) say(text string) {
	l.t.Helper()
	if n, err := l.sendInput(nil, []byte(text)); n != len(text) || err != nil {
		l.t.Fatalf("typed %q: %d, %v", text, n, err)
	}
}

// answer is the machine's; the connection goes on after it or not.
func (l *typingLink) answer(sequence uint64, status string, goesOn bool) {
	l.t.Helper()
	if err := l.takeAnswer(sequence, status); (err == nil) != goesOn {
		l.t.Fatalf("after %q the connection ends with %v", status, err)
	}
}

// sends is what leaves now, each with its number.
func (l *typingLink) sends(want ...string) {
	l.t.Helper()
	var sent []string
	if err := l.writeTyped(func(payload []byte) error {
		frame, err := protocol.DecodeTerminalInput(payload)
		sent = append(sent, fmt.Sprintf("%d:%s", frame.Sequence, frame.Data))
		return err
	}); err != nil {
		l.t.Fatal(err)
	}
	if !slices.Equal(sent, want) {
		l.t.Fatalf("sent %q, want %q", sent, want)
	}
}

func TestTypingGoesAgainUntilItIsAnswered(t *testing.T) {
	kept := &typing{}
	first := linkTyping(t, kept, 1, 0)
	first.say("a")
	first.sends("1:a")
	second := linkTyping(t, kept, 1, 0) // nothing had arrived
	first.say("b")                      // typed before the page heard of the new connection
	first.sends()
	second.sends("1:a", "2:b")
	third := linkTyping(t, kept, 1, 1) // lost again before an answer; the first had arrived
	third.sends("1:a", "2:b")
	third.answer(1, "accepted", true)
	third.answer(2, "accepted", true)
	linkTyping(t, kept, 1, 2).sends()
	if told := slices.Concat(first.told, second.told, third.told); len(told) != 0 || kept.takeLost() != "" {
		t.Fatalf("typing that arrived is called lost: %q", told)
	}
}

// A machine that answers nothing for long costs no key, and a Ctrl-C does not wait for its answers.
func TestTypingIntoASilentMachineIsKept(t *testing.T) {
	kept := &typing{}
	link := linkTyping(t, kept, 1, 0)
	var all strings.Builder
	sent := func(want int) {
		t.Helper()
		count := 0
		if err := link.writeTyped(func([]byte) error { count++; return nil }); err != nil || count != want {
			t.Fatalf("%d records left, want %d (%v)", count, want, err)
		}
	}
	for i := range 2000 {
		key := string(rune('a' + i%26))
		all.WriteString(key)
		link.say(key)
		sent(map[bool]int{true: 1}[i < typingInFlight])
	}
	link.say("\x03")
	sent(2)
	again := linkTyping(t, kept, 1, 0)
	var got strings.Builder
	if err := again.writeTyped(func(payload []byte) error {
		frame, err := protocol.DecodeTerminalInput(payload)
		got.Write(frame.Data)
		return err
	}); err != nil || got.String() != all.String()+"\x03" {
		t.Fatalf("%d of %d keys went again (%v)", got.Len(), all.Len()+1, err)
	}
}

// What was typed for a program that has ended, perhaps a password, is never typed into the next one, and is told.
func TestTypingForAnEndedProgramIsNotGivenToTheNext(t *testing.T) {
	kept := &typing{}
	linkTyping(t, kept, 1, 0).say("secret")
	next := linkTyping(t, kept, 2, 0)
	next.sends()
	if lost := kept.takeLost(); lost != typingUnconfirmed {
		t.Fatalf("told %q", lost)
	}
	next.say("x")
	next.sends("1:x")
}

// Who may only watch sends nothing, also not once they may type again; that typing has a name of its own, so a key still
// on its way over an old connection takes no number of it.
func TestTypingOfAViewerIsGivenUp(t *testing.T) {
	kept := &typing{}
	before, _ := kept.open(false)
	linkTyping(t, kept, 1, 0).say("a")
	if name, err := kept.open(true); name != "" || err != nil {
		t.Fatalf("a viewer's typing has the name %q, %v", name, err)
	}
	if lost := kept.takeLost(); lost != typingUnconfirmed {
		t.Fatalf("told %q", lost)
	}
	linkTyping(t, kept, 1, 0).sends()
	if after, _ := kept.open(false); after == before {
		t.Fatal("the name is the old one")
	}
}

func TestTypingThatWasNotTakenIsToldAtOnceAndOnTheNextScreen(t *testing.T) {
	kept := &typing{}
	link := linkTyping(t, kept, 1, 0)
	link.say("a")
	link.sends("1:a")
	link.answer(1, "rejected", true)
	if !slices.Equal(link.told, []string{typingRefused}) {
		t.Fatalf("told %q", link.told)
	}
	linkTyping(t, kept, 1, 0).sends()
	if first, second := kept.takeLost(), kept.takeLost(); first != typingRefused || second != "" {
		t.Fatalf("told %q, then %q", first, second)
	}
}

// Of a paste only a part was written: the rest is given up and told, and what is typed next goes over the next connection.
func TestTypingGoesOnAfterAHalfWrittenRecord(t *testing.T) {
	kept := &typing{}
	first := linkTyping(t, kept, 1, 0)
	first.say("paste")
	first.sends("1:paste")
	first.say("rest")
	first.sends("2:rest")
	second := linkTyping(t, kept, 1, 1) // lost before the answer: both go again
	second.sends("1:paste", "2:rest")
	first.answer(1, "uncertain", false) // heard too late to matter
	if len(first.told) != 0 {
		t.Fatalf("the old connection told %q", first.told)
	}
	second.answer(1, "uncertain", false)
	if !slices.Equal(second.told, []string{typingUnconfirmed}) {
		t.Fatalf("told %q", second.told)
	}
	second.say("x")
	second.sends()
	third := linkTyping(t, kept, 1, 1)
	third.say("y")
	third.sends("2:x", "3:y")
	if lost := kept.takeLost(); lost != typingUnconfirmed {
		t.Fatalf("the next screen tells %q", lost)
	}
}

// A page's paste goes in whole or not at all; one key still fits beside it.
func TestPasteIntoAFullQueueIsNotCut(t *testing.T) {
	kept := &typing{}
	link := linkTyping(t, kept, 1, 0)
	paste := strings.Repeat("p", 3*typingRecordBytes)
	for range typingRecords / 3 {
		link.say(paste)
	}
	if room := kept.queue.Room(); room != 1 {
		t.Fatalf("room for %d, want 1", room)
	}
	if n, err := link.sendInput(nil, []byte(paste)); err == nil || n != 0 || kept.queue.Room() != 1 {
		t.Fatalf("%d bytes of a paste that does not fit went in (%v)", n, err)
	}
	link.say("k")
}
