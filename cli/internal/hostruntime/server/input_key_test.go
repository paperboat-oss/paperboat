package server

import (
	"bytes"
	"testing"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/session"
)

// The name of a browser's typing counts only within its account: nobody else's typing is taken for a repeat of it.
func TestNameOfTypingCountsWithinItsAccount(t *testing.T) {
	journal := session.NewBoundedInputJournal(1, 16)
	var program bytes.Buffer
	for _, connection := range []struct{ account, attachment string }{{"acct_a", "att_1"}, {"acct_a", "att_2"}, {"acct_b", "att_3"}} {
		key := inputKey(Authorization{AccountID: connection.account, ClientID: connection.attachment, InputOwner: "typing_1"}, connection.attachment, 0, 1, 1)
		if decision, err := journal.Write(key, []byte("x"), &program); err != nil || decision.Status != session.InputAccepted {
			t.Fatalf("%v: decision=%#v err=%v", connection, decision, err)
		}
	}
	if program.String() != "xx" {
		t.Fatalf("the program got %q, want one x from each account", program.String())
	}
}
