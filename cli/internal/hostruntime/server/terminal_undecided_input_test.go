package server

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/protocol"
	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/session"
)

type failingInputHandler struct {
	Handler
	err error
}

func (h failingInputHandler) HandleTerminalInput(context.Context, Authorization, string, string, uint64, uint64, uint64, []byte) (session.InputDecision, error) {
	return session.InputDecision{}, h.err
}

// An answer makes the client drop the key from what its next link sends, so only a key the terminal's owner decided
// is answered. Without an answer from the owner the link ends, and the next one asks what was taken.
func TestInputIsAnsweredOnlyWhenItWasDecided(t *testing.T) {
	message, err := protocol.EncodeTerminalInput(protocol.TerminalInputFrame{StreamID: 7, Sequence: 1, Data: []byte("v")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		err     error
		decided bool
	}{
		{session.ErrOwnerUnavailable, false},
		{session.ErrResourceLimit, false},
		{context.Canceled, false},
		{context.DeadlineExceeded, false},
		{session.ErrInvalidInput, true}, // view-only, or no control
		{session.ErrInputConflict, true},
		{session.ErrInputUncertain, true},
		{session.ErrStaleGeneration, true},
	} {
		var out bytes.Buffer
		writer := &lockedWriter{writer: &out}
		server := &Server{config: Config{Handler: failingInputHandler{err: tc.err}}}
		err := server.handleTerminalDataWithWriter(t.Context(), message, boundTerminalState(7), writer)
		writer.close()
		if answered := bytes.Contains(out.Bytes(), []byte("terminal_input_result")); answered != tc.decided {
			t.Errorf("%v: answered=%v, want %v", tc.err, answered, tc.decided)
		}
		if bytes.Contains(out.Bytes(), []byte(`"accepted"`)) {
			t.Errorf("%v: a key that was not written was answered as accepted", tc.err)
		}
		if !tc.decided && !errors.Is(err, tc.err) {
			t.Errorf("%v: the link goes on with %v", tc.err, err)
		}
	}
}
