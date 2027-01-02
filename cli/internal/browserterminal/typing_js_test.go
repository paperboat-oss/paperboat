//go:build js && wasm

package browserterminal

import (
	"fmt"
	"testing"
)

// A key the page sent before it heard of the connection's end finds its typing by that connection, as long as it is the
// newest; typing that still waits is never dropped for room.
func TestPageTypingOutlivesItsConnection(t *testing.T) {
	kept := pageTyping("page/terminal", "connection_1")
	if endedTyping("connection_1") != kept || pageTyping("page/terminal", "connection_2") != kept {
		t.Fatal("the typing did not go on")
	}
	if endedTyping("connection_1") != nil || endedTyping("connection_2") != kept {
		t.Fatal("the typing is not that of its newest connection")
	}
	if _, err := kept.add(noWait, []byte("a")); err != nil {
		t.Fatal(err)
	}
	for i := range 2 * typingLimit {
		pageTyping(fmt.Sprint("other", i), fmt.Sprint("gone", i))
	}
	if len(browserRuntime.typings) > typingLimit+1 || pageTyping("page/terminal", "connection_3") != kept {
		t.Fatalf("%d are kept", len(browserRuntime.typings))
	}
}
