//go:build linux

package appcore

import (
	"net/http"
	"strconv"
	"testing"
	"time"
)

// Every wait says which visit it belongs to, and the goodbye says which one it ends: the server can tell a goodbye that
// was held up on its way from a new one.
func TestAGoodbyeNamesTheVisitItEnds(t *testing.T) {
	s := &eventsServer{bodies: make(chan map[string]int64, 64), replies: make(chan eventsReply, 64), cancelled: make(chan struct{}, 64), stopped: make(chan struct{}), goodbyes: make(chan string, 8)}
	visits := make(chan int64, 64)
	c, _ := apiCore(t, func(w http.ResponseWriter, r *http.Request) {
		visit, _ := strconv.ParseInt(r.Header.Get("X-Paperboat-Phone-Visit"), 10, 64)
		visits <- visit
		s.serve(w, r)
	})
	t.Cleanup(func() { close(s.stopped) })
	next := func(what string) int64 {
		t.Helper()
		select {
		case visit := <-visits:
			return visit
		case <-time.After(10 * time.Second):
			t.Fatalf("no %s", what)
			return 0
		}
	}
	startEvents(c)
	first := next("wait")
	if first <= 0 {
		t.Fatalf("the first wait names visit %d", first)
	}
	s.next(t)
	s.reply(http.StatusOK, `{"topics":{"inventory":4}}`)
	if again := next("second wait"); again != first {
		t.Fatalf("the next wait of the same visit names %d, want %d", again, first)
	}
	call(t, c, "app.foreground", `{"foreground":false}`)
	if ended := next("goodbye"); ended != first {
		t.Fatalf("the goodbye names %d, want %d", ended, first)
	}
	s.saidGoodbye(t)
	call(t, c, "app.foreground", `{"foreground":true}`)
	second := next("wait after coming back")
	if second <= first {
		t.Fatalf("the next visit is %d, want more than %d", second, first)
	}
	call(t, c, "app.foreground", `{"foreground":false}`)
	if ended := next("second goodbye"); ended != second {
		t.Fatalf("the second goodbye names %d, want %d", ended, second)
	}
}
