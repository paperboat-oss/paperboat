//go:build linux || darwin || windows

package machineguard

import (
	"errors"
	"testing"
)

type strangerConn struct{ testControlConn }

func (*strangerConn) Identity() (string, error) { return "", errors.New("unknown peer") }

// The guard has 128 places: one that a refused connection kept would be lost to the daemon until the guard restarts.
func TestARefusedConnectionGivesItsPlaceBack(t *testing.T) {
	conn := &strangerConn{}
	g := &guardServer{connections: map[controlConn]string{conn: ""}}
	g.wg.Add(1)
	g.serveConnection(t.Context(), conn)
	if len(g.connections) != 0 {
		t.Fatalf("%d places still taken", len(g.connections))
	}
}
