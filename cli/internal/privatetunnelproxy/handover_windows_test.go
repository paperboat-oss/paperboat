package privatetunnelproxy

import (
	"os/exec"
	"testing"
	"time"
)

func otherUser(*testing.T, string, ...string) *exec.Cmd { return nil }

// quickBrowsers: the test's browser follows at once.
func quickBrowsers(t *testing.T) {
	move := browsersMove
	browsersMove = time.Second
	t.Cleanup(func() { browsersMove = move })
}
