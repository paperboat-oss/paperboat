package derpquic

import (
	"os/exec"
	"testing"
)

func TestTheForksOwnTests(t *testing.T) {
	dir := t.TempDir()
	if out, err := exec.Command("git", "clone", "-q", "--depth=1", "--branch=reset-for-small-packets", "https://github.com/paperboat-oss/quic-go", dir).CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	cmd := exec.Command("go", "test", "-race", "-count=1", "-timeout=8m", ".", "./integrationtests/self")
	cmd.Dir = dir
	cmd.Env = append(cmd.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	out, err := cmd.CombinedOutput()
	if len(out) > 12000 {
		out = out[len(out)-12000:]
	}
	t.Logf("%s", out)
	if err != nil {
		t.Fatal(err)
	}
}
