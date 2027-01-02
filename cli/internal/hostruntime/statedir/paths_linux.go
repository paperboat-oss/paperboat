//go:build linux

package statedir

import "github.com/paperboat-oss/paperboat/cli/internal/hostruntime/usermode"

func platformBase() string { return usermode.LinuxSystemBase }
func platformRun() string  { return "/run/paperboat" }
