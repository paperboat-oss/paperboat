//go:build !windows

package daemoncmd

import "github.com/paperboat-oss/paperboat/cli/internal/windowsopenssh"

func runWindowsSSHService() error { return windowsopenssh.ErrInstallerUnavailable }
