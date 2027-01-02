//go:build windows

package main

import (
	"context"

	"github.com/paperboat-oss/paperboat/cli/internal/config"
)

// restartDaemonForNewSignIn stops the daemon; the start that follows starts the
// service again with the new sign-in.
func restartDaemonForNewSignIn(ctx context.Context, _ *config.Config) error {
	return stopDaemonForNewSignIn(ctx)
}
