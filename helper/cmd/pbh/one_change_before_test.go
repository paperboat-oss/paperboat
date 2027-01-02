package main

import (
	"context"
	"io"
	"time"
)

// What the code before the fix has in place of the lock: nothing.
var (
	machineLockPath = func(string) string { return "" }
	machineLockWait time.Duration
)

func backupForUpdate(_ context.Context, dir string, _ io.Writer) error {
	steps, err := updateStepsFor(releaseFeed{}, dir, unfinishedUpdate{To: "2026.12.02.1"}, func(string, string, string) {})
	if err != nil {
		return err
	}
	_, err = steps.backup()
	return err
}
