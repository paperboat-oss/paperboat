//go:build !linux && !darwin && !windows

package config

import "time"

func kernelID() string { return "" }

// processStartedAfter is unknown on this platform; the PID is trusted.
func processStartedAfter(int, time.Time) bool { return false }

func processZombie(int) bool { return false }
