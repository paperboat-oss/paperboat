//go:build windows

package main

import "github.com/paperboat-oss/paperboat/cli/internal/windows/elevation"

func currentProcessIsAdmin() bool { return elevation.IsCurrentProcessElevated() }
