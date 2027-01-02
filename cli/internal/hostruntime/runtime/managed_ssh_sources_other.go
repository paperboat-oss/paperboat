//go:build !darwin

package runtime

import "github.com/paperboat-oss/paperboat/cli/internal/managedssh"

// managedSSHSources is nil: Linux and Windows bind all of 127/8.
func managedSSHSources() managedssh.SourceGuard { return nil }
