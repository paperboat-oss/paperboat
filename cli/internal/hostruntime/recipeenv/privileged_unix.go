//go:build !windows

package recipeenv

import (
	"os"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/usermode"
)

func privileged() bool { return os.Geteuid() == 0 || usermode.Enabled() }
