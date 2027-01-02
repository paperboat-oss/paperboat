//go:build !windows

package windowsopenssh

import "github.com/paperboat-oss/paperboat/cli/internal/atomicfile"

func withoutServiceSecurity(options atomicfile.Options) atomicfile.Options { return options }
