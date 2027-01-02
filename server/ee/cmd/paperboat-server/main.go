// The hosted Paperboat server: the core with server/ee.
package main

import (
	"github.com/paperboat-oss/paperboat/server/ee"
	"github.com/paperboat-oss/paperboat/server/internal/servercmd"
)

func main() { servercmd.Main(ee.Edition()) }
