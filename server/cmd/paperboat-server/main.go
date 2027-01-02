// The core Paperboat server, without server/ee.
package main

import (
	"github.com/paperboat-oss/paperboat/server/internal/app"
	"github.com/paperboat-oss/paperboat/server/internal/servercmd"
)

func main() { servercmd.Main(app.Edition{}) }
