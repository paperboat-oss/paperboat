package diagnosticlog

import (
	"fmt"
	"os"
	"time"
)

// Trace appends one line to a file every process of the container can write.
func Trace(message string, args ...any) {
	f, err := os.OpenFile(fmt.Sprintf("/var/tmp/rmtrace-%d.log", os.Getuid()), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o666)
	if err != nil {
		return
	}
	defer f.Close()
	_ = f.Chmod(0o666)
	line := fmt.Sprintf("%s %d %s", time.Now().UTC().Format("15:04:05.000"), os.Getpid(), message)
	for i := 0; i+1 < len(args); i += 2 {
		line += fmt.Sprintf(" %v=%v", args[i], args[i+1])
	}
	_, _ = f.WriteString(line + "\n")
}
