package containers

import (
	"os"
	"path/filepath"
	"testing"
)

// The service replaces a container while another pbh command looks at it: the list still has it, its details are gone.
func TestInspectContainerReplacedMeanwhile(t *testing.T) {
	for _, test := range []struct {
		name, after string
		exists      bool
		fails       bool
	}{
		{name: "gone", after: "gone"},
		{name: "a new one", after: "new", exists: true},
		{name: "never answers", after: "broken", fails: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			script := `#!/bin/sh
after=` + test.after + `
if [ "$1" = container ]; then
	[ -e "` + dir + `/asked" ] && [ $after = gone ] || echo relay
	exit 0
fi
if [ -e "` + dir + `/asked" ] && [ $after = new ]; then
	echo '{"owner":"me","running":true}'
	exit 0
fi
touch "` + dir + `/asked"
echo "Error: No such object: relay" >&2
exit 1
`
			if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			info, exists, err := inspectContainer(t.Context(), "relay")
			if exists != test.exists || (err != nil) != test.fails || exists && info.Owner != "me" {
				t.Fatalf("got %+v, exists %v, error %v", info, exists, err)
			}
		})
	}
}
