package database

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/paperboat-oss/paperboat/shared/installation"
)

// useStubs puts shell scripts in place of the programs of the database, by name.
func useStubs(t *testing.T, scripts map[string]string) {
	t.Helper()
	bin := t.TempDir()
	for name, script := range scripts {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
}

func useStateDir(t *testing.T) {
	t.Helper()
	state, keys := stateDir, machineKeysPath
	t.Cleanup(func() { stateDir, machineKeysPath = state, keys })
	stateDir = t.TempDir()
	machineKeysPath = filepath.Join(stateDir, "keys.json")
}

const ourCluster = "echo '17 paperboat 5432 online postgres /none /none'"

// Backups are switched off while a scheduled one runs. What it wrote afterwards nobody kept up to date, and the admin panel said that
// the check of the backups had stopped.
func TestABackupThatOutlivesTheSwitchLeavesNoState(t *testing.T) {
	useStateDir(t)
	files := []string{"applied.json", "memory.json", "state.json"}
	off := "cd " + stateDir + " && rm -f applied.json memory.json state.json"
	useStubs(t, map[string]string{"pg_lsclusters": off + "\n" + ourCluster, "runuser": "exit 1", "nice": "exit 1", "pgbackrest": "exit 1"})
	if err := writeState(filepath.Join(stateDir, "applied.json"), applied{Backups: Backups{Schedule: "0 1 * * *"}}, 0o600); err != nil {
		t.Fatal(err)
	}
	_ = RunScheduled(t.Context(), io.Discard, "v-test", []string{"backup", "auto"}) // it fails without its database
	for _, name := range files {
		if exists(filepath.Join(stateDir, name)) {
			t.Errorf("%s is there after backups were switched off", name)
		}
	}
}

// The five-minute check read the settings before the switch: new times of the admin panel may not set the backups up again.
func TestACheckDoesNotSwitchBackupsOnAgain(t *testing.T) {
	useStateDir(t)
	useStubs(t, map[string]string{"pg_lsclusters": ourCluster, "runuser": fmt.Sprintf("echo '%s'", `{"schedule":"0 */6 * * *","any_second":true,"keep_days":28}`)})
	before := Backups{BackupPlan: installation.DefaultBackupPlan}
	now, err := followPlan(t.Context(), io.Discard, "v-test", before)
	if err != nil || now.BackupPlan != before.BackupPlan {
		t.Fatalf("it went on to set them up: %+v, %v", now.BackupPlan, err)
	}
}

// A restore test that was cut off leaves a whole copy of the database. Removing the data takes it too, unless a test still works with it,
// which deletes it itself; an uninstall that keeps the data keeps it.
func TestRemovingTheDatabaseTakesTheCopyOfARestoreTest(t *testing.T) {
	for name, test := range map[string]struct{ keep, runs, stays bool }{
		"with the data":       {},
		"the data is kept":    {keep: true, stays: true},
		"a test runs with it": {runs: true, stays: true},
	} {
		t.Run(name, func(t *testing.T) {
			useStateDir(t)
			before := trialDir
			t.Cleanup(func() { trialDir = before })
			trialDir = filepath.Join(t.TempDir(), "restoretest")
			useStubs(t, map[string]string{"pg_lsclusters": ourCluster, "pg_dropcluster": "", "pg_ctlcluster": "", "runuser": "exit 1", "systemctl": ""})
			if err := os.MkdirAll(filepath.Join(trialDir, "base"), 0o700); err != nil {
				t.Fatal(err)
			}
			if test.runs {
				unlock, err := lockFile(trialDir+".lock", false)
				if err != nil {
					t.Fatal(err)
				}
				defer unlock()
			}
			if err := Uninstall(t.Context(), test.keep); err != nil {
				t.Fatal(err)
			}
			if exists(trialDir) != test.stays {
				t.Errorf("the copy is there: %v, want %v", !test.stays, test.stays)
			}
		})
	}
}
