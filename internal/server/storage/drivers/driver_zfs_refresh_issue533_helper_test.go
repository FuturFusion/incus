//go:build linux && cgo && !agent

package drivers

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// issue533Write replaces the head content of every component with the given version.
func issue533Write(t *testing.T, f *issue531Fixture, version string) {
	t.Helper()
	for _, vol := range f.components() {
		require.NoError(t, os.WriteFile(f.file(f.d.dataset(vol, false)), []byte(issue531Data(vol, version)), 0o600))
	}
}

// issue533Order requires each fragment to appear in the calls after the previous one.
func issue533Order(t *testing.T, calls string, fragments ...string) {
	t.Helper()
	rest := calls
	for _, fragment := range fragments {
		i := strings.Index(rest, fragment)
		require.GreaterOrEqual(t, i, 0, "missing %q in order in:\n%s", fragment, calls)
		rest = rest[i+len(fragment):]
	}
}

func TestIssue533RefreshVolumeHead(t *testing.T) {
	limits := "quota\t0\nrefquota\t5000\nreservation\t0\nrefreservation\t7000\n"
	saved := "zfs set quota=none refquota=5000 reservation=none refreservation=7000 "

	rows := []struct {
		name     string
		kind     string
		config   map[string]string
		props    string
		prepare  func(f *issue531Fixture)
		copyHead string
		errText  string
		head     string
		check    func(t *testing.T, f *issue531Fixture, calls string)
	}{
		// A successful copy keeps the new head and the target snapshot and removes the temporary snapshot.
		{name: "success-block", kind: "block", copyHead: "new", head: "NEW", check: func(t *testing.T, f *issue531Fixture, calls string) {
			ds := f.d.dataset(f.vol, false)
			issue533Order(t, calls, "zfs snapshot -r "+ds+"@snapshot-", "zfs destroy -r "+ds+"@snapshot-")
			require.NotContains(t, calls, "zfs rollback")
			require.NotContains(t, calls, "zfs set ")
		}},
		// A filesystem gets its limits lifted for the copy and then set from the source size.
		{name: "success-fs-limits", kind: "fs", config: map[string]string{"zfs.use_refquota": "true"}, props: limits, copyHead: "new", head: "NEW", check: func(t *testing.T, f *issue531Fixture, calls string) {
			ds := f.d.dataset(f.vol, false)
			issue533Order(t, calls, "zfs get -H -p -o property,value quota,refquota,reservation,refreservation "+ds+"\n", "zfs snapshot -r "+ds+"@snapshot-", "zfs set quota=none refquota=none "+ds+"\n", "zfs set refreservation=none "+ds+"\n", "zfs set refquota=1073741824 "+ds+"\n", "zfs destroy -r "+ds+"@snapshot-")
			require.NotContains(t, calls, "zfs rollback")
			require.NotContains(t, calls, saved)
		}},
		// A copy that changed both VM heads and failed leaves both as they were.
		{name: "failure-vm-both-components", kind: "vm", copyHead: "partial", errText: "issue533 copy failure", head: "OLD", check: func(t *testing.T, f *issue531Fixture, calls string) {
			for _, vol := range f.components() {
				ds := f.d.dataset(vol, false)
				issue533Order(t, calls, "zfs snapshot -r "+ds+"@snapshot-", "zfs rollback "+ds+"@snapshot-", "zfs destroy -r "+ds+"@snapshot-")
			}

			require.NotContains(t, calls, "zfs set ")
		}},
		// A final limit that failed after another one was applied is cleared before the rollback and the old limits come back.
		{name: "failure-final-limit", kind: "fs", config: map[string]string{"zfs.use_refquota": "true", "zfs.reserve_space": "true"}, props: limits, prepare: func(f *issue531Fixture) {
			f.fail("set-refreservation=1073741824", f.d.dataset(f.vol, false))
		}, copyHead: "new", errText: "issue531 set-refreservation=1073741824 failure", head: "OLD", check: func(t *testing.T, f *issue531Fixture, calls string) {
			ds := f.d.dataset(f.vol, false)
			issue533Order(t, calls, "zfs set refquota=1073741824 "+ds+"\n", "zfs set refreservation=1073741824 "+ds+"\n", "zfs set quota=none refquota=none "+ds+"\n", "zfs rollback "+ds+"@snapshot-", saved+ds+"\n", "zfs destroy -r "+ds+"@snapshot-")
		}},
		// A missing limit property stops the refresh before anything changes.
		{name: "failure-missing-property", kind: "fs", props: "quota\t0\nrefquota\t0\nreservation\t0\n", copyHead: "none", errText: `Failed reading property "refreservation" of "tank/custom/default_vol"`, head: "OLD", check: func(t *testing.T, f *issue531Fixture, calls string) {
			require.NotContains(t, calls, "zfs snapshot")
			require.NotContains(t, calls, "zfs set ")
		}},
		// A temporary snapshot that could not be made leaves no directory behind and copies nothing.
		{name: "failure-restore-point", kind: "block", prepare: func(f *issue531Fixture) {
			f.fail("snapshot", "*")
		}, copyHead: "none", errText: "issue531 snapshot failure", head: "OLD", check: func(t *testing.T, f *issue531Fixture, calls string) {
			require.NotContains(t, calls, "zfs rollback")
		}},
		// A VM companion snapshot that could not be made also removes the block one.
		{name: "failure-companion-restore-point", kind: "vm", prepare: func(f *issue531Fixture) {
			companion := f.d.dataset(f.vol.NewVMBlockFilesystemVolume(), false)
			require.NoError(f.t, os.WriteFile(filepath.Join(f.state, "fail-snapshot-of"), []byte(companion), 0o600))
		}, copyHead: "none", errText: "issue533 snapshot failure", head: "OLD", check: func(t *testing.T, f *issue531Fixture, calls string) {
			ds := f.d.dataset(f.vol, false)
			issue533Order(t, calls, "zfs snapshot -r "+ds+"@snapshot-", "zfs destroy -r "+ds+"@snapshot-")
			require.NotContains(t, calls, "zfs rollback")
		}},
		// A block-backed filesystem is rolled back without the activation of a snapshot restore.
		{name: "failure-block-backed-filesystem", kind: "zvol", config: map[string]string{"block.filesystem": "btrfs"}, copyHead: "partial", errText: "issue533 copy failure", head: "OLD", check: func(t *testing.T, f *issue531Fixture, calls string) {
			ds := f.d.dataset(f.vol, false)
			issue533Order(t, calls, "zfs rollback "+ds+"@snapshot-", "zfs destroy -r "+ds+"@snapshot-")
			require.NotContains(t, calls, "volmode")
			require.NotContains(t, calls, "zfs set ")
		}},
		// A failed rollback is reported with the copy error and the temporary snapshot is still removed.
		{name: "failure-rollback-reported", kind: "block", prepare: func(f *issue531Fixture) {
			f.fail("rollback", "*")
		}, copyHead: "partial", errText: "issue531 rollback failure", head: "PARTIAL", check: func(t *testing.T, f *issue531Fixture, calls string) {
			ds := f.d.dataset(f.vol, false)
			issue533Order(t, calls, "zfs rollback "+ds+"@snapshot-", "zfs destroy -r "+ds+"@snapshot-")
		}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue533Setup(t, row.kind)
			for key, value := range row.config {
				f.vol.config[key] = value
			}

			for _, vol := range f.components() {
				f.seed(vol, "OLD", "OLD")
			}

			if row.props != "" {
				require.NoError(t, os.WriteFile(filepath.Join(f.state, "props"), []byte(row.props), 0o600))
			}

			if row.prepare != nil {
				row.prepare(f)
			}

			src := NewVolume(f.d, "zpool", VolumeTypeCustom, ContentTypeFS, "default_src", map[string]string{"size": "1GiB"}, nil)
			called := 0
			copyErr := errors.New("issue533 copy failure")
			err := f.d.refreshVolumeHead(f.vol, src, func() error {
				called++
				if row.kind == "fs" {
					dataset := f.d.dataset(f.vol, false)
					calls := f.read(filepath.Join(f.state, "log"))
					require.Contains(t, calls, "zfs set quota=none refquota=none "+dataset+"\n", "lift limits before copying")
				}

				switch row.copyHead {
				case "new":
					issue533Write(t, f, "NEW")
					return nil
				case "partial":
					issue533Write(t, f, "PARTIAL")
					return copyErr
				}

				return nil
			}, nil)
			calls := f.read(filepath.Join(f.state, "log"))
			if row.errText == "" {
				require.NoError(t, err, "calls:\n%s", calls)
			} else {
				require.ErrorContains(t, err, row.errText, "calls:\n%s", calls)
			}

			if row.copyHead == "partial" {
				require.ErrorIs(t, err, copyErr)
				require.ErrorContains(t, err, `Failed refreshing volume "default_vol" while keeping its snapshots`)
			}

			if row.copyHead == "none" {
				require.Zero(t, called)
			} else {
				require.Equal(t, 1, called)
			}

			// Every component keeps its own snapshot, and no temporary snapshot or directory is left.
			for _, vol := range f.components() {
				p := f.file(f.d.dataset(vol, false))
				require.Equal(t, issue531Data(vol, row.head), f.read(p))
				require.Equal(t, []string{p + "@snapshot-0"}, issue533Snapshots(t, f, f.d.dataset(vol, false)))
				require.Equal(t, "g0\n"+issue531Data(vol, "OLD"), f.read(p+"@snapshot-0"))
			}

			require.NoDirExists(t, GetVolumeSnapshotDir("zpool", f.vol.volType, f.vol.name))
			require.Empty(t, f.log.warnings)
			require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
			row.check(t, f, calls)
		})
	}
}
