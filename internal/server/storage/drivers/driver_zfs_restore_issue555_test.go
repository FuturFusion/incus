//go:build linux && cgo && !agent

package drivers

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
)

const issue555Listing = "zfs get -H -r -o name -t snapshot name "

// issue555Result is the expected outcome of a check or restore of snapshot "0".
type issue555Result struct {
	missing   string   // Component ("D" or "C") whose dataset the missing-snapshot error names.
	refusal   string   // Any other expected error text.
	deletion  []string // Expected ErrDeleteSnapshots list.
	rollbacks []string // Components rolled back, in order.
}

// issue555Seed writes a NEW head and the given snapshots of a component ("copy-x" is an internal snapshot).
func issue555Seed(f *issue531Fixture, vol Volume, snapshots []string) {
	f.t.Helper()
	f.seed(vol, "NEW", "")
	p := f.file(f.d.dataset(vol, false))
	for _, name := range snapshots {
		file := p + "@snapshot-" + name
		if name == "copy-x" {
			file = p + "@copy-x"
		}

		require.NoError(f.t, os.WriteFile(file, []byte("g"+name+"\n"+issue531Data(vol, "SNAP"+name)), 0o600))
	}
}

// issue555Calls returns the logged calls of one zfs verb.
func issue555Calls(calls string, verb string) []string {
	var matches []string
	for _, call := range strings.Split(calls, "\n") {
		if strings.HasPrefix(call, "zfs "+verb+" ") {
			matches = append(matches, call)
		}
	}

	return matches
}

// issue555State returns the content of every dataset and snapshot file.
func issue555State(t *testing.T, f *issue531Fixture) map[string]string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(f.state, "ds", "*"))
	require.NoError(t, err)
	state := map[string]string{}
	for _, p := range paths {
		state[filepath.Base(p)] = f.read(p)
	}

	return state
}

func TestIssue555RestoreVolume(t *testing.T) {
	later := `Snapshot "0" cannot be restored due to subsequent snapshot(s). Set zfs.remove_snapshots to override`
	internal := `Snapshot "0" cannot be restored due to subsequent internal snapshot(s) (from a copy)`
	rows := []struct {
		name      string
		kind      string
		main      []string
		companion []string
		remove    bool
		listed    []string
		check     issue555Result
		restore   *issue555Result
	}{
		// A snapshot missing on storage is refused before anything is listed again or rolled back.
		{name: "missing/fs", kind: "fs", main: []string{"1"}, listed: []string{"D"}, check: issue555Result{missing: "D"}},
		{name: "missing/block", kind: "block", main: []string{"1"}, listed: []string{"D"}, check: issue555Result{missing: "D"}},
		{name: "missing/zvol", kind: "zvol", main: []string{"1"}, listed: []string{"D"}, check: issue555Result{missing: "D"}},
		// A VM is refused when either component lacks the snapshot, before either is rolled back.
		{name: "vm/block-missing", kind: "vm", companion: []string{"0"}, listed: []string{"D"}, check: issue555Result{missing: "D"}},
		{name: "vm/companion-missing", kind: "vm", main: []string{"0"}, listed: []string{"D", "C"}, check: issue555Result{missing: "C"}},
		{name: "vm/both-missing", kind: "vm", listed: []string{"D"}, check: issue555Result{missing: "D"}},
		// A missing companion wins over the block's deletion request, so the backend deletes nothing.
		{name: "vm/companion-missing-before-deletion", kind: "vm", main: []string{"0", "1"}, companion: []string{"1"}, remove: true, listed: []string{"D", "C"}, check: issue555Result{missing: "C"}},
		// A companion's own refusals come before the block is rolled back.
		{name: "vm/companion-later-refusal", kind: "vm", main: []string{"0"}, companion: []string{"0", "1"}, listed: []string{"D", "C"}, check: issue555Result{refusal: later}},
		{name: "vm/companion-internal-later", kind: "vm", main: []string{"0"}, companion: []string{"0", "copy-x"}, listed: []string{"D", "C"}, check: issue555Result{refusal: internal}},
		// Controls: present snapshots restore as before.
		{name: "present/fs", kind: "fs", main: []string{"0"}, restore: &issue555Result{rollbacks: []string{"D"}}},
		{name: "present/block", kind: "block", main: []string{"0"}, restore: &issue555Result{rollbacks: []string{"D"}}},
		{name: "present/zvol", kind: "zvol", main: []string{"0"}, restore: &issue555Result{rollbacks: []string{"D"}}},
		{name: "present/vm", kind: "vm", main: []string{"0"}, companion: []string{"0"}, restore: &issue555Result{rollbacks: []string{"D", "C"}}},
		// Controls: the later-snapshot policy is unchanged.
		{name: "later-removal-off/fs", kind: "fs", main: []string{"0", "1"}, check: issue555Result{refusal: later}},
		{name: "later-removal-off/vm", kind: "vm", main: []string{"0", "1"}, companion: []string{"0", "1"}, check: issue555Result{refusal: later}},
		{name: "later-removal-on/fs", kind: "fs", main: []string{"0", "1"}, remove: true, check: issue555Result{deletion: []string{"1"}}},
		{name: "later-removal-on/vm", kind: "vm", main: []string{"0", "1"}, companion: []string{"0", "1"}, remove: true, check: issue555Result{deletion: []string{"1"}}},
		// Controls: the check returns the block's deletion list, and the companion's own request still follows its restore.
		{name: "vm/block-deletion-list", kind: "vm", main: []string{"0", "1"}, companion: []string{"0", "1", "2"}, remove: true, check: issue555Result{deletion: []string{"1"}}},
		{name: "vm/companion-deletion-deferred", kind: "vm", main: []string{"0"}, companion: []string{"0", "1"}, remove: true, restore: &issue555Result{deletion: []string{"1"}, rollbacks: []string{"D"}}},
	}

	for _, row := range rows {
		for _, entry := range []string{"check", "restore"} {
			t.Run(row.name+"/"+entry, func(t *testing.T) {
				f := issue531Setup(t, row.kind)
				if row.remove {
					f.vol.config["zfs.remove_snapshots"] = "true"
				}

				ds := map[string]string{"D": f.d.dataset(f.vol, false)}
				vols := map[string]Volume{"D": f.vol}
				issue555Seed(f, f.vol, row.main)
				if f.vol.IsVMBlock() {
					vols["C"] = f.vol.NewVMBlockFilesystemVolume()
					ds["C"] = f.d.dataset(vols["C"], false)
					issue555Seed(f, vols["C"], row.companion)
				}

				before := issue555State(t, f)
				_ = os.Remove(filepath.Join(f.state, "log"))

				want := row.check
				var err error
				if entry == "check" {
					err = f.d.CanRestoreVolume(f.vol, "0")
				} else {
					if row.restore != nil {
						want = *row.restore
					}

					err = f.d.RestoreVolume(f.vol, "0", nil)
				}

				calls := f.read(filepath.Join(f.state, "log"))
				switch {
				case want.missing != "":
					require.EqualError(t, err, fmt.Sprintf("Snapshot \"0\" cannot be restored because it is missing from dataset %q", ds[want.missing]), "calls:\n%s", calls)
				case want.refusal != "":
					require.EqualError(t, err, want.refusal, "calls:\n%s", calls)
				case want.deletion != nil:
					deleteErr, ok := errors.AsType[ErrDeleteSnapshots](err)
					require.True(t, ok, "error %v, calls:\n%s", err, calls)
					require.Equal(t, want.deletion, deleteErr.Snapshots)
				default:
					require.NoError(t, err, "calls:\n%s", calls)
				}

				// Only listings and the expected rollbacks run.
				var listings []string
				var rollbacks []string
				for _, call := range strings.Split(strings.TrimSpace(calls), "\n") {
					switch {
					case strings.HasPrefix(call, issue555Listing):
						listings = append(listings, strings.TrimPrefix(call, issue555Listing))
					case strings.HasPrefix(call, "zfs rollback "):
						rollbacks = append(rollbacks, strings.TrimPrefix(call, "zfs rollback "))
					default:
						require.Failf(t, "unexpected call", "%q in:\n%s", call, calls)
					}
				}

				var wantRollbacks []string
				for _, key := range want.rollbacks {
					wantRollbacks = append(wantRollbacks, ds[key]+"@snapshot-0")
				}

				require.Equal(t, wantRollbacks, rollbacks)
				if row.listed != nil {
					var wantListings []string
					for _, key := range row.listed {
						wantListings = append(wantListings, ds[key])
					}

					require.Equal(t, wantListings, listings)
				}

				// Only the rolled back heads change, to the snapshot's data.
				for _, key := range want.rollbacks {
					before[filepath.Base(f.file(ds[key]))] = issue531Data(vols[key], "SNAP0")
				}

				require.Equal(t, before, issue555State(t, f))
				require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
			})
		}
	}
}

// TestIssue555VMOptimizedRefresh checks that a VM refresh rolls the block back while its filesystem volume holds newer snapshots.
func TestIssue555VMOptimizedRefresh(t *testing.T) {
	f := issue531Setup(t, "vm")
	_, remove := f.vol.config["zfs.remove_snapshots"]
	require.False(t, remove)
	components := f.components()
	for _, vol := range components {
		f.seed(vol, "BEFORE", "BASE")
	}

	header, err := json.Marshal(ZFSMetaDataHeader{SnapshotDatasets: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}}})
	require.NoError(t, err)
	conn := &issue531Conn{frames: [][]byte{header}}
	for i := len(components) - 1; i >= 0; i-- {
		conn.frames = append(conn.frames, []byte("snapshot-1 g1\n"+issue531Data(components[i], "SNAP1")))
		conn.frames = append(conn.frames, []byte("migration-x gm\n"+issue531Data(components[i], "AFTER")))
	}

	snap0 := "0"
	snap1 := "1"
	args := localMigration.VolumeTargetArgs{
		Name:          f.vol.Name(),
		Refresh:       true,
		MigrationType: localMigration.Type{FSType: migration.MigrationFSType_ZFS, Features: []string{migration.ZFSFeatureMigrationHeader}},
		Snapshots:     []*migration.Snapshot{{Name: &snap0}, {Name: &snap1}},
	}

	err = f.d.CreateVolumeFromMigration(f.vol, conn, args, nil, nil)
	calls := f.read(filepath.Join(f.state, "log"))
	require.NoError(t, err, "calls:\n%s", calls)
	require.Empty(t, conn.frames)
	require.NoFileExists(t, filepath.Join(f.state, "unexpected"))

	// The block is rolled back after its filesystem volume received the newer snapshot.
	block := f.d.dataset(f.vol, false)
	fs := f.d.dataset(f.vol.NewVMBlockFilesystemVolume(), false)
	require.Equal(t, []string{"zfs rollback " + fs + "@snapshot-0", "zfs rollback " + block + "@snapshot-0"}, issue555Calls(calls, "rollback"))
	require.Equal(t, []string{"zfs destroy -r " + fs + "@migration-x", "zfs destroy -r " + block + "@migration-x"}, issue555Calls(calls, "destroy"))
	receives := issue555Calls(calls, "receive")
	require.Len(t, receives, 4)
	for i, target := range []string{fs + "@snapshot-1", fs, block + "@snapshot-1", block} {
		require.True(t, strings.HasSuffix(receives[i], " "+target), "unexpected receive %q", receives[i])
	}

	issue533Order(t, calls, "zfs rollback "+fs+"@snapshot-0\n", receives[0]+"\n", receives[1]+"\n", "zfs destroy -r "+fs+"@migration-x\n", "zfs rollback "+block+"@snapshot-0\n", receives[2]+"\n", receives[3]+"\n")
	require.Empty(t, issue555Calls(calls, "rename"))

	for _, vol := range components {
		p := f.file(f.d.dataset(vol, false))
		require.Equal(t, issue531Data(vol, "AFTER"), f.read(p))
		require.Equal(t, []string{p + "@snapshot-0", p + "@snapshot-1"}, issue533Snapshots(t, f, f.d.dataset(vol, false)))
		require.Equal(t, "g0\n"+issue531Data(vol, "BASE"), f.read(p+"@snapshot-0"))
		require.Equal(t, "g1\n"+issue531Data(vol, "SNAP1"), f.read(p+"@snapshot-1"))
	}

	require.Empty(t, f.asides())
}
