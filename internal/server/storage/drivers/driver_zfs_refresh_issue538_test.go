//go:build linux && cgo && !agent

package drivers

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
)

// TestIssue538ZFSRefreshBase checks the incremental base before either VM component is changed.
func TestIssue538ZFSRefreshBase(t *testing.T) {
	const orphan = "f0000000-0000-4000-8000-000000000000"
	rows := []struct {
		name         string
		kind         string
		source       []ZFSDataset
		target       []ZFSDataset
		refuse       bool
		targetLatest string
		sourceLatest string
	}{
		{name: "newer-source-block", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}}, target: []ZFSDataset{{Name: "0", GUID: "g0"}}, refuse: true, targetLatest: "0", sourceLatest: "1"},
		{name: "newer-source-vm", kind: "vm", source: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}}, target: []ZFSDataset{{Name: "0", GUID: "g0"}}, refuse: true, targetLatest: "0", sourceLatest: "1"},
		{name: "empty-source-guid", kind: "block", source: []ZFSDataset{{Name: "0"}}, target: []ZFSDataset{{Name: "0", GUID: "g0"}}, refuse: true, targetLatest: "0", sourceLatest: "0"},
		{name: "empty-target-guid", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}}, target: []ZFSDataset{{Name: "0"}}, refuse: true, targetLatest: "0", sourceLatest: "0"},
		{name: "both-guids-empty", kind: "block", source: []ZFSDataset{{Name: "0"}}, target: []ZFSDataset{{Name: "0"}}, refuse: true, targetLatest: "0", sourceLatest: "0"},
		{name: "recordless-source-last", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: orphan, GUID: "g1"}}, target: []ZFSDataset{{Name: "0", GUID: "g0"}}, refuse: true, targetLatest: "0", sourceLatest: orphan},
		{name: "recordless-target-last", kind: "vm", source: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: orphan, GUID: "g1"}}, target: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: orphan, GUID: "gX"}}, refuse: true, targetLatest: orphan, sourceLatest: orphan},
		{name: "matching-last-block", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}}, target: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}}},
		{name: "matching-last-vm", kind: "vm", source: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}}, target: []ZFSDataset{{Name: "0", GUID: "g0"}, {Name: "1", GUID: "g1"}}},
		{name: "empty-target", kind: "block", source: []ZFSDataset{{Name: "0", GUID: "g0"}}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue533Setup(t, row.kind)
			components := f.components()
			before := map[string]string{}
			beforeSnapshots := map[string][]string{}
			for _, vol := range components {
				f.seed(vol, "HEAD", "")
				dataset := f.d.dataset(vol, false)
				p := f.file(dataset)
				before[p] = f.read(p)
				for _, snapshot := range row.target {
					snapshotPath := p + "@snapshot-" + snapshot.Name
					require.NoError(t, os.WriteFile(snapshotPath, []byte(snapshot.GUID+"\n"+issue531Data(vol, "SAVED")), 0o600))
					before[snapshotPath] = f.read(snapshotPath)
				}

				beforeSnapshots[dataset] = issue533Snapshots(t, f, dataset)
			}

			header, err := json.Marshal(ZFSMetaDataHeader{SnapshotDatasets: row.source})
			require.NoError(t, err)
			var dataFrames [][]byte
			for i := len(components) - 1; i >= 0; i-- {
				dataFrames = append(dataFrames, []byte("migration-x gm\n"+issue531Data(components[i], "NEW")))
			}

			conn := &issue531Conn{frames: append([][]byte{header}, dataFrames...)}
			args := localMigration.VolumeTargetArgs{
				Name:          f.vol.Name(),
				Refresh:       true,
				MigrationType: localMigration.Type{FSType: migration.MigrationFSType_ZFS, Features: []string{migration.ZFSFeatureMigrationHeader}},
			}

			err = f.d.CreateVolumeFromMigration(f.vol, conn, args, nil, nil)
			calls := f.read(filepath.Join(f.state, "log"))
			if row.refuse {
				wantError := fmt.Sprintf("Cannot refresh volume %q without snapshot transfer: latest target snapshot %q does not match latest source snapshot %q (ZFS GUID)", f.vol.Name(), row.targetLatest, row.sourceLatest)
				require.EqualError(t, err, wantError, "calls:\n%s", calls)
				require.Zero(t, conn.writes)
				require.Zero(t, conn.closes)
				require.Nil(t, conn.current)
				require.Equal(t, dataFrames, conn.frames)
				for _, command := range []string{"destroy", "rollback", "rename", "receive", "set"} {
					require.NotContains(t, calls, "zfs "+command+" ")
				}

				for path, contents := range before {
					require.Equal(t, contents, f.read(path))
				}
			} else {
				require.NoError(t, err, "calls:\n%s", calls)
				require.Contains(t, calls, "zfs receive ")
				require.Empty(t, conn.frames)
				if len(row.target) == 0 {
					var reply ZFSMetaDataHeader
					require.NoError(t, json.Unmarshal(conn.sent.Bytes(), &reply))
					require.Empty(t, reply.SnapshotDatasets)
					require.NotContains(t, calls, "zfs rollback ")
					require.Contains(t, calls, "zfs rename ")
				}

				for _, vol := range components {
					dataset := f.d.dataset(vol, false)
					require.Equal(t, issue531Data(vol, "NEW"), f.read(f.file(dataset)))
					for _, snapshotPath := range beforeSnapshots[dataset] {
						require.Equal(t, before[snapshotPath], f.read(snapshotPath))
					}
				}
			}

			for _, vol := range components {
				dataset := f.d.dataset(vol, false)
				require.Equal(t, beforeSnapshots[dataset], issue533Snapshots(t, f, dataset))
			}

			require.Empty(t, f.asides())
			require.NoFileExists(t, filepath.Join(f.state, "unexpected"))
		})
	}
}
