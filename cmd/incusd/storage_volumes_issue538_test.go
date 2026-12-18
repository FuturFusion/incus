package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/migration"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// startSink538 starts a refresh and returns the sink's snapshot selection.
func (s *issue525Suite) startSink538(name string, volumeOnly bool, excludeOlder bool, snapshots []*migration.Snapshot) (*operations.Operation, *issue525Source, *migration.MigrationHeader) {
	req := &api.StorageVolumesPost{
		Name:        name,
		Type:        "custom",
		ContentType: "block",
		Source: api.StorageVolumeSource{
			Type:                "migration",
			Mode:                "push",
			Refresh:             true,
			VolumeOnly:          volumeOnly,
			RefreshExcludeOlder: excludeOlder,
		},
	}

	st := s.d.State()
	resp := doVolumeMigration(st, httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+issue525Pool+"/volumes/custom", nil), api.ProjectDefaultName, api.ProjectDefaultName, issue525Pool, req)
	s.Require().NoError(resp.Render(httptest.NewRecorder()))

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	ctrlSecret, ok := op.Metadata()[api.SecretNameControl].(string)
	s.Require().True(ok)
	fsSecret, ok := op.Metadata()[api.SecretNameFilesystem].(string)
	s.Require().True(ok)

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	src := &issue525Source{}
	src.ctrl, err = client.GetOperationWebsocket(op.ID(), ctrlSecret)
	s.Require().NoError(err)
	src.fs, err = client.GetOperationWebsocket(op.ID(), fsSecret)
	s.Require().NoError(err)
	s.T().Cleanup(func() {
		_ = src.ctrl.Close()
		_ = src.fs.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = op.Wait(ctx)
	})

	version := uint32(0)
	size := int64(issue525Size)
	offer := &migration.MigrationHeader{
		Fs:                 migration.MigrationFSType_BLOCK_AND_RSYNC.Enum(),
		IndexHeaderVersion: &version,
		VolumeSize:         &size,
		Snapshots:          snapshots,
	}

	for _, snapshot := range snapshots {
		offer.SnapshotNames = append(offer.SnapshotNames, snapshot.GetName())
	}

	s.Require().NoError(migration.ProtoSend(src.ctrl, offer))
	header := &migration.MigrationHeader{}
	s.Require().NoError(migration.ProtoRecv(src.ctrl, header))

	return op, src, header
}

// issue538SnapshotFile returns the dir driver's block snapshot file.
func issue538SnapshotFile(name string, snapshot string) string {
	return internalUtil.VarPath("storage-pools", issue525Pool, "custom-snapshots", "default_"+name, snapshot, "root.img")
}

// issue538CreateSnapshot creates storage and records, returning the stored creation date.
func (s *issue525Suite) issue538CreateSnapshot(name string, snapshot string) time.Time {
	pool, err := storagePools.LoadByName(s.d.State(), issue525Pool)
	s.Require().NoError(err)
	s.Require().NoError(pool.CreateCustomVolumeSnapshot(api.ProjectDefaultName, name, snapshot, time.Time{}, false, nil))
	record, err := storagePools.VolumeDBGet(pool, api.ProjectDefaultName, name+"/"+snapshot, storageDrivers.VolumeTypeCustom)
	s.Require().NoError(err)

	return record.CreatedAt
}

// issue538VolumeOffer builds a source's snapshot offer as the volume source does, with nanosecond timestamps.
func issue538VolumeOffer(name string, created time.Time) *migration.Snapshot {
	return localMigration.VolumeSnapshotToProtobuf(&api.StorageVolumeSnapshot{Name: name, CreatedAt: created, Config: map[string]string{}})
}

// TestIssue538VolumeRefreshSnapshots checks preservation and the snapshot-mode deletion control.
func (s *issue525Suite) TestIssue538VolumeRefreshSnapshots() {
	s.setupDirPool()
	rows := []struct {
		name string
		only bool
	}{
		{name: "volume-only", only: true},
		{name: "snapshot-mode"},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			s.realStorage(func() {
				name := "issue538-" + row.name
				s.createBlockVolume(name)
				original := bytes.Repeat([]byte{0x11}, issue525Size)
				s.Require().NoError(os.WriteFile(issue525VolumeFile(name), original, 0o600))
				s.issue538CreateSnapshot(name, "snap0")
				s.Require().FileExists(issue538SnapshotFile(name, "snap0"))

				op, src, header := s.startSink538(name, row.only, false, nil)
				s.Require().Empty(header.GetSnapshots())
				s.Require().Empty(header.GetSnapshotNames())
				s.Require().NoError(src.sendData(issue525Size))
				ack, err := src.readAck()
				s.Require().NoError(err)
				s.Require().True(ack.GetSuccess(), ack.GetMessage())
				src.closeNormally()
				s.Require().NoError(s.waitOp(op))

				head, err := os.ReadFile(issue525VolumeFile(name))
				s.Require().NoError(err)
				s.Require().True(bytes.Equal(issue525Payload(issue525Size), head), "Head was not refreshed")
				s.Require().Equal(row.only, s.volumeExists(name+"/snap0"))
				if row.only {
					data, err := os.ReadFile(issue538SnapshotFile(name, "snap0"))
					s.Require().NoError(err)
					s.Require().True(bytes.Equal(original, data), "Snapshot contents changed")
				} else {
					s.Require().NoFileExists(issue538SnapshotFile(name, "snap0"))
				}
			})
		})
	}
}

// TestIssue538VolumeRefreshExcludeOlder checks selection independently of the failed receive.
func (s *issue525Suite) TestIssue538VolumeRefreshExcludeOlder() {
	s.setupDirPool()
	for _, excludeOlder := range []bool{false, true} {
		s.Run(fmt.Sprintf("exclude-%t", excludeOlder), func() {
			s.realStorage(func() {
				name := fmt.Sprintf("issue538-older-%t", excludeOlder)
				s.createBlockVolume(name)
				created := s.issue538CreateSnapshot(name, "A")
				s.issue538CreateSnapshot(name, "T")
				offer := []*migration.Snapshot{
					issue538VolumeOffer("A", created),
					issue538VolumeOffer("S", created.Add(-time.Hour)),
				}

				op, src, header := s.startSink538(name, false, excludeOlder, offer)
				if excludeOlder {
					s.Require().Empty(header.GetSnapshotNames())
					s.Require().Empty(header.GetSnapshots())
				} else {
					s.Require().Equal([]string{"S"}, header.GetSnapshotNames())
					s.Require().Len(header.GetSnapshots(), 1)
					s.Require().Equal("S", header.GetSnapshots()[0].GetName())
				}

				src.fail()
				s.Require().ErrorContains(s.waitOp(op), issue525SourceError)
				src.closeNormally()
				s.Require().True(s.volumeExists(name + "/A"))
				s.Require().FileExists(issue538SnapshotFile(name, "A"))
				s.Require().False(s.volumeExists(name + "/T"))
				s.Require().NoFileExists(issue538SnapshotFile(name, "T"))
			})
		})
	}
}

// TestIssue538VolumeRefreshMissingTarget checks cleanup after the receive has succeeded.
func (s *issue525Suite) TestIssue538VolumeRefreshMissingTarget() {
	s.setupDirPool()
	s.realStorage(func() {
		name := "issue538-missing"
		s.Require().False(s.volumeExists(name))
		op, src, header := s.startSink538(name, true, false, nil)
		s.Require().Empty(header.GetSnapshots())
		s.Require().Empty(header.GetSnapshotNames())
		s.Require().NoError(src.sendData(issue525Size))
		ack, err := src.readAck()
		s.Require().NoError(err)
		s.Require().True(ack.GetSuccess(), ack.GetMessage())
		s.Require().True(s.volumeExists(name))

		src.fail()
		s.Require().ErrorContains(s.waitOp(op), issue525SourceError)
		src.closeNormally()
		s.Require().False(s.volumeExists(name))
		s.Require().NoFileExists(issue525VolumeFile(name))
	})
}
