package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue832Disk returns a dependent disk of the volume source on pool "srcpool".
func issue832Disk(source string, path string) deviceConfig.Device {
	return deviceConfig.Device{"type": "disk", "path": path, "pool": "srcpool", "source": source, "dependent": "true"}
}

// issue832Rsync is issue190Rsync refusing to copy the content of the volume v2.
const issue832Rsync = `#!/bin/sh
eval "src=\${$(($# - 1))}"
eval "dst=\${$#}"
case "$src" in */custom/default_v2/) echo "issue832: refused copying v2" >&2; exit 23;; esac
mkdir -p "$dst" && cp -a "$src". "$dst"/
`

// issue832Records returns the names of the volume and volume snapshot records on pool "srcpool".
func (s *issue190Suite) issue832Records(poolID int64) []string {
	var names []string
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		rows, err := tx.Tx().QueryContext(ctx, "SELECT name FROM storage_volumes_all WHERE storage_pool_id = ? ORDER BY name", poolID)
		if err != nil {
			return err
		}

		defer func() { _ = rows.Close() }()

		for rows.Next() {
			var name string
			err = rows.Scan(&name)
			if err != nil {
				return err
			}

			names = append(names, name)
		}

		return rows.Err()
	})
	s.Require().NoError(err)

	return names
}

// issue832Files returns every path on pool "srcpool" with the checksum of each file.
func (s *issue190Suite) issue832Files() map[string]string {
	root := internalUtil.VarPath("storage-pools", "srcpool")
	files := map[string]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}

		files[rel] = "dir"
		if entry.Type().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}

			sum := sha256.Sum256(data)
			files[rel] = hex.EncodeToString(sum[:])
		}

		return nil
	})
	s.Require().NoError(err)

	return files
}

// TestIssue832FailedCopyLeavesNothing checks that a local copy with snapshots whose second dependent disk fails leaves no volume or record of the copy, and keeps the source and the other volumes.
func (s *issue190Suite) TestIssue832FailedCopyLeavesNothing() {
	for _, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		// The second disk fails: "taken", its new name is an existing volume's; "blocked", a file holds its path; "partial", the copy of its content after its snapshot.
		// "orphan": a root volume record of the copy's name exists without its volume. "none": the copy succeeds.
		for _, failure := range []string{"taken", "blocked", "partial", "orphan", "none"} {
			s.Run(instType.String()+"/"+failure, func() {
				s.TearDownTest()
				s.SetupTest()
				req := s.Require()
				st := s.issue708State()
				poolID := s.dirPool("srcpool", nil)
				for _, dir := range []string{"virtual-machines", "virtual-machines-snapshots"} {
					req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", "srcpool", dir), 0o711))
				}

				restoreStorage := s.realStorage()
				defer restoreStorage()

				// The source c1 with the snapshot s0, holding the dependent volumes v1 and v2, each with its snapshot s0.
				var src instance.Instance
				if instType == instancetype.VM {
					src = s.issue708Instance(instType, "c1", nil, time.Time{})
					s.issue708Instance(instType, "c1/s0", src, time.Time{})
				} else {
					src = s.container(api.ProjectDefaultName, "c1", "srcpool", poolID, nil, nil, true)
					s.snapshot("c1", "s0", "srcpool", poolID, nil)
				}

				dependent := map[string]string{"dependent": "true"}
				for _, name := range []string{"v1", "v2"} {
					s.customVolume(api.ProjectDefaultName, "srcpool", poolID, name, dependent, map[string]map[string]string{"s0": dependent})
				}

				devices := issue708Devices()
				devices["data"] = issue832Disk("v1", "/mnt/a")
				devices["data2"] = issue832Disk("v2", "/mnt/b")
				err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
					if err != nil {
						return err
					}

					return dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(src.ID()), dbDevices)
				})
				req.NoError(err)
				src, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, "c1")
				req.NoError(err)

				// A volume that has nothing to do with the copy, and in the "taken" case the volume named w2.
				s.customVolume(api.ProjectDefaultName, "srcpool", poolID, "other", nil, nil)
				if failure == "taken" {
					s.customVolume(api.ProjectDefaultName, "srcpool", poolID, "w2", map[string]string{"user.mark": "taken"}, nil)
				}

				if failure == "blocked" {
					s.write(internalUtil.VarPath("storage-pools", "srcpool", "custom", "default_w2"), "blocker")
				}

				if failure == "orphan" {
					volType, contentType := db.StoragePoolVolumeTypeContainer, db.StoragePoolVolumeContentTypeFS
					if instType == instancetype.VM {
						volType, contentType = db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock
					}

					err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
						_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c2", "", volType, poolID, map[string]string{}, contentType, time.Now().UTC())
						return err
					})
					req.NoError(err)
				}

				records := s.issue832Records(poolID)
				files := s.issue832Files()

				if failure == "partial" {
					bin := s.T().TempDir()
					req.NoError(os.WriteFile(filepath.Join(bin, "rsync"), []byte(issue832Rsync), 0o755))
					s.T().Setenv("PATH", bin+":"+os.Getenv("PATH"))
				}

				// The copy c2 names its dependent volumes w1 and w2.
				target := issue708Devices()
				target["data"] = issue832Disk("w1", "/mnt/a")
				target["data2"] = issue832Disk("w2", "/mnt/b")
				args := db.InstanceArgs{Type: instType, Name: "c2", Project: api.ProjectDefaultName, Devices: target}
				_, copyErr := instanceCreateAsCopy(st, instanceCreateAsCopyOpts{sourceInstance: src, targetInstance: args}, &operations.Operation{})

				if failure == "none" {
					req.NoError(copyErr)
					after := s.issue832Records(poolID)
					for _, name := range []string{"c2", "c2/s0", "w1", "w1/s0", "w2", "w2/s0"} {
						req.Contains(after, name)
					}

					return
				}

				// Nothing of the copy is left, the source and the other volumes are as they were.
				s.Equal(records, s.issue832Records(poolID), "volume records")
				s.Equal(files, s.issue832Files(), "files on the pool")
				for _, name := range []string{"c2", "c2/s0"} {
					_, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
					req.True(response.IsNotFoundError(err), name)
				}

				s.T().Logf("copy error: %v", copyErr)
				req.ErrorContains(copyErr, map[string]string{"orphan": `Error inserting volume "c2"`, "taken": `Error inserting volume "w2"`, "blocked": `custom/default_w2" already exists`, "partial": "issue832: refused copying v2"}[failure])
			})
		}
	}
}
