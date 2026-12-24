package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/util"
)

// TestBackupImportCountsImportedOnce checks that the late checks of a backup import count the imported instance once.
func (s *containerTestSuite) TestBackupImportCountsImportedOnce() {
	ctx := context.Background()
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.StoragePoolCreated("dirpool")
	})
	s.Req.NoError(err)

	for _, dir := range []string{"containers", "containers-snapshots"} {
		s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", "dirpool", dir), 0o711))
	}

	arch, err := osarch.ArchitectureGetLocal()
	s.Req.NoError(err)

	// backupTarball builds an uncompressed backup of the container name on the dir pool.
	backupTarball := func(name string, memory string) []byte {
		config := map[string]string{}
		if memory != "" {
			config["limits.memory"] = memory
		}

		conf := backupConfig.Config{
			Container: &api.Instance{
				InstancePut: api.InstancePut{
					Architecture: arch,
					Config:       config,
					Devices:      map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "dirpool"}},
					Profiles:     []string{"default"},
				},
				ExpandedConfig: map[string]string{"user.backup": "true"},
				Name:           name,
				Type:           string(api.InstanceTypeContainer),
			},
			Pool:   &api.StoragePool{Name: "dirpool", Driver: "dir"},
			Volume: &api.StorageVolume{Name: name, Type: "container"},
		}

		optimized := false
		index := backup.Info{Name: name, Backend: "dir", Pool: "dirpool", OptimizedStorage: &optimized, OptimizedHeader: &optimized, Type: backup.TypeContainer, Config: &conf}

		indexYaml, err := yaml.Dump(&index, yaml.WithV2Defaults())
		s.Require().NoError(err)

		confYaml, err := yaml.Dump(&conf, yaml.WithV2Defaults())
		s.Require().NoError(err)

		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		for _, dir := range []string{"backup/", "backup/container/", "backup/container/rootfs/"} {
			s.Require().NoError(tw.WriteHeader(&tar.Header{Name: dir, Typeflag: tar.TypeDir, Mode: 0o755, ModTime: time.Now()}))
		}

		for _, file := range []struct {
			name string
			data []byte
		}{{"backup/index.yaml", indexYaml}, {"backup/container/backup.yaml", confYaml}} {
			s.Require().NoError(tw.WriteHeader(&tar.Header{Name: file.name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(file.data)), ModTime: time.Now()}))
			_, err := tw.Write(file.data)
			s.Require().NoError(err)
		}

		s.Require().NoError(tw.Close())

		return buf.Bytes()
	}

	// importBackup runs a backup import on the dir pool and returns the response code and the import's error.
	importBackup := func(projectName string, tarball []byte, name string, config string) (int, error) {
		mockMode := s.d.os.MockMode
		runWrapper := archive.RunWrapper
		s.d.os.MockMode = false
		archive.RunWrapper = nil
		defer func() {
			s.d.os.MockMode = mockMode
			archive.RunWrapper = runWrapper
		}()

		req := httptest.NewRequest(http.MethodPost, "/1.0/instances?project="+projectName, nil)
		req = req.WithContext(context.WithValue(context.WithValue(req.Context(), request.CtxUsername, "root"), request.CtxProtocol, "unix"))
		resp := createFromBackup(st, req, projectName, bytes.NewReader(tarball), "", name, config, "")
		if resp.Code() != http.StatusAccepted {
			recorder := httptest.NewRecorder()
			err := resp.Render(recorder)
			if err != nil {
				return 0, err
			}

			result := api.Response{}
			err = json.NewDecoder(recorder.Body).Decode(&result)
			if err != nil {
				return 0, err
			}

			return recorder.Code, errors.New(result.Error)
		}

		op, err := operations.OperationGetInternal(resp.String())
		if err != nil {
			return 0, err
		}

		err = resp.Render(httptest.NewRecorder())
		if err != nil {
			return 0, err
		}

		waitCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()

		return http.StatusAccepted, op.Wait(waitCtx)
	}

	memoryErr := `Failed checking if instance creation allowed: Reached maximum aggregate value "4GiB" for "limits.memory" in project %q`

	tests := []struct {
		name           string
		config         map[string]string
		backupName     string
		backupMemory   string
		snapshot       bool
		snapshotMemory string
		existing       bool
		nameOverride   string
		configOverride string
		wantCode       int
		wantErr        string
	}{
		{name: "instances-at-limit", config: map[string]string{"limits.instances": "1"}},
		{name: "containers-at-limit", config: map[string]string{"limits.containers": "1"}},
		{name: "memory-fits-once", config: map[string]string{"limits.memory": "4GiB"}, backupMemory: "3GiB"},
		{name: "snapshot-at-limit", config: map[string]string{"limits.instances": "1"}, snapshot: true},
		{name: "snapshot-memory-once", config: map[string]string{"limits.memory": "4GiB", "limits.instances": "2"}, backupMemory: "2GiB", snapshot: true, snapshotMemory: "3GiB"},
		{name: "room", config: map[string]string{"limits.instances": "2"}},
		{name: "snapshot-over-memory", config: map[string]string{"limits.memory": "4GiB", "limits.instances": "2"}, backupMemory: "2GiB", snapshot: true, snapshotMemory: "8GiB", wantErr: memoryErr},
		{name: "restricted-override", config: map[string]string{"restricted": "true"}, configOverride: "security.nesting=true", wantErr: `Failed importing backup: Failed checking if instance creation allowed: Invalid value "true" for config "security.nesting" on container "c1" of project %q: Container nesting is forbidden`},
		{name: "early-count-rejection", config: map[string]string{"limits.instances": "1"}, backupName: "c0", existing: true, nameOverride: "c1", wantCode: http.StatusInternalServerError, wantErr: `Reached maximum number of instances in project %q`},
	}

	for i, test := range tests {
		s.Run(test.name, func() {
			projectName := fmt.Sprintf("p%d", i)

			err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				projectID, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: projectName})
				if err != nil {
					return err
				}

				err = cluster.CreateProjectConfig(ctx, tx.Tx(), projectID, test.config)
				if err != nil {
					return err
				}

				if test.existing {
					_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: projectName, Name: "c0", Type: instancetype.Container, Architecture: 1, Node: st.ServerName})
					if err != nil {
						return err
					}
				}

				if !test.snapshot {
					return nil
				}

				snapshotConfig := ""
				if test.snapshotMemory != "" {
					snapshotConfig = fmt.Sprintf("INSERT INTO instances_snapshots_config (instance_snapshot_id, key, value) SELECT id, 'limits.memory', '%s' FROM instances_snapshots WHERE instance_id = NEW.id AND name = 'snap0';", test.snapshotMemory)
				}

				// The import records the instance, then the trigger records a snapshot of it.
				_, err = tx.Tx().ExecContext(ctx, fmt.Sprintf("CREATE TRIGGER backup_limits_snapshot_%d AFTER INSERT ON instances WHEN NEW.project_id = %d AND NEW.name = 'c1' BEGIN INSERT INTO instances_snapshots (instance_id, name, creation_date, stateful, description) VALUES (NEW.id, 'snap0', 0, 0, ''); %s END", i, projectID, snapshotConfig))

				return err
			})
			s.Require().NoError(err)

			backupName := test.backupName
			if backupName == "" {
				backupName = "c1"
			}

			code, err := importBackup(projectName, backupTarball(backupName, test.backupMemory), test.nameOverride, test.configOverride)

			var exists, existingKept bool
			var snapshots int
			err2 := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, err := tx.GetInstanceID(ctx, projectName, "c1")
				exists = err == nil
				snapshots = 0
				if exists {
					err = tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM instances_snapshots WHERE instance_id = ?", id).Scan(&snapshots)
					if err != nil {
						return err
					}
				}

				_, err = tx.GetInstanceID(ctx, projectName, "c0")
				existingKept = err == nil

				return nil
			})
			s.Require().NoError(err2)

			volumeExists := util.PathExists(internalUtil.VarPath("storage-pools", "dirpool", "containers", project.Instance(projectName, "c1")))

			wantCode := test.wantCode
			if wantCode == 0 {
				wantCode = http.StatusAccepted
			}

			s.Equal(wantCode, code)
			if test.wantErr == "" {
				s.NoError(err)
				s.True(exists)
				s.True(volumeExists)
				if test.snapshot {
					s.Equal(1, snapshots)
				}
			} else {
				s.EqualError(err, fmt.Sprintf(test.wantErr, projectName))
				s.False(exists)
				s.False(volumeExists)
			}

			s.Equal(test.existing, existingKept)
		})
	}
}
