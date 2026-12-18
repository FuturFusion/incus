package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type backupRenameTestSuite struct {
	daemonTestSuite
}

// TestBackupRename runs the stored backup rename tests.
func TestBackupRename(t *testing.T) {
	suite.Run(t, &backupRenameTestSuite{})
}

// checkRenames runs the rename requests against an owner whose backups "backup0" and "backup1" have archives and "backup2" has none.
func (s *backupRenameTestSuite) checkRenames(owner string, post func(newName string) response.Response, path func(name string) string, lookup func(name string) (int, error)) {
	ids := map[string]int{}
	for _, name := range []string{"backup0", "backup1", "backup2"} {
		id, err := lookup(owner + "/" + name)
		s.Req.NoError(err)
		ids[name] = id
	}

	for _, name := range []string{"backup0", "backup1"} {
		fullName := owner + "/" + name
		s.Req.NoError(os.MkdirAll(filepath.Dir(path(fullName)), 0o700))
		s.Req.NoError(os.WriteFile(path(fullName), []byte(fullName), 0o600))
	}

	// requireUnchanged requires every record under its name and both archives with their own content.
	requireUnchanged := func() {
		for name, id := range ids {
			gotID, err := lookup(owner + "/" + name)
			s.Require().NoError(err)
			s.Require().Equal(id, gotID)
		}

		for _, name := range []string{"backup0", "backup1"} {
			content, err := os.ReadFile(path(owner + "/" + name))
			s.Require().NoError(err)
			s.Require().Equal(owner+"/"+name, string(content))
		}

		s.Require().NoFileExists(path(owner + "/backup2"))
	}

	// accept renders an accepted request and waits for its operation.
	accept := func(resp response.Response) {
		s.Require().Equal(http.StatusAccepted, resp.Code(), resp.String())
		op, err := operations.OperationGetInternal(resp.String())
		s.Require().NoError(err)
		s.Require().NoError(resp.Render(httptest.NewRecorder()))

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		s.Require().NoError(op.Wait(ctx))
	}

	for _, test := range []struct{ name, newName string }{{"existing_backup", "backup1"}, {"missing_destination_archive", "backup2"}} {
		s.Run(test.name, func() {
			resp := post(test.newName)
			s.Require().Equal(http.StatusConflict, resp.Code())

			recorder := httptest.NewRecorder()
			s.Require().NoError(resp.Render(recorder))
			s.Require().Equal(http.StatusConflict, recorder.Code)

			var result api.Response
			s.Require().NoError(json.NewDecoder(recorder.Body).Decode(&result))
			s.Require().Equal(api.ErrorResponse, result.Type)
			s.Require().Equal(http.StatusConflict, result.Code)
			s.Require().Equal(`Backup "`+owner+"/"+test.newName+`" already exists`, result.Error)
			s.Require().Empty(result.Operation)
			requireUnchanged()
		})
	}

	s.Run("same_name", func() {
		accept(post("backup0"))
		requireUnchanged()
	})

	s.Run("free_name", func() {
		accept(post("backup3"))

		id, err := lookup(owner + "/backup3")
		s.Require().NoError(err)
		s.Require().Equal(ids["backup0"], id)

		_, err = lookup(owner + "/backup0")
		s.Require().True(api.StatusErrorCheck(err, http.StatusNotFound), err)

		content, err := os.ReadFile(path(owner + "/backup3"))
		s.Require().NoError(err)
		s.Require().Equal(owner+"/backup0", string(content))
		s.Require().NoFileExists(path(owner + "/backup0"))

		content, err = os.ReadFile(path(owner + "/backup1"))
		s.Require().NoError(err)
		s.Require().Equal(owner+"/backup1", string(content))

		for _, name := range []string{"backup1", "backup2"} {
			id, err := lookup(owner + "/" + name)
			s.Require().NoError(err)
			s.Require().Equal(ids[name], id)
		}

		s.Require().NoFileExists(path(owner + "/backup2"))
	})
}

// TestInstanceBackupRenameHTTP checks that an instance backup rename onto a name in use is refused before anything changes.
func (s *backupRenameTestSuite) TestInstanceBackupRenameHTTP() {
	st := s.d.State()

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c1", Devices: deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}}}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"c1/backup0", "c1/backup1", "c1/backup2"} {
			err := tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: inst.ID(), Name: name, CreationDate: time.Now()})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)

	post := func(newName string) response.Response {
		req := httptest.NewRequest(http.MethodPost, "/1.0/instances/c1/backups/backup0", strings.NewReader(`{"name": "`+newName+`"}`))
		req.SetPathValue("name", "c1")
		req.SetPathValue("backupName", "backup0")

		return instanceBackupPost(s.d, req)
	}

	path := func(name string) string {
		return internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, name))
	}

	lookup := func(name string) (int, error) {
		var backup db.InstanceBackup
		err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			backup, err = tx.GetInstanceBackup(ctx, api.ProjectDefaultName, name)
			return err
		})

		return backup.ID, err
	}

	s.checkRenames("c1", post, path, lookup)
}

// TestVolumeBackupRenameHTTP checks that a custom volume backup rename onto a name in use is refused before anything changes.
func (s *backupRenameTestSuite) TestVolumeBackupRenameHTTP() {
	st := s.d.State()

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		for _, name := range []string{"v/backup0", "v/backup1", "v/backup2"} {
			err := tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: name, CreationDate: time.Now()})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)

	post := func(newName string) response.Response {
		req := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+daemonTestSuiteDefaultStoragePool+"/volumes/custom/v/backups/backup0", strings.NewReader(`{"name": "`+newName+`"}`))
		req.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
		req.SetPathValue("type", "custom")
		req.SetPathValue("volumeName", "v")
		req.SetPathValue("backupName", "backup0")

		return storagePoolVolumeTypeCustomBackupPost(s.d, req)
	}

	path := func(name string) string {
		return internalUtil.VarPath("backups", "custom", daemonTestSuiteDefaultStoragePool, project.StorageVolume(api.ProjectDefaultName, name))
	}

	lookup := func(name string) (int, error) {
		var backup db.StoragePoolVolumeBackup
		err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			backup, err = tx.GetStoragePoolVolumeBackup(ctx, api.ProjectDefaultName, daemonTestSuiteDefaultStoragePool, name)
			return err
		})

		return backup.ID, err
	}

	s.checkRenames("v", post, path, lookup)
}
