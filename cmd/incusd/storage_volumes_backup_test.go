package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

type storageVolumeBackupsTestSuite struct {
	daemonTestSuite
}

// TestStorageVolumeBackups runs the custom volume backup listing tests.
func TestStorageVolumeBackups(t *testing.T) {
	suite.Run(t, &storageVolumeBackupsTestSuite{})
}

// TestListTarget checks that the backup list of a custom volume goes to the target member and holds only that member's volume's backups.
func (s *storageVolumeBackupsTestSuite) TestListTarget() {
	st := s.d.State()

	// A volume "v" here and one on the offline member2, each with a backup.
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		member2, err := tx.CreateNode("member2", "192.0.2.2:8443")
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat("192.0.2.2:8443", time.Now().Add(-time.Hour))
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, backup := range []string{"other", "local"} {
			volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}

			err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: "v/" + backup, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			// Move the first volume to member2 before creating the local one.
			if backup == "other" {
				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id=? WHERE id=?", member2, volID)
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
	s.Req.NoError(err)

	list := func(target string) (int, api.Response) {
		req := httptest.NewRequest(http.MethodGet, "/1.0/storage-pools/"+daemonTestSuiteDefaultStoragePool+"/volumes/custom/v/backups?target="+target, nil)
		req.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
		req.SetPathValue("type", "custom")
		req.SetPathValue("volumeName", "v")

		recorder := httptest.NewRecorder()
		s.Req.NoError(storagePoolVolumeTypeCustomBackupsGet(s.d, req).Render(recorder))

		var result api.Response
		s.Req.NoError(json.NewDecoder(recorder.Body).Decode(&result))

		return recorder.Code, result
	}

	// The request goes to member2, which is offline.
	code, result := list("member2")
	s.Equal(http.StatusServiceUnavailable, code)
	s.Equal(`Cluster member "member2" is offline`, result.Error)

	// This member lists only its own volume's backup.
	code, result = list(st.ServerName)
	s.Req.Equal(http.StatusOK, code)

	var urls []string
	s.Req.NoError(json.Unmarshal(result.Metadata, &urls))
	s.Equal([]string{"/1.0/storage-pools/" + daemonTestSuiteDefaultStoragePool + "/volumes/custom/v/backups/local"}, urls)
}

// TestFullVolumeBackups checks that a volume's full state holds backups only for the custom volume of that name.
func (s *storageVolumeBackupsTestSuite) TestFullVolumeBackups() {
	st := s.d.State()

	// Instance volumes and custom volumes of the same names, each custom volume with a backup.
	volumeTypes := map[string]struct {
		instanceType instancetype.Type
		volumeType   int
		typeName     string
		contentType  int
	}{
		"c1": {instanceType: instancetype.Container, volumeType: db.StoragePoolVolumeTypeContainer, typeName: db.StoragePoolVolumeTypeNameContainer, contentType: db.StoragePoolVolumeContentTypeFS},
		"v1": {instanceType: instancetype.VM, volumeType: db.StoragePoolVolumeTypeVM, typeName: db.StoragePoolVolumeTypeNameVM, contentType: db.StoragePoolVolumeContentTypeBlock},
	}

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for name, types := range volumeTypes {
			_, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: name, Node: st.ServerName, Type: types.instanceType, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", types.volumeType, poolID, nil, types.contentType, time.Now())
			if err != nil {
				return err
			}

			volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}

			err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: name + "/backup0", CreationDate: time.Now()})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)

	for name, types := range volumeTypes {
		for _, volType := range []string{db.StoragePoolVolumeTypeNameCustom, types.typeName} {
			full, err := getVolumeFull(context.Background(), st, daemonTestSuiteDefaultStoragePool, api.StorageVolume{Name: name, Type: volType, Project: api.ProjectDefaultName})
			s.Req.NoError(err, volType)

			if volType == db.StoragePoolVolumeTypeNameCustom {
				s.Len(full.Backups, 1, name)
			} else {
				s.Empty(full.Backups, volType)
			}
		}
	}
}
