package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

type issue636Suite struct {
	daemonTestSuite
}

// TestIssue636VolumeInUse runs the issue 636 tests.
func TestIssue636VolumeInUse(t *testing.T) {
	suite.Run(t, &issue636Suite{})
}

// TestRenameOrMoveRefused checks that the rename or move of a custom volume in use is refused as a conflict and changes nothing.
func (s *issue636Suite) TestRenameOrMoveRefused() {
	ctx := context.Background()
	st := s.d.State()

	otherPoolID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "other", "", "mock", map[string]string{})
	s.Req.NoError(err)

	var poolID int64
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		poolID, err = tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, name := range []string{"attached", "backups"} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		localName, err := tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: localName, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "attached", "path": "/mnt"}})
		if err != nil {
			return err
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
	})
	s.Req.NoError(err)

	err = st.DB.Node.Transaction(ctx, func(_ context.Context, tx *db.NodeTx) error {
		return tx.UpdateConfig(map[string]string{"storage.backups_volume": daemonTestSuiteDefaultStoragePool + "/backups"})
	})
	s.Req.NoError(err)

	previousLoad := instance.Load
	instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		return &customVolumeRefreshAPIInstance{running: true}, nil
	}

	defer func() { instance.Load = previousLoad }()

	for _, tt := range []struct {
		name       string
		volume     string
		body       string
		targetPool int64
		wantCode   int
		want       string
	}{
		{name: "rename, running instance", volume: "attached", body: `{"name": "new"}`, targetPool: poolID, wantCode: http.StatusConflict, want: "Volume is still in use by running instances"},
		{name: "move, running instance", volume: "attached", body: `{"name": "new", "pool": "other"}`, targetPool: otherPoolID, wantCode: http.StatusConflict, want: "Volume is still in use by running instances"},
		{name: "rename, used by the daemon", volume: "backups", body: `{"name": "new"}`, targetPool: poolID, wantCode: http.StatusForbidden, want: "Volume is used by Incus itself"},
	} {
		s.Run(tt.name, func() {
			require := s.Require()

			r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+daemonTestSuiteDefaultStoragePool+"/volumes/custom/"+tt.volume, strings.NewReader(tt.body))
			r.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
			r.SetPathValue("type", "custom")
			r.SetPathValue("volumeName", tt.volume)

			w := httptest.NewRecorder()
			err := storagePoolVolumePost(s.d, r.WithContext(context.WithValue(r.Context(), request.CtxProtocol, "unix"))).Render(w)
			require.NoError(err)
			require.Equal(tt.wantCode, w.Code, w.Body.String())

			var result api.Response
			err = json.NewDecoder(w.Body).Decode(&result)
			require.NoError(err)
			require.Equal(http.StatusConflict, result.Code)
			require.Equal(tt.want, result.Error)

			err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, tt.volume, true)
				require.NoError(err)

				_, err = tx.GetStoragePoolVolume(ctx, tt.targetPool, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "new", true)
				require.True(api.StatusErrorCheck(err, http.StatusNotFound), "the new name exists: %v", err)

				return nil
			})
			require.NoError(err)
		})
	}
}
