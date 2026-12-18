package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

type customVolumeRefreshAPITestSuite struct {
	daemonTestSuite
}

func TestCustomVolumeRefreshAPI(t *testing.T) {
	suite.Run(t, &customVolumeRefreshAPITestSuite{})
}

// customVolumeRefreshAPIInstance is an instance using the refreshed volume, running or not.
type customVolumeRefreshAPIInstance struct {
	instance.Instance

	running bool
}

// IsRunning returns whether the instance runs.
func (i *customVolumeRefreshAPIInstance) IsRunning() bool {
	return i.running
}

// TestCustomVolumeRefreshRunningConsumer checks that a refresh into a volume used by a running instance is refused before any operation exists.
func (s *customVolumeRefreshAPITestSuite) TestCustomVolumeRefreshRunningConsumer() {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		localName, err := tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		for _, name := range []string{"src", "dst"} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "c1", Node: localName, Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"data": {"type": "disk", "pool": daemonTestSuiteDefaultStoragePool, "source": "dst", "path": "/mnt"}})
		if err != nil {
			return err
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
	})
	s.Require().NoError(err)

	running := false
	previousLoad := instance.Load
	instance.Load = func(st *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		return &customVolumeRefreshAPIInstance{running: running}, nil
	}

	defer func() { instance.Load = previousLoad }()

	wantError := fmt.Sprintf("Cannot refresh custom volume %q in project %q on pool %q while it is used by running instance %q in project %q", "dst", api.ProjectDefaultName, daemonTestSuiteDefaultStoragePool, "c1", api.ProjectDefaultName)

	cases := []struct {
		name     string
		running  bool
		source   api.StorageVolumeSource
		wantCode int
	}{
		{name: "copy running", running: true, source: api.StorageVolumeSource{Type: "copy", Name: "src", Refresh: true}, wantCode: http.StatusConflict},
		{name: "migration running", running: true, source: api.StorageVolumeSource{Type: "migration", Mode: "push", Refresh: true}, wantCode: http.StatusConflict},
		{name: "copy stopped", source: api.StorageVolumeSource{Type: "copy", Name: "src", Refresh: true}, wantCode: http.StatusAccepted},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			require := s.Require()
			running = tc.running

			body, err := json.Marshal(api.StorageVolumesPost{Name: "dst", Type: "custom", Source: tc.source})
			require.NoError(err)

			req := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/1.0/storage-pools/%s/volumes", daemonTestSuiteDefaultStoragePool), bytes.NewReader(body))
			req.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
			ctx := context.WithValue(req.Context(), request.CtxUsername, "test")
			ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
			req = req.WithContext(ctx)

			before := operations.Clone()
			resp := storagePoolVolumesPost(s.d, req)

			var newOps []*operations.Operation
			for id, op := range operations.Clone() {
				_, ok := before[id]
				if !ok {
					newOps = append(newOps, op)
				}
			}

			// Check the code before rendering: rendering an operation response starts it.
			require.Equal(tc.wantCode, resp.Code())

			recorder := httptest.NewRecorder()
			if tc.wantCode == http.StatusConflict {
				require.Empty(newOps)

				err = resp.Render(recorder)
				require.NoError(err)

				var result api.Response
				err = json.NewDecoder(recorder.Body).Decode(&result)
				require.NoError(err)
				require.Equal(wantError, result.Error)
				return
			}

			require.Len(newOps, 1)

			err = resp.Render(recorder)
			require.NoError(err)

			waitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			require.NoError(newOps[0].Wait(waitCtx))
		})
	}
}
