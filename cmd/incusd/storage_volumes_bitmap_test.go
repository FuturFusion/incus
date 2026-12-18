package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
)

type storageVolumeBitmapTestSuite struct {
	daemonTestSuite
}

func TestStorageVolumeBitmap(t *testing.T) {
	suite.Run(t, &storageVolumeBitmapTestSuite{})
}

// TestStorageProject checks that the volume bitmap handlers look a volume up in the project that stores it.
func (s *storageVolumeBitmapTestSuite) TestStorageProject() {
	st := s.d.State()
	ctx := context.Background()

	// A dir pool, so that the handlers can load the volume records when MockMode is off.
	poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated("dirpool")
		if err != nil {
			return err
		}

		// A project that uses the default project's custom volumes, and one with its own.
		for name, ownVolumes := range map[string]string{"shared": "false", "own": "true"} {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
			if err != nil {
				return err
			}

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": ownVolumes})
			if err != nil {
				return err
			}
		}

		nodeName, err := tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		// Stopped VMs shared/v1 with vol1 (stored in the default project) and own/v2 with vol2.
		for _, vm := range []struct{ projectName, name, volumeProjectName, volumeName string }{
			{projectName: "shared", name: "v1", volumeProjectName: api.ProjectDefaultName, volumeName: "vol1"},
			{projectName: "own", name: "v2", volumeProjectName: "own", volumeName: "vol2"},
		} {
			_, err = tx.CreateStoragePoolVolume(ctx, vm.volumeProjectName, vm.volumeName, "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())
			if err != nil {
				return err
			}

			instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: vm.projectName, Name: vm.name, Node: nodeName, Type: instancetype.VM, Architecture: osarch.ARCH_64BIT_INTEL_X86, CreationDate: time.Now()})
			if err != nil {
				return err
			}

			devices, err := dbCluster.APIToDevices(map[string]map[string]string{
				"root": {"type": "disk", "pool": "dirpool", "path": "/"},
				"data": {"type": "disk", "pool": "dirpool", "source": vm.volumeName},
			})
			if err != nil {
				return err
			}

			err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, devices)
			if err != nil {
				return err
			}
		}

		_, err = tx.CreateStoragePoolVolume(ctx, "shared", "v1", "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())

		return err
	})
	s.Require().NoError(err)

	// Each handler refuses a stopped instance only after finding the volume and its instance.
	handlers := []struct {
		name       string
		method     string
		bitmapName string
		handler    func(*Daemon, *http.Request) response.Response
		notRunning string
	}{
		{name: "list", method: http.MethodGet, handler: storagePoolVolumeTypeBitmapsGet, notRunning: "Listing bitmaps requires the instance to be running"},
		{name: "create", method: http.MethodPost, handler: storagePoolVolumeTypeBitmapsPost, notRunning: "Creating bitmaps requires the instance to be running"},
		{name: "get", method: http.MethodGet, bitmapName: "bitmap0", handler: storagePoolVolumeTypeBitmapGet, notRunning: "Listing bitmap requires the instance to be running"},
		{name: "delete", method: http.MethodDelete, bitmapName: "bitmap0", handler: storagePoolVolumeTypeBitmapDelete, notRunning: "Deleting bitmaps requires the instance to be running"},
	}

	cases := []struct {
		name       string
		project    string
		target     string
		volumeType string
		volumeName string
		wantCode   int
		wantError  string
	}{
		{name: "shared-project-custom", project: "shared", volumeType: "custom", volumeName: "vol1"},
		{name: "shared-project-custom-local-target", project: "shared", target: st.ServerName, volumeType: "custom", volumeName: "vol1"},
		{name: "own-project-custom", project: "own", volumeType: "custom", volumeName: "vol2"},
		{name: "default-project-custom", project: api.ProjectDefaultName, volumeType: "custom", volumeName: "vol1"},
		{name: "shared-project-vm", project: "shared", volumeType: "virtual-machine", volumeName: "v1"},
		{name: "missing-project", project: "missing", volumeType: "custom", volumeName: "vol1", wantCode: http.StatusNotFound, wantError: `Failed to load project "missing": Project not found`},
	}

	// The dir pool is only a real pool when MockMode is off.
	call := func(handler func(*Daemon, *http.Request) response.Response, req *http.Request) response.Response {
		mockMode := s.d.os.MockMode
		s.d.os.MockMode = false
		defer func() { s.d.os.MockMode = mockMode }()

		return handler(s.d, req)
	}

	for _, h := range handlers {
		for _, c := range cases {
			s.Run(h.name+"-"+c.name, func() {
				require := s.Require()

				requestURL := fmt.Sprintf("/1.0/storage-pools/dirpool/volumes/%s/%s/bitmaps", c.volumeType, c.volumeName)
				if h.bitmapName != "" {
					requestURL += "/" + h.bitmapName
				}

				query := url.Values{"project": []string{c.project}}
				if c.target != "" {
					query.Set("target", c.target)
				}

				req := httptest.NewRequest(h.method, requestURL+"?"+query.Encode(), nil)
				req.SetPathValue("poolName", "dirpool")
				req.SetPathValue("type", c.volumeType)
				req.SetPathValue("volumeName", c.volumeName)
				if h.bitmapName != "" {
					req.SetPathValue("bitmapName", h.bitmapName)
				}

				recorder := httptest.NewRecorder()
				require.NoError(call(h.handler, req).Render(recorder))

				var result api.Response
				require.NoError(json.NewDecoder(recorder.Body).Decode(&result))

				wantCode := c.wantCode
				wantError := c.wantError
				if wantCode == 0 {
					wantCode = http.StatusBadRequest
					wantError = h.notRunning
				}

				s.Equal(wantCode, recorder.Code)
				s.Equal(api.ErrorResponse, result.Type)
				s.Equal(wantCode, result.Code)
				s.Equal(wantError, result.Error)
			})
		}
	}
}
