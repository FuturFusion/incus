package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
)

type storageVolumeFileAccessTestSuite struct {
	daemonTestSuite
}

func TestStorageVolumeFileAccess(t *testing.T) {
	suite.Run(t, &storageVolumeFileAccessTestSuite{})
}

// TestVolumeTypes checks that the file and SFTP handlers refuse every volume type but custom, so they never serve a custom volume for another type's URL.
func (s *storageVolumeFileAccessTestSuite) TestVolumeTypes() {
	volumes := []struct {
		name        string
		volumeType  int
		contentType int
		wantCode    int
		wantError   string
	}{
		{
			name:        "container",
			volumeType:  db.StoragePoolVolumeTypeContainer,
			contentType: db.StoragePoolVolumeContentTypeFS,
			wantCode:    http.StatusBadRequest,
			wantError:   "Invalid storage volume type \"container\"",
		},
		{
			name:        "virtual-machine",
			volumeType:  db.StoragePoolVolumeTypeVM,
			contentType: db.StoragePoolVolumeContentTypeBlock,
			wantCode:    http.StatusBadRequest,
			wantError:   "Invalid storage volume type \"virtual-machine\"",
		},
		{
			name:        "image",
			volumeType:  db.StoragePoolVolumeTypeImage,
			contentType: db.StoragePoolVolumeContentTypeFS,
			wantCode:    http.StatusBadRequest,
			wantError:   "Invalid storage volume type \"image\"",
		},
		// The mock pool stops custom requests at the volume record load, past the type guard and the forward lookup.
		{
			name:        "custom",
			volumeType:  db.StoragePoolVolumeTypeCustom,
			contentType: db.StoragePoolVolumeContentTypeFS,
			wantCode:    http.StatusInternalServerError,
			wantError:   "Pool is not a backend",
		},
	}

	// A volume record named c1 of every type, so the typed forward lookup finds each URL's volume.
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, volume := range volumes {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c1", "", volume.volumeType, poolID, nil, volume.contentType, time.Now())
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	operations := []struct {
		path    string
		method  string
		handler func(*Daemon, *http.Request) response.Response
	}{
		{path: "files", method: http.MethodGet, handler: storagePoolVolumeTypeFileHandler},
		{path: "files", method: http.MethodHead, handler: storagePoolVolumeTypeFileHandler},
		{path: "files", method: http.MethodPost, handler: storagePoolVolumeTypeFileHandler},
		{path: "files", method: http.MethodDelete, handler: storagePoolVolumeTypeFileHandler},
		{path: "sftp", method: http.MethodGet, handler: storagePoolVolumeTypeSFTPHandler},
	}

	for _, operation := range operations {
		for _, volume := range volumes {
			s.Run(operation.path+" "+operation.method+" "+volume.name, func() {
				require := s.Require()
				requestURL := fmt.Sprintf("/1.0/storage-pools/%s/volumes/%s/c1/%s?project=%s", daemonTestSuiteDefaultStoragePool, volume.name, operation.path, api.ProjectDefaultName)
				if operation.path == "files" {
					requestURL += "&path=/"
				}

				req := httptest.NewRequest(operation.method, requestURL, nil)
				req.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
				req.SetPathValue("type", volume.name)
				req.SetPathValue("volumeName", "c1")
				if operation.path == "sftp" {
					req.Header.Set("Upgrade", "sftp")
				}

				resp := operation.handler(s.d, req)
				recorder := httptest.NewRecorder()
				err := resp.Render(recorder)
				require.NoError(err)

				var result api.Response
				err = json.NewDecoder(recorder.Body).Decode(&result)
				require.NoError(err)
				require.Equal(volume.wantCode, recorder.Code)
				require.Equal(api.ErrorResponse, result.Type)
				require.Equal(volume.wantCode, result.Code)
				require.Equal(volume.wantError, result.Error)
			})
		}
	}
}
