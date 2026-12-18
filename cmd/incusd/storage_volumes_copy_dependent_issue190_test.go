package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
)

// issue190Post sends a request to a storage volume handler with the path values and waits for its operation.
func (s *issue190Suite) issue190Post(handler func(*Daemon, *http.Request) response.Response, url string, body any, pathValues map[string]string) (int, error) {
	data, err := json.Marshal(body)
	s.Require().NoError(err)
	req := httptest.NewRequest(http.MethodPost, url, bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range pathValues {
		req.SetPathValue(k, v)
	}

	ctx := context.WithValue(req.Context(), request.CtxUsername, "test")
	ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
	req = req.WithContext(ctx)

	restore := s.realStorage()
	defer restore()

	resp := handler(s.d, req)
	if resp.Code() != http.StatusAccepted {
		return resp.Code(), nil
	}

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().NoError(resp.Render(httptest.NewRecorder()))
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	return resp.Code(), op.Wait(waitCtx)
}

// TestVolumeCopyDropsDependent checks that a standalone copy of a dependent volume is a normal volume.
func (s *issue190Suite) TestVolumeCopyDropsDependent() {
	tests := []struct {
		name   string
		source string
		config map[string]string
		mark   string
	}{
		// The client sends the source's config, raw API clients such as Aether send none.
		{name: "client-config", source: "v1", config: map[string]string{"dependent": "true", "user.mark": "client"}, mark: "client"},
		{name: "no-config", source: "v1", mark: "v1"},
		{name: "no-config-snapshot", source: "v1/s1", mark: "s1"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			s.TearDownTest()
			s.SetupTest()
			require := s.Require()
			poolID := s.dirPool("dpool", nil)
			s.customVolume(api.ProjectDefaultName, "dpool", poolID, "v1", map[string]string{"dependent": "true", "user.mark": "v1"}, map[string]map[string]string{"s0": {"user.mark": "s0"}, "s1": {"dependent": "true", "user.mark": "s1"}})

			payload := api.StorageVolumesPost{
				Name:             "v6",
				Type:             "custom",
				ContentType:      "filesystem",
				StorageVolumePut: api.StorageVolumePut{Config: tt.config},
				Source:           api.StorageVolumeSource{Type: "copy", Name: tt.source, Pool: "dpool", VolumeOnly: tt.source != "v1"},
			}

			code, err := s.issue190Post(storagePoolVolumesPost, "/1.0/storage-pools/dpool/volumes", payload, map[string]string{"poolName": "dpool"})
			require.Equal(http.StatusAccepted, code)
			require.NoError(err)

			config := s.volumeConfig(api.ProjectDefaultName, poolID, "v6")
			require.NotContains(config, "dependent")
			require.Equal(tt.mark, config["user.mark"])

			// The source keeps its flags, and a copy of its snapshots keeps each one's own.
			require.Equal("true", s.volumeConfig(api.ProjectDefaultName, poolID, "v1")["dependent"])
			require.NotContains(s.volumeConfig(api.ProjectDefaultName, poolID, "v1/s0"), "dependent")
			require.Equal("true", s.volumeConfig(api.ProjectDefaultName, poolID, "v1/s1")["dependent"])
			if tt.source == "v1" {
				require.NotContains(s.volumeConfig(api.ProjectDefaultName, poolID, "v6/s0"), "dependent")
				require.Equal("true", s.volumeConfig(api.ProjectDefaultName, poolID, "v6/s1")["dependent"])
			}

			// The copy takes direct snapshots like any other volume.
			code, err = s.issue190Post(storagePoolVolumeSnapshotsTypePost, "/1.0/storage-pools/dpool/volumes/custom/v6/snapshots", api.StorageVolumeSnapshotsPost{Name: "manual"}, map[string]string{"poolName": "dpool", "type": "custom", "volumeName": "v6"})
			require.Equal(http.StatusAccepted, code)
			require.NoError(err)
		})
	}
}
