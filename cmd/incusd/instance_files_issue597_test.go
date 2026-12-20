package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/response"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/util"
)

// issue597Suite reads and writes files of a VM on a real dir pool.
type issue597Suite struct {
	daemonTestSuite
}

// TestIssue597InstanceFiles runs the issue 597 tests.
func TestIssue597InstanceFiles(t *testing.T) {
	suite.Run(t, &issue597Suite{})
}

// vm creates the VM "v1", whose disk has the layer "s1" in the format of an lvmcluster pool, and returns both volumes.
func (s *issue597Suite) vm() (storageDrivers.Volume, storageDrivers.Volume) {
	require := s.Require()
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}
	poolPath := internalUtil.VarPath("storage-pools", "p597")
	volPath := filepath.Join(poolPath, "virtual-machines", "v1")
	for _, dir := range []string{filepath.Join(volPath, "templates"), filepath.Join(volPath, "exec-output"), filepath.Join(poolPath, "virtual-machines-snapshots"), internalUtil.VarPath("virtual-machines")} {
		err := os.MkdirAll(dir, 0o700)
		require.NoError(err)
	}

	for name, content := range map[string]string{
		"metadata.yaml":             "architecture: x86_64\ncreation_date: 1700000000\ntemplates:\n  /etc/hostname:\n    when: [create]\n    template: hostname.tpl\n",
		"templates/hostname.tpl":    "{{ instance.name }}",
		"exec-output/exec_1.stdout": "output",
	} {
		err := os.WriteFile(filepath.Join(volPath, name), []byte(content), 0o600)
		require.NoError(err)
	}

	err := os.Symlink(volPath, internalUtil.VarPath("virtual-machines", "v1"))
	require.NoError(err)

	poolID, err := dbStoragePoolCreateAndUpdateCache(context.Background(), st, "p597", "", "dir", map[string]string{"source": poolPath})
	require.NoError(err)

	devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "p597"}}
	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.VM, Name: "v1", Project: api.ProjectDefaultName, Devices: devices}, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)

	config := map[string]string{"block.type": storageDrivers.BlockVolumeTypeQcow2}
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "v1", "", db.StoragePoolVolumeTypeVM, poolID, config, db.StoragePoolVolumeContentTypeBlock, time.Now().UTC())
		if err != nil {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "v1/s1", "", db.StoragePoolVolumeTypeVM, poolID, config, time.Now().UTC(), time.Time{})
		return err
	})
	require.NoError(err)

	mockMode := s.d.os.MockMode
	s.d.os.MockMode = false
	s.T().Cleanup(func() { s.d.os.MockMode = mockMode })

	pool, err := storagePools.LoadByName(s.d.State(), "p597")
	require.NoError(err)

	return pool.GetVolume(storageDrivers.VolumeTypeVM, storageDrivers.ContentTypeBlock, "v1", config), pool.GetVolume(storageDrivers.VolumeTypeVM, storageDrivers.ContentTypeBlock, "v1/s1", config)
}

// TestRequestsLeaveLayersAlone checks that each request for a file of a VM mounts the VM's volume only, and until its answer is complete.
func (s *issue597Suite) TestRequestsLeaveLayersAlone() {
	require := s.Require()
	vol, layer := s.vm()

	type handler func(d *Daemon, r *http.Request) response.Response
	for _, tt := range []struct {
		name    string
		handler handler
		method  string
		query   string
		file    string
		body    string
		want    string
		streams bool // The file is read while the answer is sent.
	}{
		{name: "exec-output list", handler: instanceExecOutputsGet, method: http.MethodGet, want: "exec_1.stdout"},
		{name: "exec-output get", handler: instanceExecOutputGet, method: http.MethodGet, file: "exec_1.stdout", want: "output", streams: true},
		{name: "exec-output get missing", handler: instanceExecOutputGet, method: http.MethodGet, file: "exec_2.stdout", want: "not found"},
		{name: "exec-output delete", handler: instanceExecOutputDelete, method: http.MethodDelete, file: "exec_1.stdout", want: "Success"},
		{name: "metadata get", handler: instanceMetadataGet, method: http.MethodGet, want: "hostname.tpl"},
		{name: "metadata patch", handler: instanceMetadataPatch, method: http.MethodPatch, body: `{"properties": {"os": "linux"}}`, want: "Success"},
		{name: "metadata put", handler: instanceMetadataPut, method: http.MethodPut, body: `{"architecture": "x86_64", "creation_date": 1700000000}`, want: "Success"},
		{name: "template list", handler: instanceMetadataTemplatesGet, method: http.MethodGet, want: "hostname.tpl"},
		{name: "template get", handler: instanceMetadataTemplatesGet, method: http.MethodGet, query: "?path=hostname.tpl", want: "instance.name"},
		{name: "template post", handler: instanceMetadataTemplatesPost, method: http.MethodPost, query: "?path=new.tpl", body: "new", want: "Success"},
		{name: "template delete", handler: instanceMetadataTemplatesDelete, method: http.MethodDelete, query: "?path=new.tpl", want: "Success"},
	} {
		r := httptest.NewRequest(tt.method, "/1.0/instances/v1"+tt.query, strings.NewReader(tt.body))
		r.SetPathValue("name", "v1")
		r.SetPathValue("file", tt.file)

		answer := tt.handler(s.d, r)
		require.Equal(tt.streams, vol.MountInUse(), "%s: the volume is mounted until the answer is sent", tt.name)

		w := httptest.NewRecorder()
		err := answer.Render(w)
		require.NoError(err)
		require.Contains(w.Body.String(), tt.want, tt.name)
		require.False(vol.MountInUse(), "%s: the volume is still mounted", tt.name)
		require.False(layer.MountInUse(), "%s: the layer is still mounted", tt.name)
		require.False(util.PathExists(layer.MountPath()), "%s: the layer was mounted", tt.name)
	}
}

// TestCloudInitDriveLeavesLayersAlone checks that the removal of the cloud-init drive of a VM mounts the VM's volume only.
func (s *issue597Suite) TestCloudInitDriveLeavesLayersAlone() {
	require := s.Require()
	vol, layer := s.vm()
	iso := filepath.Join(internalUtil.VarPath("virtual-machines", "v1"), "config.iso")
	err := os.WriteFile(iso, nil, 0o600)
	require.NoError(err)

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "v1")
	require.NoError(err)

	get := func() map[string]string { return map[string]string{} }
	set := func(_ map[string]string) error { return nil }
	drive, err := device.New(inst, s.d.State(), "drive", deviceConfig.Device{"type": "disk", "source": "cloud-init:config"}, false, get, set)
	require.NoError(err)

	err = drive.Remove(true)
	require.NoError(err)
	require.NoFileExists(iso)
	require.False(vol.MountInUse())
	require.False(util.PathExists(layer.MountPath()), "The layer was mounted")
}
