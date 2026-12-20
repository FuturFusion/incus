package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// issue331FakeQemuImg answers "info" from the image's JSON file and records each call, rewriting that file on "resize".
const issue331FakeQemuImg = `#!/bin/sh
for last; do :; done
case "$1" in
info)
	echo "info ${last##*/}" >> "$ISSUE331_DIR/trace"
	IFS= read -r info < "$ISSUE331_DIR/${last##*/}.info" || exit 1
	printf '%s\n' "$info"
	;;
resize)
	echo "resize ${2##*/} $3" >> "$ISSUE331_DIR/trace"
	printf '{"virtual-size":%s,"format":"qcow2"}\n' "${3%b}" > "$ISSUE331_DIR/${2##*/}.info"
	;;
*)
	echo "unexpected qemu-img $1" >&2
	exit 1
	;;
esac
`

// issue331OnResizeSuite drives the VM resize hook on the mock daemon.
type issue331OnResizeSuite struct {
	daemonTestSuite
}

// TestIssue331OnResizeSuite runs the resize hook tests.
func TestIssue331OnResizeSuite(t *testing.T) {
	previousRemoteDrivers := db.StorageRemoteDriverNames
	defer func() { db.StorageRemoteDriverNames = previousRemoteDrivers }()

	t.Setenv("INCUS_DIR", os.Getenv("INCUS_DIR"))
	suite.Run(t, &issue331OnResizeSuite{})
}

// issue331Instance is a VM "vm1" in a set status that records the disk size events it gets.
type issue331Instance struct {
	instance.Instance

	status string
	mounts []deviceConfig.MountEntryItem
}

// Name returns "vm1".
func (i *issue331Instance) Name() string {
	return "vm1"
}

// IsRunning returns whether the status is RUNNING.
func (i *issue331Instance) IsRunning() bool {
	return i.status == "RUNNING"
}

// State returns the set status.
func (i *issue331Instance) State() string {
	return i.status
}

// DeviceEventHandler records the mounts of each event.
func (i *issue331Instance) DeviceEventHandler(runConf *deviceConfig.RunConfig) error {
	i.mounts = append(i.mounts, runConf.Mounts...)
	return nil
}

// createVM adds the VM row "vm1" and returns its ID.
func (s *issue331OnResizeSuite) createVM() int64 {
	var id int64
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		id, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "vm1", Node: "none", Type: instancetype.VM, Architecture: 1, CreationDate: time.Now()})
		return err
	})
	s.Require().NoError(err)

	return id
}

// onResize calls the resize hook of the VM with the given ID and query, with inst as the loaded instance.
func (s *issue331OnResizeSuite) onResize(id int64, inst *issue331Instance, query string) *httptest.ResponseRecorder {
	load := instance.Load
	instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
		return inst, nil
	}

	defer func() { instance.Load = load }()

	r := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/internal/virtual-machines/%d/onresize?%s", id, query), nil)
	r.SetPathValue("instanceRef", strconv.FormatInt(id, 10))

	w := httptest.NewRecorder()
	_ = internalVirtualMachineOnResize(s.d, r).Render(w)

	return w
}

// TestSizeEncoding checks that the hook reads released decimal sizes and marked hexadecimal sizes exactly.
func (s *issue331OnResizeSuite) TestSizeEncoding() {
	id := s.createVM()
	want := []deviceConfig.MountEntryItem{{DevName: "data", Size: 6442450944}}

	tests := []struct {
		name       string
		size       string
		wantCode   int
		wantMounts []deviceConfig.MountEntryItem
	}{
		{name: "decimal", size: "6442450944", wantCode: http.StatusOK, wantMounts: want},
		{name: "marked", size: "0x180000000", wantCode: http.StatusOK, wantMounts: want},
		{name: "malformed", size: "12zz", wantCode: http.StatusBadRequest},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			inst := &issue331Instance{status: "RUNNING"}
			w := s.onResize(id, inst, "devices=data:"+tc.size)
			s.Equal(tc.wantCode, w.Code, w.Body.String())
			s.Equal(tc.wantMounts, inst.mounts)
		})
	}
}

// TestStoppedGrow checks that the member of a cleanly stopped VM grows the qcow2 image of the resized volume.
func (s *issue331OnResizeSuite) TestStoppedGrow() {
	id := s.createVM()
	st := s.d.State()

	poolID, err := dbStoragePoolCreateAndUpdateCache(context.Background(), st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)

	// The dir driver has no qcow2 volumes; block.type=qcow2 is synthetic test metadata reaching the real offline resize path.
	config := map[string]string{"block.type": "qcow2", "size": "4GiB"}
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated("dirpool")
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, config, db.StoragePoolVolumeContentTypeBlock, time.Now())
		return err
	})
	s.Require().NoError(err)

	imagePath := filepath.Join(s.tmpdir, "storage-pools", "dirpool", "custom", "default_vol1", "root.img")
	s.Require().NoError(os.MkdirAll(filepath.Dir(imagePath), 0o711))
	s.Require().NoError(os.WriteFile(imagePath, nil, 0o600))

	fakeDir := s.T().TempDir()
	binDir := s.T().TempDir()
	s.Require().NoError(os.WriteFile(filepath.Join(binDir, "qemu-img"), []byte(issue331FakeQemuImg), 0o700))
	s.T().Setenv("ISSUE331_DIR", fakeDir)
	s.T().Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	identity := "&pool=dirpool&volume_project=default&volume=vol1"
	grown := []string{"info root.img", "resize root.img 6442450944b"}

	tests := []struct {
		name       string
		status     string
		query      string
		wantCode   int
		wantSize   int64
		wantTrace  []string
		wantEvents int
	}{
		{name: "decimal_grow", status: "STOPPED", query: "devices=data:6442450944" + identity, wantCode: http.StatusOK, wantSize: 6442450944, wantTrace: grown},
		{name: "marked_grow", status: "STOPPED", query: "devices=data:0x180000000" + identity, wantCode: http.StatusOK, wantSize: 6442450944, wantTrace: grown},
		{name: "equal", status: "STOPPED", query: "devices=data:4294967296" + identity, wantCode: http.StatusOK, wantSize: 4294967296, wantTrace: []string{"info root.img"}},
		{name: "smaller", status: "STOPPED", query: "devices=data:4293918720" + identity, wantCode: http.StatusInternalServerError, wantSize: 4294967296, wantTrace: []string{"info root.img"}},
		{name: "legacy_without_pool", status: "STOPPED", query: "devices=data:6442450944", wantCode: http.StatusOK, wantSize: 4294967296, wantEvents: 1},
		{name: "error_vm", status: "ERROR", query: "devices=data:6442450944" + identity, wantCode: http.StatusOK, wantSize: 4294967296, wantEvents: 1},
		{name: "running_vm", status: "RUNNING", query: "devices=data:6442450944" + identity, wantCode: http.StatusOK, wantSize: 4294967296, wantEvents: 1},
		{name: "ready_vm", status: "READY", query: "devices=data:6442450944" + identity, wantCode: http.StatusOK, wantSize: 4294967296, wantEvents: 1},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			infoPath := filepath.Join(fakeDir, "root.img.info")
			s.Require().NoError(os.WriteFile(infoPath, []byte(`{"virtual-size":4294967296,"format":"qcow2"}`+"\n"), 0o600))
			_ = os.Remove(filepath.Join(fakeDir, "trace"))

			inst := &issue331Instance{status: tc.status}
			w := func() *httptest.ResponseRecorder {
				mockMode := s.d.os.MockMode
				s.d.os.MockMode = false
				defer func() { s.d.os.MockMode = mockMode }()

				return s.onResize(id, inst, tc.query)
			}()

			s.Equal(tc.wantCode, w.Code, w.Body.String())
			if tc.wantCode == http.StatusInternalServerError {
				var result struct {
					Error string `json:"error"`
				}

				s.Require().NoError(json.Unmarshal(w.Body.Bytes(), &result))
				s.Equal("Qcow2 volume cannot be shrunk: Cannot be shrunk", result.Error)
			}

			var trace []string
			content, err := os.ReadFile(filepath.Join(fakeDir, "trace"))
			if err == nil {
				trace = strings.Split(strings.TrimSpace(string(content)), "\n")
			}

			s.Equal(tc.wantTrace, trace)

			var info struct {
				VirtualSize int64 `json:"virtual-size"`
			}

			content, err = os.ReadFile(infoPath)
			s.Require().NoError(err)
			s.Require().NoError(json.Unmarshal(content, &info))
			s.Equal(tc.wantSize, info.VirtualSize)
			s.Len(inst.mounts, tc.wantEvents)

			// The origin member writes the volume record after the hook, so the hook leaves it as it was.
			var dbVol *db.StorageVolume
			err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				dbVol, err = tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "vol1", true)
				return err
			})
			s.Require().NoError(err)
			s.Equal(config, map[string]string(dbVol.Config))
		})
	}
}
