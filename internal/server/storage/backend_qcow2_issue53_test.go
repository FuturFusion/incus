//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue53GiB is one GiB in bytes.
const issue53GiB = 1 << 30

// issue53FakeQemuImg answers "info" from the image's JSON file and records each "resize", which rewrites that file.
const issue53FakeQemuImg = `#!/bin/sh
for last; do :; done
case "$1" in
info)
	IFS= read -r info < "$QCOW2_TEST_DIR/${last##*/}.info" || exit 1
	printf '%s\n' "$info"
	;;
resize)
	echo "resize ${2##*/} $3" >> "$QCOW2_TEST_DIR/trace"
	printf '{"virtual-size":%s,"format":"qcow2"}\n' "${3%b}" > "$QCOW2_TEST_DIR/${2##*/}.info"
	;;
*)
	echo "unexpected qemu-img $1" >&2
	exit 1
	;;
esac
`

// issue53QemuImg writes the fake qemu-img into a new directory, failing every "resize" when fail is set.
func issue53QemuImg(t *testing.T, fail bool) string {
	t.Helper()

	script := issue53FakeQemuImg
	if fail {
		script = strings.Replace(script, "resize)\n", "resize)\n\techo \"issue53 injected resize failure\" >&2\n\texit 1\n", 1)
	}

	dir := t.TempDir()
	err := os.WriteFile(filepath.Join(dir, "qemu-img"), []byte(script), 0o700)
	require.NoError(t, err)

	return dir
}

// issue53Driver traces the LV update and the mounts of lvmcluster on top of the qcow2 chain fixture.
type issue53Driver struct {
	*qcow2ChainDriver
}

// UpdateVolume traces the size change instead of resizing an LV.
func (d *issue53Driver) UpdateVolume(vol drivers.Volume, changedConfig map[string]string) error {
	d.trace("update " + vol.Name() + " " + changedConfig["size"])
	return nil
}

// MountVolume traces the mount.
func (d *issue53Driver) MountVolume(vol drivers.Volume, op *operations.Operation) error {
	d.trace("mount " + vol.Name())
	return nil
}

// MountVolumeSnapshot traces the mount.
func (d *issue53Driver) MountVolumeSnapshot(vol drivers.Volume, op *operations.Operation) error {
	d.trace("mount " + vol.Name())
	return nil
}

// setImage creates an image file with the virtual size that the fake qemu-img reports.
func (d *issue53Driver) setImage(t *testing.T, name string, size int) {
	t.Helper()

	data, err := json.Marshal(drivers.ImageInfo{VirtualSize: size, Format: "qcow2"})
	require.NoError(t, err)

	err = os.WriteFile(filepath.Join(d.dir, name), nil, 0o600)
	require.NoError(t, err)

	err = os.WriteFile(filepath.Join(d.dir, name+".info"), append(data, '\n'), 0o600)
	require.NoError(t, err)
}

// imageSize returns the virtual size that the fake qemu-img reports for an image.
func (d *issue53Driver) imageSize(t *testing.T, name string) int {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(d.dir, name+".info"))
	require.NoError(t, err)

	var info drivers.ImageInfo
	err = json.Unmarshal(data, &info)
	require.NoError(t, err)

	return info.VirtualSize
}

// issue53Instance is a VM "vm1" that records the disk size events it gets.
type issue53Instance struct {
	instance.Instance

	running bool
	state   string
	mounts  []deviceConfig.MountEntryItem
}

// Project returns the default project.
func (i *issue53Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Name returns "vm1".
func (i *issue53Instance) Name() string {
	return "vm1"
}

// Type returns VM.
func (i *issue53Instance) Type() instancetype.Type {
	return instancetype.VM
}

// IsRunning returns whether the VM is set as running.
func (i *issue53Instance) IsRunning() bool {
	return i.running
}

// State returns the configured state, defaulting to STOPPED.
func (i *issue53Instance) State() string {
	if i.state == "" {
		return "STOPPED"
	}

	return i.state
}

// DeviceEventHandler records the mounts of each event.
func (i *issue53Instance) DeviceEventHandler(runConf *deviceConfig.RunConfig) error {
	i.mounts = append(i.mounts, runConf.Mounts...)
	return nil
}

// issue53Server records the raw queries sent to another member.
type issue53Server struct {
	incus.InstanceServer

	queries []string
}

// RawQuery records the query.
func (s *issue53Server) RawQuery(method string, path string, data any, queryETag string) (*api.Response, string, error) {
	s.queries = append(s.queries, method+" "+path)
	return &api.Response{}, "", nil
}

// TestQcow2Issue53GrowCustomVolume checks that a qcow2 custom volume grown while no running VM uses it has its image grown.
func TestQcow2Issue53GrowCustomVolume(t *testing.T) {
	tests := []struct {
		name          string
		dbSize        string
		imageSize     int
		size          string
		snapshots     []string
		member        string
		running       bool
		state         string
		raw           bool
		retry         bool
		wantResize    bool
		wantImageSize int
		wantErr       string
	}{
		{name: "unattached", size: "6GiB", wantResize: true, wantImageSize: 6 * issue53GiB},
		{name: "stopped_vm_with_snapshot", size: "6GiB", snapshots: []string{"snap0"}, member: "local", wantResize: true, wantImageSize: 6 * issue53GiB},
		{name: "stale_image_equivalent_string", dbSize: "6GiB", size: "6144MiB", wantResize: true, wantImageSize: 6 * issue53GiB},
		{name: "healthy_equivalent_string", size: "4096MiB", wantImageSize: 4 * issue53GiB},
		{name: "image_already_grown", imageSize: 6 * issue53GiB, size: "6GiB", wantImageSize: 6 * issue53GiB},
		{name: "running_vm", size: "6GiB", member: "local", running: true, wantImageSize: 4 * issue53GiB},
		{name: "error_vm", size: "6GiB", member: "local", state: "ERROR", wantImageSize: 4 * issue53GiB},
		{name: "raw_volume", size: "6GiB", raw: true, wantImageSize: 4 * issue53GiB},
		{name: "remote_vm", size: "6GiB", member: "remote", wantImageSize: 4 * issue53GiB},
		{name: "resize_failure_then_retry", size: "6GiB", retry: true, wantResize: true, wantImageSize: 6 * issue53GiB},
		{name: "smaller_than_image", size: "4095MiB", wantImageSize: 4 * issue53GiB, wantErr: "Qcow2 volume cannot be shrunk: Cannot be shrunk"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dbSize := tc.dbSize
			if dbSize == "" {
				dbSize = "4GiB"
			}

			imageSize := tc.imageSize
			if imageSize == 0 {
				imageSize = 4 * issue53GiB
			}

			blockType := drivers.BlockVolumeTypeQcow2
			if tc.raw {
				blockType = "raw"
			}

			f := newQcow2Fixture(t, tc.snapshots, map[string]string{"block.type": blockType, "size": dbSize})
			d := &issue53Driver{qcow2ChainDriver: f.d}
			f.b.driver = d
			d.setImage(t, "default_vol", imageSize)
			for _, snap := range tc.snapshots {
				d.setImage(t, "default_vol@"+snap, 4*issue53GiB)
			}

			binDir := issue53QemuImg(t, false)
			t.Setenv("PATH", binDir)

			inst := &issue53Instance{running: tc.running, state: tc.state}
			previousLoad := instance.Load
			instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
				f.loads++
				return inst, nil
			}

			t.Cleanup(func() { instance.Load = previousLoad })

			server := &issue53Server{}
			previousConnect := ConnectIfInstanceIsRemote
			ConnectIfInstanceIsRemote = func(s *state.State, projectName string, instName string, r *http.Request) (incus.InstanceServer, error) {
				if tc.member == "remote" {
					return server, nil
				}

				return nil, nil
			}

			t.Cleanup(func() { ConnectIfInstanceIsRemote = previousConnect })

			switch tc.member {
			case "local":
				f.addInstance(t, f.localName)
			case "remote":
				f.addInstance(t, "node2")
			}

			storedSize := func() string {
				vol, err := VolumeDBGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
				require.NoError(t, err)
				return vol.Config["size"]
			}

			update := func() error {
				return f.b.UpdateCustomVolume(api.ProjectDefaultName, "vol", "", map[string]string{"block.type": blockType, "size": tc.size}, nil)
			}

			if tc.retry {
				t.Setenv("PATH", issue53QemuImg(t, true))
				err := update()
				assert.ErrorContains(t, err, "issue53 injected resize failure")
				assert.Equal(t, tc.size, storedSize())
				assert.Equal(t, imageSize, d.imageSize(t, "default_vol"))
				require.NoError(t, os.Remove(filepath.Join(d.dir, "trace")))
				t.Setenv("PATH", binDir)
			}

			err := update()
			wantDBSize := tc.size
			if tc.wantErr != "" {
				assert.EqualError(t, err, tc.wantErr)
				wantDBSize = dbSize
			} else {
				assert.NoError(t, err)
			}

			assert.Equal(t, wantDBSize, storedSize())
			assert.Equal(t, tc.wantImageSize, d.imageSize(t, "default_vol"))
			for _, snap := range tc.snapshots {
				assert.Equal(t, 4*issue53GiB, d.imageSize(t, "default_vol@"+snap))
			}

			trace := d.readTrace(t)
			updateLine := "update default_vol " + tc.size
			switch {
			case tc.wantResize:
				wantTrace := []string{updateLine, "mount default_vol"}
				if tc.retry {
					// The volume itself was resized by the first attempt.
					wantTrace = wantTrace[1:]
				}

				for _, snap := range tc.snapshots {
					wantTrace = append(wantTrace, "mount default_vol/"+snap)
				}

				wantTrace = append(wantTrace, "resize default_vol 6442450944b")
				assert.Equal(t, wantTrace, trace)
			case tc.running || tc.raw || tc.member == "remote" || tc.state == "ERROR":
				assert.Equal(t, []string{updateLine}, trace)
			default:
				assert.Contains(t, trace, updateLine)
				assert.NotContains(t, strings.Join(trace, "\n"), "resize ")
			}

			wantLoads := 0
			if tc.member == "local" {
				wantLoads = 1
			}

			assert.Equal(t, wantLoads, f.loads)
			if tc.running {
				assert.Equal(t, []deviceConfig.MountEntryItem{{DevName: "data", Size: 6 * issue53GiB}}, inst.mounts)
			} else {
				assert.Empty(t, inst.mounts)
			}

			if tc.member == "remote" {
				assert.Equal(t, []string{"GET /internal/virtual-machines/1/onresize?devices=data:0x180000000&pool=qcow2pool&volume_project=default&volume=vol"}, server.queries)
			} else {
				assert.Empty(t, server.queries)
			}
		})
	}
}

// TestQcow2Issue53SetInstanceQuotaEqualSize checks that a stopped qcow2 VM root asked for its current size is left as it is.
func TestQcow2Issue53SetInstanceQuotaEqualSize(t *testing.T) {
	f := newQcow2Fixture(t, nil, nil)
	d := &issue53Driver{qcow2ChainDriver: f.d}
	f.b.driver = d
	t.Setenv("PATH", issue53QemuImg(t, false))
	d.setImage(t, "vm1", 4*issue53GiB)

	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "size": "4GiB"}
	err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, f.b.id, config, db.StoragePoolVolumeContentTypeBlock, time.Unix(1700000000, 0).UTC())
		return err
	})
	require.NoError(t, err)

	err = f.b.SetInstanceQuota(&issue53Instance{}, "4GiB", "", nil)
	assert.NoError(t, err)
	assert.Equal(t, 4*issue53GiB, d.imageSize(t, "vm1"))
	assert.Equal(t, []string{"mount vm1"}, d.readTrace(t))
}
