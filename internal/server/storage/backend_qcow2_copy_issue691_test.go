//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue691Driver copies a volume within the pool as the lvm driver does.
type issue691Driver struct {
	*issue640Driver

	created bool // A snapshot of the source is created before its head is copied, so that the copied head stands alone.
}

// HasVolume reports whether the volume has an image.
func (d *issue691Driver) HasVolume(vol drivers.Volume) (bool, error) {
	_, err := os.Stat(d.imagePath(vol))
	return err == nil, nil
}

// CreateVolumeFromCopy creates the images of the copy, each snapshot based on the one before it.
func (d *issue691Driver) CreateVolumeFromCopy(vol drivers.Volume, srcVol drivers.Volume, copySnapshots bool, allowInconsistent bool, op *operations.Operation) error {
	err := os.MkdirAll(vol.MountPath(), 0o700)
	if err != nil {
		return err
	}

	if copySnapshots {
		d.snapshots[vol.Name()] = slices.Clone(d.snapshots[srcVol.Name()])
	}

	base := ""
	for _, image := range append(slices.Clone(d.snapshots[vol.Name()]), "") {
		name := vol.Name()
		if image != "" {
			name += "@" + image
		} else if d.created {
			base = ""
		}

		err := os.WriteFile(filepath.Join(d.dir, name), nil, 0o600)
		if err != nil {
			return err
		}

		issue640SetBacking(d.dir, name, base)
		base = name
	}

	return nil
}

// issue691Instance is a stopped VM with its root disk on the qcow2 pool.
type issue691Instance struct {
	*blockFormatTestInstance

	snapshots []instance.Instance
}

// StoragePool returns the qcow2 pool.
func (i *issue691Instance) StoragePool() (string, error) {
	return "qcow2pool", nil
}

// ExpandedDevices returns the root disk.
func (i *issue691Instance) ExpandedDevices() deviceConfig.Devices {
	return deviceConfig.Devices{"root": deviceConfig.Device{"type": "disk", "path": "/", "pool": "qcow2pool"}}
}

// Snapshots returns the configured snapshots.
func (i *issue691Instance) Snapshots() ([]instance.Instance, error) {
	return i.snapshots, nil
}

// Render returns the instance or the snapshot.
func (i *issue691Instance) Render() (any, any, error) {
	_, snapName, isSnapshot := api.GetParentAndSnapshotName(i.name)
	if isSnapshot {
		return &api.InstanceSnapshot{Name: snapName}, nil, nil
	}

	return &api.Instance{Name: i.name, ExpandedDevices: i.ExpandedDevices().CloneNative()}, nil, nil
}

// TestQcow2Issue691CopyOrder checks that a copy within a pool bases its head on its newest snapshot, also when a snapshot of the source was created meanwhile.
func TestQcow2Issue691CopyOrder(t *testing.T) {
	tests := []struct {
		name    string
		created bool
		fail    bool
		want    []string // The locks and rebases, with "copy" for the name of the copy.
	}{
		{name: "snapshot_created_meanwhile", created: true, want: []string{"lock copy", "rebase-keep copy copy@s1", "release copy"}},
		{name: "nothing_created"},
		{name: "rebase_fails", created: true, fail: true, want: []string{"lock copy", "rebase-keep copy copy@s1", "release copy"}},
	}

	for _, vm := range []bool{false, true} {
		kind := "custom_volume"
		source := "default_src"
		target := "default_dst"
		volType := db.StoragePoolVolumeTypeCustom
		if vm {
			kind = "instance"
			source = "src"
			target = "dst"
			volType = db.StoragePoolVolumeTypeVM
		}

		for _, tt := range tests {
			t.Run(kind+"/"+tt.name, func(t *testing.T) {
				t.Setenv("INCUS_DIR", t.TempDir())
				f := newQcow2Fixture(t, nil, nil)
				err := os.WriteFile(filepath.Join(os.Getenv("PATH"), "qemu-img"), []byte(issue640QemuImg), 0o700)
				require.NoError(t, err)

				f.b.state.Authorizer, err = auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
				require.NoError(t, err)

				// The source with the snapshots s0 and s1.
				created := time.Unix(1700000000, 0).UTC()
				err = f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					// Loading the pool of an instance gives a real backend, so its records are those of a pool that needs no tools.
					if vm {
						_, err := tx.Tx().ExecContext(ctx, "UPDATE storage_pools SET driver = 'dir' WHERE id = ?", f.b.id)
						if err != nil {
							return err
						}
					}

					config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
					_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "src", "", volType, f.b.id, config, db.StoragePoolVolumeContentTypeBlock, created)
					if err != nil {
						return err
					}

					for i, name := range []string{"src/s0", "src/s1"} {
						_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name, "", volType, f.b.id, config, created.Add(time.Duration(i+1)*time.Hour), time.Time{})
						if err != nil {
							return err
						}
					}

					return nil
				})
				require.NoError(t, err)

				d := &issue691Driver{issue640Driver: &issue640Driver{qcow2ChainDriver: f.d, snapshots: map[string][]string{source: {"s0", "s1"}}}, created: tt.created}
				f.b.driver = d
				if tt.fail {
					require.NoError(t, os.WriteFile(filepath.Join(f.d.dir, target+".fail"), nil, 0o600))
				}

				if vm {
					f.b.state.OS.MockMode = false
					for _, dir := range []string{"virtual-machines", "virtual-machines-snapshots"} {
						require.NoError(t, os.MkdirAll(internalUtil.VarPath(dir), 0o700))
					}

					src := &issue691Instance{blockFormatTestInstance: &blockFormatTestInstance{name: "src", path: t.TempDir()}}
					for _, name := range []string{"src/s0", "src/s1"} {
						src.snapshots = append(src.snapshots, &issue691Instance{blockFormatTestInstance: &blockFormatTestInstance{name: name}})
					}

					dst := &issue691Instance{blockFormatTestInstance: &blockFormatTestInstance{name: "dst", path: t.TempDir()}}
					err = f.b.CreateInstanceFromCopy(dst, src, true, false, nil)
				} else {
					err = f.b.CreateCustomVolumeFromCopy(api.ProjectDefaultName, "", "dst", "", nil, "qcow2pool", "src", true, nil)
				}

				require.NoError(t, err)

				var want []string
				for _, line := range tt.want {
					want = append(want, strings.ReplaceAll(line, "copy", target))
				}

				require.Equal(t, want, issue640Trace(t, f.d.dir))

				head := target + "@s1"
				if tt.fail {
					head = ""
				}

				for image, base := range map[string]string{target: head, target + "@s1": target + "@s0", target + "@s0": ""} {
					content, err := os.ReadFile(filepath.Join(f.d.dir, image) + ".info")
					require.NoError(t, err)
					info := map[string]string{}
					require.NoError(t, json.Unmarshal(content, &info))
					if base != "" {
						base = filepath.Join(f.d.dir, base)
					}

					require.Equal(t, base, info["backing-filename"], image)
				}
			})
		}
	}
}
