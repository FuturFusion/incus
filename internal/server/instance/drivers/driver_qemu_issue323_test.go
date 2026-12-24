//go:build linux

package drivers

import (
	"context"
	"io"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue323Rsync stands in for a local "rsync -a ... SOURCE/ DEST", which the build VM doesn't have.
const issue323Rsync = `#!/bin/sh
eval "src=\${$(($# - 1))}"
eval "dst=\${$#}"
mkdir -p "$dst" && cp -a "$src". "$dst"/
`

// issue323TopologyError is the start failure right after the startup snapshot point that the CPU rows provoke.
const issue323TopologyError = "Current CPU topology doesn't match the topology the instance was started with"

// issue323StateConn is a migration state connection that never delivers state.
type issue323StateConn struct {
	*io.PipeReader
}

// Write discards the data.
func (c issue323StateConn) Write(p []byte) (int, error) {
	return len(p), nil
}

// issue323QemuFixture returns a stopped VM on a real dir pool with an @startup snapshot schedule, ready for start.
func issue323QemuFixture(t *testing.T, cpuMismatch bool) (*qemu, *state.State) {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "qemu-system-x86_64"), []byte("#!/bin/sh\nexit 1\n"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "rsync"), []byte(issue323Rsync), 0o755))
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86}
	s.Endpoints = &endpoints.Endpoints{}
	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return []string{"ceph"} }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	devices := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
	config := map[string]string{
		"snapshots.schedule":       "@startup",
		"migration.stateful":       "true",
		"security.secureboot":      "false",
		"volatile.uuid":            "2c2f8b3e-6f0e-4e43-9d55-3b8a0a1c3d11",
		"volatile.uuid.generation": "2c2f8b3e-6f0e-4e43-9d55-3b8a0a1c3d11",
	}

	if cpuMismatch {
		config["limits.cpu"] = "0-1"
		config["volatile.vm.boot_state"] = `{"version":1,"cpu_topology":{"sockets":4,"cores":4,"threads":1,"explicit":false}}`
	}

	var instID int64
	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		err = tx.StoragePoolCreated("pool1")
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())
		if err != nil {
			return err
		}

		dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
		if err != nil {
			return err
		}

		instID, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: "vm1", Node: "none", Type: instancetype.VM, Architecture: osarch.ARCH_64BIT_INTEL_X86, CreationDate: time.Now()})
		if err != nil {
			return err
		}

		err = dbCluster.CreateInstanceConfig(ctx, tx.Tx(), instID, config)
		if err != nil {
			return err
		}

		return dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, dbDevices)
	})
	require.NoError(t, err)

	s.OS.MockMode = false
	volPath := storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1"))
	require.NoError(t, os.MkdirAll(filepath.Join(volPath, "config"), 0o711))
	require.NoError(t, os.WriteFile(filepath.Join(volPath, "root.img"), make([]byte, 8192), 0o600))
	instPath := storagePools.InstancePath(instancetype.VM, api.ProjectDefaultName, "vm1", false)
	require.NoError(t, os.MkdirAll(filepath.Dir(instPath), 0o711))
	require.NoError(t, os.Symlink(volPath, instPath))
	require.NoError(t, os.MkdirAll(filepath.Dir(storagePools.InstancePath(instancetype.VM, api.ProjectDefaultName, "vm1", true)), 0o711))
	require.NoError(t, os.MkdirAll(storageDrivers.GetVolumeTypeSnapshotsDir("pool1", storageDrivers.VolumeTypeVM), 0o711))

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	d := &qemu{common: common{
		state:           s,
		id:              int(instID),
		name:            "vm1",
		node:            "none",
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instancetype.VM,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		localConfig:     maps.Clone(config),
		expandedConfig:  config,
		localDevices:    devices,
		expandedDevices: devices.Clone(),
		logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
		op:              &operations.Operation{},
		storagePool:     pool,
	}}

	// Only the UEFI variables of an installed firmware are accepted.
	edk2Path := t.TempDir()
	t.Setenv("INCUS_EDK2_PATH", edk2Path)
	for _, name := range []string{"OVMF_CODE_4M.fd", "OVMF_VARS_4M.fd"} {
		require.NoError(t, os.WriteFile(filepath.Join(edk2Path, name), make([]byte, 4096), 0o600))
	}

	// A valid NVRAM symlink skips the firmware lookup of a first start.
	varsPath := filepath.Join(d.Path(), "OVMF_VARS_4M.fd")
	require.NoError(t, os.WriteFile(varsPath, make([]byte, 4096), 0o600))
	_ = os.Remove(d.nvramPath())
	require.NoError(t, os.Symlink(filepath.Base(varsPath), d.nvramPath()))

	return d, s
}

// issue323SnapshotCounts returns the instance snapshot records and the VM snapshot volume records.
func issue323SnapshotCounts(t *testing.T, s *state.State) (int, int) {
	t.Helper()

	var records, volumes int
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM instances_snapshots").Scan(&records)
		if err != nil {
			return err
		}

		return tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM storage_volumes_snapshots").Scan(&volumes)
	})
	require.NoError(t, err)

	return records, volumes
}

// TestIssue323QemuReceiveStartSnapshot checks that the start of a migration receive takes no @startup snapshot while other starts do.
func TestIssue323QemuReceiveStartSnapshot(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	_, err := os.Stat("/dev/vhost-vsock")
	if err != nil {
		t.Skip("Starting a VM requires /dev/vhost-vsock")
	}

	rows := []struct {
		name      string
		receive   bool // The start of a migration receive.
		stateConn bool // The receive streams the guest state.
		restart   bool // An ordinary start under its caller's lock, as a restart does.
		stateful  bool
		snapshots int
	}{
		{name: "start-control", snapshots: 1},
		{name: "restart-control", restart: true, snapshots: 1},
		{name: "stateful-start-control", stateful: true, snapshots: 1},
		{name: "live-receive", receive: true, stateConn: true, stateful: true},
		{name: "fallback-receive", receive: true, stateful: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d, s := issue323QemuFixture(t, row.stateful)

			if row.stateConn {
				stateReader, stateWriter := io.Pipe()
				t.Cleanup(func() { _ = stateWriter.Close() })
				d.migrationReceiveStateful = map[string]io.ReadWriteCloser{api.SecretNameState: issue323StateConn{stateReader}}
			}

			d.stateful = row.stateful

			committed := false
			if row.receive {
				lock, err := operationlock.Create(api.ProjectDefaultName, "vm1", nil, operationlock.ActionCreate, false, false)
				require.NoError(t, err)
				t.Cleanup(func() { lock.Done(nil) })

				err = d.start(true, lock, &committed)
				assert.EqualError(t, err, issue323TopologyError)
			} else {
				var lock *operationlock.InstanceOperation
				if row.restart {
					restartLock, err := operationlock.Create(api.ProjectDefaultName, "vm1", nil, operationlock.ActionRestart, false, false)
					require.NoError(t, err)
					t.Cleanup(func() { restartLock.Done(nil) })
					lock = restartLock
				}

				err := d.start(row.stateful, lock, nil)
				if row.stateful {
					assert.EqualError(t, err, issue323TopologyError)
				} else {
					assert.Error(t, err)
				}
			}

			assert.False(t, committed)
			records, volumes := issue323SnapshotCounts(t, s)
			assert.Equal(t, row.snapshots, records, "Instance snapshot records")
			assert.Equal(t, row.snapshots, volumes, "Snapshot volume records")
			assert.Equal(t, "@startup", d.expandedConfig["snapshots.schedule"])
		})
	}
}
