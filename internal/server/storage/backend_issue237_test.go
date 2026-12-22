package storage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/util"
)

// issue237Instance is the VM vm1 or its snapshot, recorded on a chosen cluster member.
type issue237Instance struct {
	instance.Instance
	name     string
	location string
	devices  deviceConfig.Devices
}

// Name returns the instance's name.
func (i *issue237Instance) Name() string {
	return i.name
}

// IsSnapshot returns whether the name is a snapshot's.
func (i *issue237Instance) IsSnapshot() bool {
	return strings.Contains(i.name, "/")
}

// Project returns the default project.
func (i *issue237Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// Type returns a VM.
func (i *issue237Instance) Type() instancetype.Type {
	return instancetype.VM
}

// IsRunning reports the VM as stopped, as its snapshots are deleted offline.
func (i *issue237Instance) IsRunning() bool {
	return false
}

// Location returns the member the instance record names.
func (i *issue237Instance) Location() string {
	return i.location
}

// ExpandedDevices returns the instance's devices.
func (i *issue237Instance) ExpandedDevices() deviceConfig.Devices {
	return i.devices
}

// LocalDevices returns the instance's devices.
func (i *issue237Instance) LocalDevices() deviceConfig.Devices {
	return i.devices
}

// ForEachDependentDiskType runs the action for each dependent disk, as the instance drivers do.
func (i *issue237Instance) ForEachDependentDiskType(action func(deviceConfig.DeviceNamed) error) error {
	for _, dev := range i.devices.Sorted() {
		if dev.Config["type"] != "disk" || util.IsFalseOrEmpty(dev.Config["dependent"]) || dev.Config["path"] == "/" || dev.Config["pool"] == "" {
			continue
		}

		err := action(dev)
		if err != nil {
			return err
		}
	}

	return nil
}

// issue237StorageLocations returns the member of each volume record with the name, an empty string for a shared one.
func issue237StorageLocations(t *testing.T, s *state.State, poolID int64, volumeType int, name string) []string {
	t.Helper()

	projectName := api.ProjectDefaultName
	locations := []string{}
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		volumes, err := tx.GetStoragePoolVolumes(ctx, poolID, false, db.StorageVolumeFilter{Type: &volumeType, Project: &projectName, Name: &name})
		if err != nil {
			return err
		}

		for _, volume := range volumes {
			locations = append(locations, volume.Location)
		}

		return nil
	})
	require.NoError(t, err, "Reading %s", name)

	return locations
}

// TestIssue237SnapshotDependencyCleanup checks that deleting a member-local root copy's snapshot leaves the shared dependent snapshots of an instance located elsewhere.
func TestIssue237SnapshotDependencyCleanup(t *testing.T) {
	rows := []struct {
		name           string
		owner          string
		rootPool       string
		qcow2          bool
		sourceSnapshot bool
		keepShared     bool
	}{
		{name: "borrowed", owner: "m1", rootPool: "pool1", sourceSnapshot: true, keepShared: true},
		{name: "borrowed-qcow2-first", owner: "m1", rootPool: "pool1", qcow2: true, sourceSnapshot: true, keepShared: true},
		{name: "startup-snapshot", owner: "m1", rootPool: "pool1", keepShared: true},
		{name: "owner-local", owner: "none", rootPool: "pool1"},
		{name: "shared-root", owner: "m1", rootPool: "shared"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			binDir := t.TempDir()
			logPath := filepath.Join(t.TempDir(), "rbd.log")
			require.NoError(t, os.WriteFile(logPath, nil, 0o600))
			script := "#!/bin/sh\necho \"${0##*/} $*\" >> \"$ISSUE237_RBD_LOG\"\ncase \"$*\" in\n*--version*) echo 'ceph version 19.2.0 (0) squid (stable)';;\nesac\nexit 0\n"
			for _, name := range []string{"ceph", "rbd"} {
				require.NoError(t, os.WriteFile(filepath.Join(binDir, name), []byte(script), 0o755))
			}

			t.Setenv("ISSUE237_RBD_LOG", logPath)
			t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))

			s, cleanup := state.NewTestState(t)
			t.Cleanup(cleanup)
			s.Events = events.NewServer(false, false, nil)
			s.ServerClustered = true
			s.ServerName = "none"
			authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
			require.NoError(t, err)
			s.Authorizer = authorizer

			previousRemoteDrivers := db.StorageRemoteDriverNames
			db.StorageRemoteDriverNames = func() []string { return []string{"ceph"} }
			t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

			devices := deviceConfig.Devices{
				"root":   {"type": "disk", "path": "/", "pool": row.rootPool},
				"shared": {"type": "disk", "path": "/a", "pool": "shared", "source": "vol1", "dependent": "true"},
				"local":  {"type": "disk", "path": "/z", "pool": "local", "source": "local1", "dependent": "true"},
			}

			sharedConfig := map[string]string{"dependent": "true"}
			sharedContent := db.StoragePoolVolumeContentTypeFS
			if row.qcow2 {
				sharedConfig["block.type"] = "qcow2"
				sharedContent = db.StoragePoolVolumeContentTypeBlock
				delete(devices["shared"], "path")
			}

			ordered := devices.Sorted()
			require.Equal(t, "shared", ordered[1].Name)
			require.Equal(t, "local", ordered[2].Name)

			pools := map[string]int64{}
			poolSource := t.TempDir()
			localSource := t.TempDir()
			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				memberID, err := tx.CreateNode("m1", "192.0.2.1:8443")
				if err != nil {
					return err
				}

				for _, pool := range [][3]string{{"pool1", "dir", poolSource}, {"shared", "ceph", ""}, {"local", "dir", localSource}} {
					config := map[string]string{}
					if pool[2] != "" {
						config["source"] = pool[2]
					}

					id, err := tx.CreateStoragePool(ctx, pool[0], "", pool[1], config)
					if err != nil {
						return err
					}

					err = tx.StoragePoolCreated(pool[0])
					if err != nil {
						return err
					}

					pools[pool[0]] = id
				}

				createVolume := func(pool, name string, volumeType, contentType int, config map[string]string, snapshot bool, nodeID int64) error {
					id, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", volumeType, pools[pool], config, contentType, time.Now())
					if err != nil {
						return err
					}

					if snapshot {
						_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/snap0", "", volumeType, pools[pool], config, time.Now(), time.Time{})
						if err != nil {
							return err
						}
					}

					if nodeID != 0 {
						_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", nodeID, id)
						if err != nil {
							return err
						}
					}

					return nil
				}

				if row.owner == "m1" && row.rootPool == "pool1" {
					err = createVolume("pool1", "vm1", db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, nil, row.sourceSnapshot, memberID)
					if err != nil {
						return err
					}
				}

				err = createVolume(row.rootPool, "vm1", db.StoragePoolVolumeTypeVM, db.StoragePoolVolumeContentTypeBlock, nil, true, 0)
				if err != nil {
					return err
				}

				err = createVolume("shared", "vol1", db.StoragePoolVolumeTypeCustom, sharedContent, sharedConfig, true, 0)
				if err != nil {
					return err
				}

				for _, nodeID := range []int64{memberID, 0} {
					err = createVolume("local", "local1", db.StoragePoolVolumeTypeCustom, db.StoragePoolVolumeContentTypeFS, map[string]string{"dependent": "true"}, true, nodeID)
					if err != nil {
						return err
					}
				}

				dbDevices, err := dbCluster.APIToDevices(devices.CloneNative())
				if err != nil {
					return err
				}

				instID, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
					Project:      api.ProjectDefaultName,
					Name:         "vm1",
					Node:         row.owner,
					Type:         instancetype.VM,
					Architecture: osarch.ARCH_64BIT_INTEL_X86,
					CreationDate: time.Now(),
				})
				if err != nil {
					return err
				}

				err = dbCluster.CreateInstanceDevices(ctx, tx.Tx(), instID, dbDevices)
				if err != nil {
					return err
				}

				snapID, err := dbCluster.CreateInstanceSnapshot(ctx, tx.Tx(), dbCluster.InstanceSnapshot{
					Project:      api.ProjectDefaultName,
					Instance:     "vm1",
					Name:         "snap0",
					CreationDate: time.Now(),
				})
				if err != nil {
					return err
				}

				return dbCluster.CreateInstanceSnapshotDevices(ctx, tx.Tx(), snapID, dbDevices)
			})
			require.NoError(t, err)

			previousLoad := instance.Load
			instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return &issue237Instance{name: args.Name, location: args.Node, devices: devices}, nil
			}

			t.Cleanup(func() { instance.Load = previousLoad })

			s.OS.MockMode = false
			pool, err := LoadByName(s, row.rootPool)
			require.NoError(t, err)
			snap := &issue237Instance{name: "vm1/snap0", location: row.owner, devices: devices}
			err = pool.DeleteInstanceSnapshot(snap, true, nil)
			assert.NoError(t, err)

			sharedLocations := []string{}
			if row.keepShared {
				sharedLocations = append(sharedLocations, "")
			}

			assert.ElementsMatch(t, sharedLocations, issue237StorageLocations(t, s, pools["shared"], db.StoragePoolVolumeTypeCustom, "vol1/snap0"))
			assert.Equal(t, []string{""}, issue237StorageLocations(t, s, pools["shared"], db.StoragePoolVolumeTypeCustom, "vol1"))
			assert.Equal(t, []string{"m1"}, issue237StorageLocations(t, s, pools["local"], db.StoragePoolVolumeTypeCustom, "local1/snap0"))
			assert.ElementsMatch(t, []string{"none", "m1"}, issue237StorageLocations(t, s, pools["local"], db.StoragePoolVolumeTypeCustom, "local1"))

			rootParents := []string{"none"}
			rootSnapshots := []string{}
			if row.rootPool == "shared" {
				rootParents = []string{""}
			} else if row.owner == "m1" {
				rootParents = append(rootParents, "m1")
				if row.sourceSnapshot {
					rootSnapshots = append(rootSnapshots, "m1")
				}
			}

			assert.ElementsMatch(t, rootParents, issue237StorageLocations(t, s, pools[row.rootPool], db.StoragePoolVolumeTypeVM, "vm1"))
			assert.ElementsMatch(t, rootSnapshots, issue237StorageLocations(t, s, pools[row.rootPool], db.StoragePoolVolumeTypeVM, "vm1/snap0"))

			projectName := api.ProjectDefaultName
			instanceName := "vm1"
			err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				inst, err := dbCluster.GetInstance(ctx, tx.Tx(), projectName, instanceName)
				if err != nil {
					return err
				}

				assert.Equal(t, row.owner, inst.Node)
				snapshots, err := dbCluster.GetInstanceSnapshots(ctx, tx.Tx(), dbCluster.InstanceSnapshotFilter{Project: &projectName, Instance: &instanceName})
				if err != nil {
					return err
				}

				if assert.Len(t, snapshots, 1) {
					assert.Equal(t, "snap0", snapshots[0].Name)
				}

				return nil
			})
			require.NoError(t, err)

			logData, err := os.ReadFile(logPath)
			require.NoError(t, err)
			if row.keepShared {
				assert.NotContains(t, string(logData), " snap rm ")
				assert.NotContains(t, string(logData), " snap unprotect ")
			} else {
				assert.Contains(t, string(logData), "snap rm custom_default_vol1@snapshot_snap0")
			}
		})
	}
}
