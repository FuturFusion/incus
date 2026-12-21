package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

// issue676Suite checks project limits through the API: a shared profile of the default project, a disk-only restore and a shrink over the limit.
type issue676Suite struct {
	daemonTestSuite
}

// TestIssue676ProjectDiskLimits runs the issue 676, 677 and 680 tests.
func TestIssue676ProjectDiskLimits(t *testing.T) {
	suite.Run(t, &issue676Suite{})
}

// root returns devices with a root disk of the given size on the test pool.
func (s *issue676Suite) root(size string) map[string]map[string]string {
	return map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool, "size": size}}
}

// setup creates the project "p1" without own profiles and returns a client for it.
func (s *issue676Suite) setup(config map[string]string) (incus.InstanceServer, incus.InstanceServer) {
	client, err := incus.ConnectIncusUnix(s.d.State().OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	err = client.CreateProject(api.ProjectsPost{Name: "p1", ProjectPut: api.ProjectPut{Config: config}})
	s.Req.NoError(err)

	return client, client.UseProject("p1")
}

// create creates the stopped container name in project p1 with its volume record.
func (s *issue676Suite) create(name string, profiles []string, devices map[string]map[string]string) {
	st := s.d.State()

	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Project: "p1", Type: instancetype.Container, Name: name, Profiles: s.profiles(profiles), Devices: deviceConfig.NewDevices(devices)}, nil, true, true, false)
	s.Req.NoError(err)
	op.Done(nil)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, "p1", name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Req.NoError(err)
}

// profiles loads the given profiles of the default project.
func (s *issue676Suite) profiles(names []string) []api.Profile {
	var profiles []api.Profile
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		profiles, err = tx.GetProfiles(ctx, api.ProjectDefaultName, names)

		return err
	})
	s.Req.NoError(err)

	return profiles
}

// update replaces the devices of an instance.
func (s *issue676Suite) update(client incus.InstanceServer, name string, devices map[string]map[string]string) error {
	inst, etag, err := client.GetInstance(name)
	s.Req.NoError(err)

	inst.Devices = devices
	op, err := client.UpdateInstance(name, inst.Writable(), etag)
	if err != nil {
		return err
	}

	return op.Wait()
}

// config changes the configuration of an instance, an empty value removes the key.
func (s *issue676Suite) config(client incus.InstanceServer, name string, config map[string]string) error {
	inst, etag, err := client.GetInstance(name)
	s.Req.NoError(err)

	for key, value := range config {
		inst.Config[key] = value
		if value == "" {
			delete(inst.Config, key)
		}
	}

	op, err := client.UpdateInstance(name, inst.Writable(), etag)
	if err != nil {
		return err
	}

	return op.Wait()
}

// snapshot takes a snapshot of the container c1.
func (s *issue676Suite) snapshot(client incus.InstanceServer, name string) {
	op, err := client.CreateInstanceSnapshot("c1", api.InstanceSnapshotsPost{Name: name})
	s.Req.NoError(err)
	s.Req.NoError(op.Wait())
}

// setLimit sets a config key of project p1.
func (s *issue676Suite) setLimit(client incus.InstanceServer, key string, value string) error {
	project, etag, err := client.GetProject("p1")
	s.Req.NoError(err)

	project.Config[key] = value

	return client.UpdateProject("p1", project.Writable(), etag)
}

// rootSize returns the size of the expanded root disk of an instance.
func (s *issue676Suite) rootSize(client incus.InstanceServer, name string) string {
	inst, _, err := client.GetInstance(name)
	s.Req.NoError(err)

	return inst.ExpandedDevices["root"]["size"]
}

// TestSharedProfile checks that a profile of the default project is checked against the disk limits of a project whose instances use it (issue 676).
func (s *issue676Suite) TestSharedProfile() {
	client, p1 := s.setup(map[string]string{"features.profiles": "false", "limits.disk": "10GiB"})

	err := client.CreateProfile(api.ProfilesPost{Name: "shared", ProfilePut: api.ProfilePut{Devices: s.root("5GiB")}})
	s.Req.NoError(err)

	s.create("c1", []string{"shared"}, nil)
	s.Equal("5GiB", s.rootSize(p1, "c1"))

	err = client.UpdateProfile("shared", api.ProfilePut{Devices: s.root("20GiB")}, "")
	if s.ErrorContains(err, `Reached maximum aggregate value "10GiB" for "limits.disk" in project "p1"`) {
		s.NotContains(err.Error(), "c1")
	}

	err = client.UpdateProfile("shared", api.ProfilePut{Devices: s.root("0")}, "")
	s.ErrorContains(err, `Root disks in project "p1" need a size because of its disk limits`)
	s.Equal("5GiB", s.rootSize(p1, "c1"))

	// A change within the limit goes through to the instance.
	s.NoError(client.UpdateProfile("shared", api.ProfilePut{Devices: s.root("8GiB")}, ""))
	s.Equal("8GiB", s.rootSize(p1, "c1"))
}

// TestDiskOnlyRestore checks that a disk-only restore is checked against the instance's own configuration, with the root disk at the size of the snapshot
// where that is larger (issue 677).
func (s *issue676Suite) TestDiskOnlyRestore() {
	_, p1 := s.setup(map[string]string{})

	restore := func(snapshot string, diskOnly bool) error {
		op, err := p1.UpdateInstance("c1", api.InstancePut{Restore: snapshot, DiskOnly: diskOnly}, "")
		if err != nil {
			return err
		}

		return op.Wait()
	}

	s.create("c1", []string{"default"}, s.root("0"))
	s.create("c2", []string{"default"}, s.root("1GiB"))
	s.Req.NoError(s.config(p1, "c1", map[string]string{"limits.memory": "1GiB"}))
	s.Req.NoError(s.config(p1, "c2", map[string]string{"limits.memory": "2GiB"}))

	// The snapshots were taken without a size, with a larger size, with more memory, and with a setting that the project restricts later.
	s.snapshot(p1, "none")
	s.Req.NoError(s.update(p1, "c1", s.root("5GiB")))
	s.snapshot(p1, "larger")
	s.Req.NoError(s.update(p1, "c1", s.root("1GiB")))
	s.Req.NoError(s.config(p1, "c1", map[string]string{"limits.memory": "3GiB"}))
	s.snapshot(p1, "memory")
	s.Req.NoError(s.config(p1, "c1", map[string]string{"limits.memory": "1GiB", "boot.host_shutdown_timeout": "10"}))
	s.snapshot(p1, "restricted")
	s.Req.NoError(s.config(p1, "c1", map[string]string{"boot.host_shutdown_timeout": ""}))

	s.Req.NoError(s.setLimit(p1, "limits.disk", "4GiB"))
	s.Req.NoError(s.setLimit(p1, "limits.memory", "4GiB"))
	s.Req.NoError(s.setLimit(p1, "restricted", "true"))

	s.ErrorContains(restore("none", false), `Root disks in project "p1" need a size because of its disk limits`)
	s.NoError(restore("none", true))
	s.ErrorContains(restore("larger", true), `Reached maximum aggregate value "4GiB" for "limits.disk" in project "p1"`)
	s.ErrorContains(restore("memory", false), `Reached maximum aggregate value "4GiB" for "limits.memory" in project "p1"`)
	s.NoError(restore("memory", true))
	s.ErrorContains(restore("restricted", false), "boot.host_shutdown_timeout")
	s.NoError(restore("restricted", true))

	inst, _, err := p1.GetInstance("c1")
	s.Req.NoError(err)
	s.Equal("1GiB", inst.ExpandedDevices["root"]["size"])
	s.Equal("1GiB", inst.Config["limits.memory"])
	s.NotContains(inst.Config, "boot.host_shutdown_timeout")
}

// TestShrinkOverLimit checks that a shrink of a root disk is accepted while the project is over its disk limit (issue 680).
func (s *issue676Suite) TestShrinkOverLimit() {
	_, p1 := s.setup(map[string]string{})

	s.create("c1", []string{"default"}, s.root("5GiB"))

	// A pool limit below the current use is accepted.
	s.NoError(s.setLimit(p1, "limits.disk.pool."+daemonTestSuiteDefaultStoragePool, "1GiB"))

	s.ErrorContains(s.update(p1, "c1", s.root("6GiB")), `Reached maximum aggregate value "1GiB"`)
	s.NoError(s.update(p1, "c1", s.root("3GiB")))
	s.Equal("3GiB", s.rootSize(p1, "c1"))
}

// issue676Instance is an instance with only the configuration that a restore check looks at.
type issue676Instance struct {
	instance.Instance
	local    deviceConfig.Devices
	expanded deviceConfig.Devices
}

// LocalConfig returns no configuration.
func (i *issue676Instance) LocalConfig() map[string]string {
	return nil
}

// LocalDevices returns the instance's own devices.
func (i *issue676Instance) LocalDevices() deviceConfig.Devices {
	return i.local
}

// ExpandedDevices returns the devices with those of the profiles.
func (i *issue676Instance) ExpandedDevices() deviceConfig.Devices {
	return i.expanded
}

// Profiles returns no profiles.
func (i *issue676Instance) Profiles() []api.Profile {
	return nil
}

// TestIssue677RestoredRootDisk checks the root disk that a disk-only restore is checked with.
func TestIssue677RestoredRootDisk(t *testing.T) {
	devices := func(size string, state string) deviceConfig.Devices {
		root := deviceConfig.Device{"type": "disk", "path": "/", "pool": "pa"}
		for key, value := range map[string]string{"size": size, "size.state": state} {
			if value != "" {
				root[key] = value
			}
		}

		return deviceConfig.Devices{"root": root}
	}

	rows := []struct {
		name     string
		own      deviceConfig.Devices
		snapshot deviceConfig.Devices
		want     deviceConfig.Devices
	}{
		{name: "same", own: devices("1GiB", ""), snapshot: devices("1024MiB", "")},
		{name: "smaller", own: devices("2GiB", "1GiB"), snapshot: devices("1GiB", "600MiB")},
		{name: "unset", own: devices("1GiB", "1GiB"), snapshot: devices("", "")},
		{name: "larger", own: devices("1GiB", "1GiB"), snapshot: devices("2GiB", "3GiB"), want: devices("2GiB", "3GiB")},
		{name: "below-default-state", own: devices("1GiB", ""), snapshot: devices("1GiB", "100MiB")},
		{name: "above-default-state", own: devices("1GiB", ""), snapshot: devices("1GiB", "1GiB"), want: devices("1GiB", "1GiB")},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			// The root disk comes from a profile, so the instance only gets a local one if it has to count as larger.
			inst := &issue676Instance{expanded: row.own}
			source := &issue676Instance{local: row.snapshot, expanded: row.snapshot}

			require.EqualValues(t, row.want.CloneNative(), snapshotRestoreConfig(inst, source, true).Devices)
			require.EqualValues(t, row.snapshot.CloneNative(), snapshotRestoreConfig(inst, source, false).Devices)
		})
	}
}
