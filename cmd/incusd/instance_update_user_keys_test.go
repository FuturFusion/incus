package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

type instanceUpdateUserKeysTestSuite struct {
	daemonTestSuite
}

// TestInstanceUpdateUserKeysTestSuite runs the instance update tests for device user.* keys.
func TestInstanceUpdateUserKeysTestSuite(t *testing.T) {
	suite.Run(t, &instanceUpdateUserKeysTestSuite{})
}

// createContainer creates the stopped container name with the given config and devices.
func (s *instanceUpdateUserKeysTestSuite) createContainer(name string, config map[string]string, devices deviceConfig.Devices) {
	st := s.d.State()
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now().UTC())

		return err
	})
	s.Require().NoError(err)

	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Config: config, Devices: devices}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)
}

// loadContainer loads the container name from the database.
func (s *instanceUpdateUserKeysTestSuite) loadContainer(name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Require().NoError(err)

	return inst
}

// updateDevices applies a new set of local devices to the container name.
func (s *instanceUpdateUserKeysTestSuite) updateDevices(name string, devices deviceConfig.Devices) error {
	inst := s.loadContainer(name)

	return inst.Update(db.InstanceArgs{
		Type:         instancetype.Container,
		Architecture: inst.Architecture(),
		Profiles:     inst.Profiles(),
		Config:       inst.LocalConfig(),
		Devices:      devices,
		Name:         name,
		Project:      api.ProjectDefaultName,
	}, true)
}

// TestNoneUserKeys checks that user.* key changes are applied to a device type without update support.
func (s *instanceUpdateUserKeysTestSuite) TestNoneUserKeys() {
	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	tests := []struct {
		name   string
		before deviceConfig.Device
		after  deviceConfig.Device
	}{
		{name: "add", before: deviceConfig.Device{"type": "none"}, after: deviceConfig.Device{"type": "none", "user.note": "x"}},
		{name: "change", before: deviceConfig.Device{"type": "none", "user.note": "x"}, after: deviceConfig.Device{"type": "none", "user.note": "y"}},
		{name: "remove", before: deviceConfig.Device{"type": "none", "user.note": "x"}, after: deviceConfig.Device{"type": "none"}},
		{name: "remove one of two", before: deviceConfig.Device{"type": "none", "user.a": "1", "user.b": "2"}, after: deviceConfig.Device{"type": "none", "user.a": "1"}},
	}

	for i, tc := range tests {
		s.Run(tc.name, func() {
			name := fmt.Sprintf("c%d", i+1)
			s.createContainer(name, nil, deviceConfig.Devices{"root": root.Clone(), "n": tc.before.Clone()})

			s.Require().NoError(s.updateDevices(name, deviceConfig.Devices{"root": root.Clone(), "n": tc.after.Clone()}))
			s.Equal(tc.after, s.loadContainer(name).LocalDevices()["n"])
		})
	}
}

// TestRootSizeWithUserKeys checks that a root disk size change still reaches the disk when user.* keys change too.
func (s *instanceUpdateUserKeysTestSuite) TestRootSizeWithUserKeys() {
	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	with := func(kv ...string) deviceConfig.Device {
		dev := root.Clone()
		for i := 0; i < len(kv); i += 2 {
			dev[kv[i]] = kv[i+1]
		}

		return dev
	}

	tests := []struct {
		name   string
		before deviceConfig.Device
		after  deviceConfig.Device
	}{
		{name: "grow and add user key", before: with("size", "10GiB"), after: with("size", "20GiB", "user.note", "x")},
		{name: "grow and remove user key", before: with("size", "10GiB", "user.note", "x"), after: with("size", "20GiB")},
		{name: "drop size and change user key", before: with("size", "10GiB", "user.note", "before"), after: with("user.note", "after")},
		{name: "set size and change user key", before: with("user.note", "before"), after: with("size", "20GiB", "user.note", "after")},
	}

	for i, tc := range tests {
		s.Run(tc.name, func() {
			name := fmt.Sprintf("c%d", i+1)
			s.createContainer(name, map[string]string{"volatile.root.apply_quota": "true"}, deviceConfig.Devices{"root": tc.before.Clone()})
			s.Require().Equal("true", s.loadContainer(name).LocalConfig()["volatile.root.apply_quota"])

			s.Require().NoError(s.updateDevices(name, deviceConfig.Devices{"root": tc.after.Clone()}))
			inst := s.loadContainer(name)
			s.Equal(tc.after, inst.LocalDevices()["root"])
			s.Empty(inst.LocalConfig()["volatile.root.apply_quota"], "the size change must reach the root disk")
		})
	}
}
