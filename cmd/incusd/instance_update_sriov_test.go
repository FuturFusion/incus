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

type sriov269UpdateTestSuite struct {
	daemonTestSuite
}

// TestInstanceUpdateSRIOVTestSuite runs the SR-IOV device update tests.
func TestInstanceUpdateSRIOVTestSuite(t *testing.T) {
	suite.Run(t, &sriov269UpdateTestSuite{})
}

// createContainer creates a stopped container with the given devices.
func (s *sriov269UpdateTestSuite) createContainer(name string, devices deviceConfig.Devices) {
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

	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Devices: devices}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)
}

// loadContainer loads the container from the database.
func (s *sriov269UpdateTestSuite) loadContainer(name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Require().NoError(err)

	return inst
}

// updateDevices applies local devices using freshly loaded instance configuration.
func (s *sriov269UpdateTestSuite) updateDevices(name string, devices deviceConfig.Devices) error {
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

// TestBootPriority checks that SR-IOV boot priority changes persist without recreating the NIC.
func (s *sriov269UpdateTestSuite) TestBootPriority() {
	root := deviceConfig.Device{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}
	base := deviceConfig.Device{"type": "nic", "nictype": "sriov", "parent": "eth0", "name": "eth0"}
	with := func(kv ...string) deviceConfig.Device {
		conf := base.Clone()
		for i := 0; i < len(kv); i += 2 {
			conf[kv[i]] = kv[i+1]
		}

		return conf
	}

	tests := []struct {
		name   string
		before deviceConfig.Device
		after  deviceConfig.Device
	}{
		{name: "set", before: with(), after: with("boot.priority", "1")},
		{name: "change", before: with("boot.priority", "1"), after: with("boot.priority", "2")},
		{name: "remove", before: with("boot.priority", "2"), after: with()},
		{name: "change_with_user_key", before: with("boot.priority", "1", "user.note", "x"), after: with("boot.priority", "2", "user.note", "y")},
	}

	for i, tc := range tests {
		s.Run(tc.name, func() {
			name := fmt.Sprintf("sriov269-%d", i+1)
			s.createContainer(name, deviceConfig.Devices{"root": root.Clone(), "eth0": tc.before.Clone()})
			inst := s.loadContainer(name)
			s.Require().Equal(tc.before, inst.LocalDevices()["eth0"])

			// A same-type remove and add clears this key, an update keeps it.
			err := inst.VolatileSet(map[string]string{"volatile.eth0.name": "eth0"})
			s.Require().NoError(err)

			err = s.updateDevices(name, deviceConfig.Devices{"root": root.Clone(), "eth0": tc.after.Clone()})
			s.NoError(err)

			inst = s.loadContainer(name)
			s.Equal(tc.after, inst.LocalDevices()["eth0"])
			s.Equal("eth0", inst.LocalConfig()["volatile.eth0.name"], "the NIC must be updated, not recreated")
		})
	}
}
