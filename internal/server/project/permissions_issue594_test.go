package project_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// The sum of disk sizes can't wrap around and end up below the limit.
func TestAllowInstanceCreation_HugeDisk(t *testing.T) {
	const huge = "9223372036854775807"

	rows := []struct {
		name         string
		recorded     bool
		instanceType api.InstanceType
		root         map[string]string
	}{
		{name: "two-disks", recorded: true, instanceType: api.InstanceTypeContainer, root: map[string]string{"size": huge}},
		{name: "vm-state", instanceType: api.InstanceTypeVM, root: map[string]string{"size": "1GiB", "size.state": huge}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			ctx := context.Background()
			id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
			require.NoError(t, err)

			err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.disk": "20GiB"})
			require.NoError(t, err)

			// Another instance that already counts against the limit.
			if row.recorded {
				instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{Project: "p1", Name: "c1", Type: instancetype.Container, Architecture: 1, Node: "none"})
				require.NoError(t, err)

				err = cluster.CreateInstanceDevices(ctx, tx.Tx(), instanceID, map[string]cluster.Device{"root": {Name: "root", Type: cluster.TypeDisk, Config: map[string]string{"path": "/", "pool": "pool1", "size": "1GiB"}}})
				require.NoError(t, err)
			}

			root := map[string]string{"type": "disk", "path": "/", "pool": "pool1"}
			for k, v := range row.root {
				root[k] = v
			}

			req := api.InstancesPost{Name: "new", Type: row.instanceType, InstancePut: api.InstancePut{Profiles: []string{}, Devices: map[string]map[string]string{"root": root}}}
			err = project.AllowInstanceCreation(tx, "p1", req)
			require.ErrorContains(t, err, `Reached maximum aggregate value "20GiB" for "limits.disk"`)
		})
	}
}
