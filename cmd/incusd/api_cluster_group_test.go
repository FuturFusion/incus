package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
)

// A project's stored cluster groups stay in use whether or not the project is restricted.
func TestClusterGroupUsedByStoredProjectGroups(t *testing.T) {
	tests := []struct {
		name   string
		config map[string]string
	}{
		{name: "enabled", config: map[string]string{"restricted": "true", "restricted.cluster.groups": " ga, gb "}},
		{name: "disabled", config: map[string]string{"restricted": "false", "restricted.cluster.groups": " ga, gb "}},
		{name: "unset", config: map[string]string{"restricted.cluster.groups": " ga, gb "}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			ctx := context.Background()
			projectID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})
			require.NoError(t, err)

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), projectID, tt.config)
			require.NoError(t, err)

			for _, name := range []string{"ga", "gb", "gc"} {
				_, err = dbCluster.CreateClusterGroup(ctx, tx.Tx(), dbCluster.ClusterGroup{Name: name})
				require.NoError(t, err)
			}

			for name, want := range map[string][]string{"ga": {"/1.0/projects/p1"}, "gb": {"/1.0/projects/p1"}, "gc": {}} {
				group, err := dbCluster.GetClusterGroup(ctx, tx.Tx(), name)
				require.NoError(t, err)

				usedBy, err := clusterGroupUsedBy(ctx, tx, group)
				require.NoError(t, err)
				assert.Equal(t, want, usedBy, name)
			}
		})
	}
}
