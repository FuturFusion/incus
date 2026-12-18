//go:build linux && cgo && !agent

package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// instanceByVolumeNameInstance supplies the identity of a loaded test instance.
type instanceByVolumeNameInstance struct {
	instance.Instance

	name    string
	project string
}

// Name returns the instance name.
func (i *instanceByVolumeNameInstance) Name() string {
	return i.name
}

// Project returns the instance project.
func (i *instanceByVolumeNameInstance) Project() api.Project {
	return api.Project{Name: i.project}
}

// TestInstanceByVolumeNameConsumerIdentity checks volume consumer identity and ambiguity.
func TestInstanceByVolumeNameConsumerIdentity(t *testing.T) {
	tests := []struct {
		name        string
		consumers   []cluster.Instance
		deviceNames []string
		wantProject string
		wantName    string
		wantErr     error
		wantErrText string
	}{
		{
			name:    "unattached",
			wantErr: ErrVolumeNotAttachedToRunningInstance,
		},
		{
			name:        "default_single",
			consumers:   []cluster.Instance{{Project: api.ProjectDefaultName, Name: "v1", Type: instancetype.VM}},
			deviceNames: []string{"data"},
			wantProject: api.ProjectDefaultName,
			wantName:    "v1",
		},
		{
			name:        "shared_project_single",
			consumers:   []cluster.Instance{{Project: "p2", Name: "v1", Type: instancetype.VM}},
			deviceNames: []string{"data"},
			wantProject: "p2",
			wantName:    "v1",
		},
		{
			name:        "same_name_two_projects",
			consumers:   []cluster.Instance{{Project: api.ProjectDefaultName, Name: "v1", Type: instancetype.VM}, {Project: "p2", Name: "v1", Type: instancetype.VM}},
			deviceNames: []string{"data"},
			wantErrText: "Volume is attached to multiple instances",
		},
		{
			name:        "two_names_same_project",
			consumers:   []cluster.Instance{{Project: api.ProjectDefaultName, Name: "v1", Type: instancetype.VM}, {Project: api.ProjectDefaultName, Name: "v2", Type: instancetype.VM}},
			deviceNames: []string{"data"},
			wantErrText: "Volume is attached to multiple instances",
		},
		{
			name:        "one_vm_two_devices",
			consumers:   []cluster.Instance{{Project: "p2", Name: "v1", Type: instancetype.VM}},
			deviceNames: []string{"data", "data2"},
			wantProject: "p2",
			wantName:    "v1",
		},
		{
			name:        "container",
			consumers:   []cluster.Instance{{Project: api.ProjectDefaultName, Name: "c1", Type: instancetype.Container}},
			deviceNames: []string{"data"},
			wantErrText: "Volume is attached to a container",
		},
		{
			name:        "other_names_two_projects",
			consumers:   []cluster.Instance{{Project: api.ProjectDefaultName, Name: "v1", Type: instancetype.VM}, {Project: "p2", Name: "v2", Type: instancetype.VM}},
			deviceNames: []string{"data"},
			wantErrText: "Volume is attached to multiple instances",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			s, cleanup := state.NewTestState(t)
			t.Cleanup(cleanup)

			oldStorageRemoteDriverNames := db.StorageRemoteDriverNames
			oldInstanceLoad := instance.Load
			t.Cleanup(func() {
				db.StorageRemoteDriverNames = oldStorageRemoteDriverNames
				instance.Load = oldInstanceLoad
			})

			db.StorageRemoteDriverNames = func() []string {
				return nil
			}

			instance.Load = func(_ *state.State, args db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				return &instanceByVolumeNameInstance{
					name:    args.Name,
					project: args.Project,
				}, nil
			}

			created := time.Now().UTC()
			err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				localName, err := tx.GetLocalNodeName(ctx)
				if err != nil {
					return err
				}

				poolID, err := tx.CreateStoragePool(ctx, "sharedpool", "", "dir", nil)
				if err != nil {
					return err
				}

				err = tx.StoragePoolCreated("sharedpool")
				if err != nil {
					return err
				}

				_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "shared", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"security.shared": "true"}, db.StoragePoolVolumeContentTypeBlock, created)
				if err != nil {
					return err
				}

				_, err = cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p2"})
				if err != nil {
					return err
				}

				for _, consumer := range tt.consumers {
					consumer.Node = localName
					consumer.Architecture = 1
					consumer.CreationDate = created

					instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), consumer)
					if err != nil {
						return err
					}

					deviceConfig := make(map[string]map[string]string, len(tt.deviceNames))
					for _, deviceName := range tt.deviceNames {
						deviceConfig[deviceName] = map[string]string{
							"type":   "disk",
							"pool":   "sharedpool",
							"source": "shared",
						}
					}

					devices, err := cluster.APIToDevices(deviceConfig)
					if err != nil {
						return err
					}

					err = cluster.CreateInstanceDevices(ctx, tx.Tx(), instanceID, devices)
					if err != nil {
						return err
					}
				}

				return nil
			})
			require.NoError(t, err)

			s.OS.MockMode = false
			inst, deviceName, err := InstanceByVolumeName(s, "sharedpool", api.ProjectDefaultName, "shared", db.StoragePoolVolumeTypeCustom)
			if tt.wantErr != nil || tt.wantErrText != "" {
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.EqualError(t, err, tt.wantErrText)
				}

				require.Nil(t, inst)
				require.Empty(t, deviceName)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, inst)
			require.Equal(t, tt.wantProject, inst.Project().Name)
			require.Equal(t, tt.wantName, inst.Name())
			require.Contains(t, tt.deviceNames, deviceName)
		})
	}
}
