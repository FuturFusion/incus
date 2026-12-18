package main

import (
	"context"
	"net/http"
	"net/http/httptest"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
)

// TestCopyRedirectInheritsSource checks copy inheritance before either migration redirection or plain-copy validation.
func (s *containerTestSuite) TestCopyRedirectInheritsSource() {
	require := s.Require()
	ctx := context.Background()
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	require.NoError(err)

	source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Project: api.ProjectDefaultName,
		Type:    instancetype.Container,
		Name:    "copy-source",
		Config: map[string]string{
			"user.inherit":              "source",
			"user.override":             "source",
			"user.empty":                "source",
			"volatile.base_image":       "base-image",
			"volatile.last_state.power": instance.PowerStateStopped,
		},
		Devices: deviceConfig.Devices{
			"root": {
				"type": "disk",
				"path": "/",
				"pool": "poolB",
				"size": "1GiB",
			},
			"marker": {"type": "none"},
		},
	}, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)
	defer func() { _ = source.Delete(true, true) }()

	source, err = instance.LoadByProjectAndName(st, api.ProjectDefaultName, source.Name())
	require.NoError(err)
	require.Equal("base-image", source.LocalConfig()["volatile.base_image"])
	require.Equal(instance.PowerStateStopped, source.LocalConfig()["volatile.last_state.power"])

	architecture, err := osarch.ArchitectureName(source.Architecture())
	require.NoError(err)

	for _, name := range []string{"omitted", "overrides", "plain"} {
		s.Run(name, func() {
			require := s.Require()
			copyState := s.d.State()
			copyState.ServerClustered = name != "plain"
			copyState.ServerName = source.Location() + "-target"

			req := api.InstancesPost{
				InstancePut: api.InstancePut{
					Architecture: architecture,
					Profiles:     []string{"default"},
				},
				Name: "copy-target",
				Type: api.InstanceTypeContainer,
				Source: api.InstanceSource{
					Type:   "copy",
					Source: source.Name(),
				},
			}

			wantOverride := "source"
			wantEmpty := "source"
			wantRoot := map[string]string{
				"type": "disk",
				"path": "/",
				"pool": "poolB",
				"size": "1GiB",
			}

			switch name {
			case "overrides":
				req.Config = map[string]string{"user.override": "request", "user.empty": ""}
				req.Devices = map[string]map[string]string{
					"root": {
						"type": "disk",
						"path": "/",
						"pool": daemonTestSuiteDefaultStoragePool,
					},
				}

				wantOverride = "request"
				wantEmpty = ""
				wantRoot["pool"] = daemonTestSuiteDefaultStoragePool
				delete(wantRoot, "size")
			case "plain":
				req.Type = api.InstanceTypeVM
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, copyState, r, api.ProjectDefaultName, nil, &req)
			require.Equal(http.StatusBadRequest, resp.Code())
			if name == "plain" {
				require.Equal("Instance type should not be specified or should match source type", resp.String())
			} else {
				require.Equal("The source instance is currently offline", resp.String())
			}

			require.Equal("copy", req.Source.Type)
			require.Equal("source", req.Config["user.inherit"])
			require.Equal(wantOverride, req.Config["user.override"])
			require.Contains(req.Config, "user.empty")
			require.Equal(wantEmpty, req.Config["user.empty"])
			require.Equal("base-image", req.Config["volatile.base_image"])
			require.NotContains(req.Config, "volatile.last_state.power")
			require.NotContains(req.Config, "volatile.uuid")
			require.Equal(wantRoot, req.Devices["root"])
			require.Equal(map[string]string{"type": "none"}, req.Devices["marker"])

			poolName, _, _, _, poolResp := instanceFindStoragePool(ctx, copyState, api.ProjectDefaultName, &req)
			require.Nil(poolResp)
			require.Equal(wantRoot["pool"], poolName)
		})
	}
}

// TestCopyRedirectRechecksRestrictions checks inherited config against the destination project before redirection.
func (s *containerTestSuite) TestCopyRedirectRechecksRestrictions() {
	require := s.Require()
	ctx := context.Background()
	st := s.d.State()
	targetProject := "p107"

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	require.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: targetProject})
		if err != nil {
			return err
		}

		return cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{
			"restricted":               "true",
			"features.profiles":        "true",
			"features.storage.volumes": "true",
		})
	})
	require.NoError(err)

	tests := []struct {
		name       string
		privileged bool
	}{
		{name: "privileged", privileged: true},
		{name: "unprivileged"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			config := map[string]string{}
			if tt.privileged {
				config["security.privileged"] = "true"
			}

			source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
				Project:  api.ProjectDefaultName,
				Type:     instancetype.Container,
				Name:     "copy-" + tt.name,
				Config:   config,
				Profiles: []api.Profile{},
				Devices: deviceConfig.Devices{
					"root": {
						"type": "disk",
						"path": "/",
						"pool": "poolB",
					},
				},
			}, nil, true, true, false)
			require.NoError(err)
			op.Done(nil)
			defer func() { _ = source.Delete(true, true) }()

			architecture, err := osarch.ArchitectureName(source.Architecture())
			require.NoError(err)

			req := api.InstancesPost{
				InstancePut: api.InstancePut{
					Architecture: architecture,
					Config:       map[string]string{},
					Profiles:     []string{},
				},
				Name: "copy-target",
				Type: api.InstanceTypeContainer,
				Source: api.InstanceSource{
					Type:    "copy",
					Source:  source.Name(),
					Project: api.ProjectDefaultName,
				},
			}

			err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return project.AllowInstanceCreation(tx, targetProject, req)
			})
			require.NoError(err)

			copyState := s.d.State()
			copyState.ServerClustered = true
			copyState.ServerName = source.Location() + "-target"
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, copyState, r, targetProject, nil, &req)
			require.Equal("copy", req.Source.Type)
			if tt.privileged {
				require.Contains(resp.String(), "Privileged containers are forbidden")
				require.NotEqual("The source instance is currently offline", resp.String())
				require.Equal("true", req.Config["security.privileged"])
			} else {
				require.Equal(http.StatusBadRequest, resp.Code())
				require.Equal("The source instance is currently offline", resp.String())
				require.NotContains(req.Config, "security.privileged")
			}
		})
	}
}

// TestCopyRedirectRefreshPreservesDevices checks refresh device inputs and inherited device restrictions.
func (s *containerTestSuite) TestCopyRedirectRefreshPreservesDevices() {
	require := s.Require()
	ctx := context.Background()
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	require.NoError(err)

	source, op, _, err := instance.CreateInternal(st, db.InstanceArgs{
		Project: api.ProjectDefaultName,
		Type:    instancetype.Container,
		Name:    "copy-refresh-source",
		Config:  map[string]string{"user.inherit": "source"},
		Devices: deviceConfig.Devices{
			"root": {
				"type": "disk",
				"path": "/",
				"pool": "poolB",
			},
			"host": {
				"type":   "disk",
				"path":   "/mnt/source",
				"source": s.tmpdir,
			},
		},
	}, nil, true, true, false)
	require.NoError(err)
	op.Done(nil)
	defer func() { _ = source.Delete(true, true) }()

	architecture, err := osarch.ArchitectureName(source.Architecture())
	require.NoError(err)

	for _, name := range []string{"sparse", "restricted-device"} {
		s.Run(name, func() {
			require := s.Require()
			targetArgs := db.InstanceArgs{
				Project: api.ProjectDefaultName,
				Type:    instancetype.Container,
				Name:    "copy-target",
			}

			profiles := []string{"default"}
			if name == "restricted-device" {
				targetArgs.Project = "p107"
				targetArgs.Profiles = []api.Profile{}
				targetArgs.Devices = deviceConfig.Devices{
					"root": {
						"type": "disk",
						"path": "/",
						"pool": daemonTestSuiteDefaultStoragePool,
					},
				}

				profiles = []string{}
				err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: targetArgs.Project})
					if err != nil {
						return err
					}

					return cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{
						"restricted":               "true",
						"restricted.devices.disk":  "block",
						"features.profiles":        "true",
						"features.storage.volumes": "true",
					})
				})
				require.NoError(err)
			}

			target, targetOp, _, err := instance.CreateInternal(st, targetArgs, nil, true, true, false)
			require.NoError(err)
			targetOp.Done(nil)
			defer func() { _ = target.Delete(true, true) }()

			if name == "sparse" {
				require.NotContains(target.LocalDevices(), "root")
			}

			require.Equal(daemonTestSuiteDefaultStoragePool, target.ExpandedDevices()["root"]["pool"])

			req := api.InstancesPost{
				InstancePut: api.InstancePut{
					Architecture: architecture,
					Profiles:     profiles,
				},
				Name: target.Name(),
				Type: api.InstanceTypeContainer,
				Source: api.InstanceSource{
					Type:    "copy",
					Source:  source.Name(),
					Project: api.ProjectDefaultName,
					Refresh: true,
				},
			}

			err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return project.AllowInstanceCreation(tx, targetArgs.Project, req)
			})
			require.NoError(err)

			copyState := s.d.State()
			copyState.ServerClustered = true
			copyState.ServerName = source.Location() + "-target"
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
			resp := createFromCopy(ctx, copyState, r, targetArgs.Project, nil, &req)
			require.Equal("copy", req.Source.Type)
			require.True(req.Source.Refresh)
			require.Equal("source", req.Config["user.inherit"])

			if name == "restricted-device" {
				require.Contains(resp.String(), "Invalid device \"host\"")
				require.Contains(resp.String(), "Disk devices are forbidden")
				require.NotEqual("The source instance is currently offline", resp.String())
				return
			}

			require.Equal(http.StatusBadRequest, resp.Code())
			require.Equal("The source instance is currently offline", resp.String())
			require.Empty(req.Devices)
			require.NotContains(req.Devices, "root")
			require.NotContains(req.Devices, "host")

			poolName, _, _, _, poolResp := instanceFindStoragePool(ctx, copyState, targetArgs.Project, &req)
			require.Nil(poolResp)
			require.Equal(daemonTestSuiteDefaultStoragePool, poolName)
		})
	}
}
