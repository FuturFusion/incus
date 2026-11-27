package project_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"maps"
	"math/big"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/certificate"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// If there's no limit configured on the project, the check passes.
func TestAllowInstanceCreation_NotConfigured(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	req := api.InstancesPost{
		Name: "c1",
		Type: api.InstanceTypeContainer,
	}

	err := project.AllowInstanceCreation(tx, "default", req)
	assert.NoError(t, err)
}

// If a limit is configured and the current number of instances is below it, the check passes.
func TestAllowInstanceCreation_Below(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.containers": "5"})
	require.NoError(t, err)

	_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "c1",
		Type:         instancetype.Container,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	req := api.InstancesPost{
		Name: "c2",
		Type: api.InstanceTypeContainer,
	}

	err = project.AllowInstanceCreation(tx, "p1", req)
	assert.NoError(t, err)
}

// If a limit is configured and it matches the current number of instances, the
// check fails.
func TestAllowInstanceCreation_Above(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.containers": "1"})
	require.NoError(t, err)

	_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "c1",
		Type:         instancetype.Container,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	req := api.InstancesPost{
		Name: "c2",
		Type: api.InstanceTypeContainer,
	}

	err = project.AllowInstanceCreation(tx, "p1", req)
	assert.EqualError(t, err, `Reached maximum number of instances of type "container" in project "p1"`)
}

// If a limit is configured, but for a different instance type, the check
// passes.
func TestAllowInstanceCreation_DifferentType(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.containers": "1"})
	require.NoError(t, err)

	_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "vm1",
		Type:         instancetype.VM,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	req := api.InstancesPost{
		Name: "c2",
		Type: api.InstanceTypeContainer,
	}

	err = project.AllowInstanceCreation(tx, "p1", req)
	assert.NoError(t, err)
}

// If a limit is configured, but the limit on instances is more
// restrictive, the check fails.
func TestAllowInstanceCreation_AboveInstances(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.containers": "5", "limits.instances": "1"})
	require.NoError(t, err)

	_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "c1",
		Type:         instancetype.Container,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	req := api.InstancesPost{
		Name: "c2",
		Type: api.InstanceTypeContainer,
	}

	err = project.AllowInstanceCreation(tx, "p1", req)
	assert.EqualError(t, err, `Reached maximum number of instances in project "p1"`)
}

// If the recorded instances fit within the limit, the post-insert check passes.
func TestCheckLimits_AtLimit(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.instances": "1"})
	require.NoError(t, err)

	_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "c1",
		Type:         instancetype.Container,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	err = project.CheckLimits(tx, "p1", 0, nil)
	assert.NoError(t, err)
}

// If more instances got recorded than the limit allows, the post-insert check fails.
func TestCheckLimits_AboveInstances(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"limits.instances": "1"})
	require.NoError(t, err)

	for _, name := range []string{"c1", "c2"} {
		_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Project:      "p1",
			Name:         name,
			Type:         instancetype.Container,
			Architecture: 1,
			Node:         "none",
		})
		require.NoError(t, err)
	}

	err = project.CheckLimits(tx, "p1", 0, nil)
	assert.EqualError(t, err, `Reached maximum number of instances in project "p1"`)
}

// If an instance got recorded with something the project's restrictions forbid, the post-insert check fails.
func TestCheckRecordedInstance_Restricted(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
	require.NoError(t, err)

	instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "c1",
		Type:         instancetype.Container,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	err = cluster.CreateInstanceConfig(ctx, tx.Tx(), instanceID, map[string]string{"limits.cpu": "1"})
	require.NoError(t, err)

	err = project.CheckRecordedInstance(tx, "p1", "c1")
	assert.NoError(t, err)

	err = cluster.CreateInstanceConfig(ctx, tx.Tx(), instanceID, map[string]string{"security.privileged": "true"})
	require.NoError(t, err)

	err = project.CheckRecordedInstance(tx, "p1", "c1")
	assert.ErrorContains(t, err, `Privileged containers are forbidden`)

	// Another instance that predates a restriction isn't in the way.
	_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "c2",
		Type:         instancetype.Container,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	err = project.CheckRecordedInstance(tx, "p1", "c2")
	assert.NoError(t, err)
}

// A profile with a forbidden low-level key can't be created in a restricted project.
func TestAllowProfileCreation_Restricted(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
	require.NoError(t, err)

	req := api.ProfilesPost{
		Name: "evil",
		ProfilePut: api.ProfilePut{
			Config: map[string]string{"raw.lxc": "lxc.hook.pre-start=/bin/true"},
		},
	}

	err = project.AllowProfileCreation(tx, "p1", req)
	assert.ErrorContains(t, err, `Use of low-level config "raw.lxc" on profile "evil"`)

	req.Config = map[string]string{"limits.cpu": "1"}
	err = project.AllowProfileCreation(tx, "p1", req)
	assert.NoError(t, err)
}

// The VRF of a routed NIC has to be listed in restricted.networks.access.
func TestAllowProfileCreation_RestrictedNetworksAccessVRF(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "restricted.devices.nic": "allow", "restricted.networks.access": "vrf0"})
	require.NoError(t, err)

	req := api.ProfilesPost{
		Name: "routed",
		ProfilePut: api.ProfilePut{
			Devices: map[string]map[string]string{"eth0": {"type": "nic", "nictype": "routed", "vrf": "br1"}},
		},
	}

	err = project.AllowProfileCreation(tx, "p1", req)
	assert.ErrorContains(t, err, "VRF not allowed in project")

	req.Devices["eth0"]["vrf"] = "vrf0"
	err = project.AllowProfileCreation(tx, "p1", req)
	assert.NoError(t, err)
}

// Pull mode migration is refused in a restricted project.
func TestAllowInstanceMigrationSource_Restricted(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
	require.NoError(t, err)

	req := api.InstancesPost{
		Name: "c1",
		Type: api.InstanceTypeContainer,
		Source: api.InstanceSource{
			Type:    "migration",
			Mode:    "pull",
			Refresh: true,
		},
	}

	err = project.AllowInstanceMigrationSource(tx, "p1", req)
	assert.EqualError(t, err, "Restricted projects aren't allowed to use pull mode migration")

	req.Source.Mode = "push"
	err = project.AllowInstanceMigrationSource(tx, "p1", req)
	assert.NoError(t, err)
}

// If a direct targeting is blocked, the check fails.
func TestCheckClusterTargetRestriction_RestrictedTrue(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "restricted.cluster.target": "block"})
	require.NoError(t, err)

	dbProject, err := cluster.GetProject(ctx, tx.Tx(), "p1")
	require.NoError(t, err)

	p, err := dbProject.ToAPI(ctx, tx.Tx())
	require.NoError(t, err)

	req := &http.Request{}
	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverTLS, logger.Log, &certificate.Cache{})
	require.NoError(t, err)

	err = project.CheckClusterTargetRestriction(authorizer, req, p, "n1")
	assert.EqualError(t, err, "This project doesn't allow cluster member targeting")
}

// If a direct targeting is blocked but the user can override it, the check passes.
func TestCheckClusterTargetRestriction_RestrictedTrueWithOverride(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "restricted.cluster.target": "block"})
	require.NoError(t, err)

	dbProject, err := cluster.GetProject(ctx, tx.Tx(), "p1")
	require.NoError(t, err)

	p, err := dbProject.ToAPI(ctx, tx.Tx())
	require.NoError(t, err)

	req := &http.Request{
		URL: &api.NewURL().Path("1.0", "instances").WithQuery("target", "node01").URL,
	}

	req = req.WithContext(context.WithValue(req.Context(), request.CtxProtocol, "tls"))
	req = req.WithContext(context.WithValue(req.Context(), request.CtxUsername, "my-certificate-fingerprint"))
	certificateCache := &certificate.Cache{}

	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test"},
		NotBefore:             now,
		NotAfter:              now.Add(5 * time.Minute),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &privKey.PublicKey, privKey)
	require.NoError(t, err)

	// Setting the certificate and not projects means the certificate is not restricted and therefore the user is an
	// admin that can override the cluster target restriction.
	certificateCache.SetCertificates([]*api.Certificate{{
		Fingerprint: "my-certificate-fingerprint",
		CertificatePut: api.CertificatePut{
			Type:        api.CertificateTypeClient,
			Certificate: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		},
	}})

	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverTLS, logger.Log, certificateCache)
	require.NoError(t, err)

	err = project.CheckClusterTargetRestriction(authorizer, req, p, "n1")
	assert.Nil(t, err)
}

// If a direct targeting is allowed, the check passes.
func TestCheckClusterTargetRestriction_RestrictedFalse(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "false", "restricted.cluster.target": "block"})
	require.NoError(t, err)

	dbProject, err := cluster.GetProject(ctx, tx.Tx(), "p1")
	require.NoError(t, err)

	p, err := dbProject.ToAPI(ctx, tx.Tx())
	require.NoError(t, err)

	req := &http.Request{}
	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverTLS, logger.Log, &certificate.Cache{})
	require.NoError(t, err)

	err = project.CheckClusterTargetRestriction(authorizer, req, p, "n1")
	assert.NoError(t, err)
}

// Count limits exempt only copy or migration refreshes with an existing target.
func TestAllowInstanceCreation_RefreshCountLimits(t *testing.T) {
	copyRefresh := api.InstanceSource{Type: "copy", Source: "src", Refresh: true}
	containerLimit := `Reached maximum number of instances of type "container" in project "p1"`

	tests := []struct {
		name     string
		config   map[string]string
		instType instancetype.Type
		req      api.InstancesPost
		err      string
	}{
		{
			name:     "copy-container",
			config:   map[string]string{"limits.containers": "1"},
			instType: instancetype.Container,
			req:      api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: copyRefresh},
		},
		{
			name:     "copy-vm",
			config:   map[string]string{"limits.virtual-machines": "1"},
			instType: instancetype.VM,
			req:      api.InstancesPost{Name: "c1", Type: api.InstanceTypeVM, Source: copyRefresh},
		},
		{
			name:     "copy-total",
			config:   map[string]string{"limits.instances": "1"},
			instType: instancetype.Container,
			req:      api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: copyRefresh},
		},
		{
			name:     "migration-push",
			config:   map[string]string{"limits.containers": "1"},
			instType: instancetype.Container,
			req:      api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "migration", Mode: "push", Refresh: true}},
		},
		{
			name:     "absent-refresh-target",
			config:   map[string]string{"limits.containers": "1"},
			instType: instancetype.Container,
			req:      api.InstancesPost{Name: "c2", Type: api.InstanceTypeContainer, Source: copyRefresh},
			err:      containerLimit,
		},
		{
			name:     "non-refresh-migration-existing-name",
			config:   map[string]string{"limits.containers": "1"},
			instType: instancetype.Container,
			req:      api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "migration", Mode: "push"}},
			err:      containerLimit,
		},
		{
			name:     "other-source-refresh-flag",
			config:   map[string]string{"limits.containers": "1"},
			instType: instancetype.Container,
			req:      api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "image", Alias: "a", Refresh: true}},
			err:      containerLimit,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			ctx := context.Background()
			id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
			require.NoError(t, err)

			err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, tt.config)
			require.NoError(t, err)

			_, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
				Project:      "p1",
				Name:         "c1",
				Type:         tt.instType,
				Architecture: 1,
				Node:         "none",
			})
			require.NoError(t, err)

			req := tt.req
			req.Profiles = []string{}

			err = project.AllowInstanceCreation(tx, "p1", req)
			if tt.err == "" {
				assert.NoError(t, err)
			} else {
				assert.EqualError(t, err, tt.err)
			}
		})
	}
}

// Refreshes of existing instances still undergo restriction and aggregate checks.
func TestAllowInstanceCreation_RefreshStillValidatesRequest(t *testing.T) {
	tests := []struct {
		name       string
		config     map[string]string
		instConfig map[string]string
		put        api.InstancePut
		err        string
	}{
		{
			name: "restricted-device",
			config: map[string]string{
				"limits.containers":        "1",
				"restricted":               "true",
				"restricted.devices.disk":  "block",
				"features.profiles":        "true",
				"features.storage.volumes": "true",
			},
			put: api.InstancePut{
				Profiles: []string{},
				Devices: map[string]map[string]string{
					"host": {"type": "disk", "source": "/srv/host", "path": "/mnt/host"},
				},
			},
			err: `Failed checking if instance creation allowed: Invalid device "host" on container "c1" of project "p1": Disk devices are forbidden`,
		},
		{
			name:       "request-exceeds-memory-limit",
			config:     map[string]string{"limits.containers": "1", "limits.memory": "4GiB"},
			instConfig: map[string]string{"limits.memory": "1GiB"},
			put: api.InstancePut{
				Profiles: []string{},
				Config:   map[string]string{"limits.memory": "5GiB"},
			},
			err: `Failed checking if instance creation allowed: Reached maximum aggregate value "4GiB" for "limits.memory" in project "p1"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			ctx := context.Background()
			id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
			require.NoError(t, err)

			err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, tt.config)
			require.NoError(t, err)

			instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
				Project:      "p1",
				Name:         "c1",
				Type:         instancetype.Container,
				Architecture: 1,
				Node:         "none",
			})
			require.NoError(t, err)

			if tt.instConfig != nil {
				err = cluster.CreateInstanceConfig(ctx, tx.Tx(), instID, tt.instConfig)
				require.NoError(t, err)
			}

			req := api.InstancesPost{
				InstancePut: tt.put,
				Name:        "c1",
				Type:        api.InstanceTypeContainer,
				Source:      api.InstanceSource{Type: "copy", Source: "src", Refresh: true},
			}

			err = project.AllowInstanceCreation(tx, "p1", req)
			assert.EqualError(t, err, tt.err)
		})
	}
}

// Stored cluster group restrictions only narrow automatic placement while the project is restricted.
func TestGetRestrictedClusterGroups(t *testing.T) {
	tests := []struct {
		name       string
		config     map[string]string
		wantGroups []string
		wantNames  []string
	}{
		{name: "disabled", config: map[string]string{"restricted": "false", "restricted.cluster.groups": " ga "}, wantNames: []string{"a", "b"}},
		{name: "unset", config: map[string]string{"restricted.cluster.groups": " ga "}, wantNames: []string{"a", "b"}},
		{name: "enabled", config: map[string]string{"restricted": "true", "restricted.cluster.groups": " ga "}, wantGroups: []string{"ga"}, wantNames: []string{"a"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx, cleanup := db.NewTestClusterTx(t)
			defer cleanup()

			ctx := context.Background()
			for _, member := range []struct{ name, address, group string }{{"a", "10.0.0.1:8443", "ga"}, {"b", "10.0.0.2:8443", "gb"}} {
				_, err := tx.CreateNode(member.name, member.address)
				require.NoError(t, err)

				_, err = cluster.CreateClusterGroup(ctx, tx.Tx(), cluster.ClusterGroup{Name: member.group})
				require.NoError(t, err)

				err = tx.AddNodeToClusterGroup(ctx, member.group, member.name)
				require.NoError(t, err)
			}

			allMembers, err := tx.GetNodes(ctx)
			require.NoError(t, err)

			// The default member is in neither group.
			members := []db.NodeInfo{}
			for _, member := range allMembers {
				if member.Name != "none" {
					members = append(members, member)
				}
			}

			p := &api.Project{Name: "p1", ProjectPut: api.ProjectPut{Config: maps.Clone(tt.config)}}
			groups := project.GetRestrictedClusterGroups(p)
			assert.Equal(t, tt.wantGroups, groups)
			assert.Equal(t, tt.config, map[string]string(p.Config))

			candidates, err := tx.GetCandidateMembers(ctx, members, nil, "", groups, time.Duration(db.DefaultOfflineThreshold)*time.Second)
			require.NoError(t, err)

			names := []string{}
			for _, candidate := range candidates {
				names = append(names, candidate.Name)
			}

			assert.ElementsMatch(t, tt.wantNames, names)
		})
	}
}

// In a restricted project, unsafe volatile.* keys must match the recorded config of the instance.
func TestAllowInstanceUpdate_RestrictedVolatile(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
	require.NoError(t, err)

	id, err = cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
		Project:      "p1",
		Name:         "c1",
		Type:         instancetype.Container,
		Architecture: 1,
		Node:         "none",
	})
	require.NoError(t, err)

	err = cluster.CreateInstanceConfig(ctx, tx.Tx(), id, map[string]string{"volatile.idmap.base": "1131072"})
	require.NoError(t, err)

	req := api.InstancePut{Config: map[string]string{"volatile.idmap.base": "1131072"}}
	err = project.AllowInstanceUpdateInPlace(tx, "p1", "c1", int(id), req)
	assert.NoError(t, err)

	req.Config["volatile.idmap.base"] = "1065536"
	err = project.AllowInstanceUpdateInPlace(tx, "p1", "c1", int(id), req)
	assert.EqualError(t, err, `Changing "volatile.idmap.base" on container "c1" in project "p1" is forbidden`)

	req.Config = map[string]string{"volatile.idmap.next": "[]"}
	err = project.AllowInstanceUpdateInPlace(tx, "p1", "c1", int(id), req)
	assert.EqualError(t, err, `Setting "volatile.idmap.next" on container "c1" in project "p1" is forbidden`)
}

// If another instance got the name of the one being updated, the check fails.
func TestAllowInstanceUpdate_NameReused(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	err = cluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true"})
	require.NoError(t, err)

	ids := map[string]int{}
	for name, instType := range map[string]instancetype.Type{"c1": instancetype.Container, "v1": instancetype.VM} {
		instID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Project:      "p1",
			Name:         name,
			Type:         instType,
			Architecture: 1,
			Node:         "none",
		})
		require.NoError(t, err)
		ids[name] = int(instID)
	}

	req := api.InstancePut{Config: map[string]string{"raw.lxc": "lxc.uts.name = x"}}

	// The container is held to the container rules.
	err = project.AllowInstanceUpdateInPlace(tx, "p1", "c1", ids["c1"], req)
	assert.ErrorContains(t, err, "forbidden")

	// Its update isn't checked against a virtual machine found under the name.
	err = project.AllowInstanceUpdateInPlace(tx, "p1", "v1", ids["c1"], req)
	assert.True(t, api.StatusErrorCheck(err, http.StatusConflict))
}

// The space budget takes both the project-wide and the pool-specific disk limits into account.
func TestGetSpaceBudget_PoolLimits(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	remoteDriverNames := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	defer func() { db.StorageRemoteDriverNames = remoteDriverNames }()

	ctx := context.Background()
	id, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p1"})
	require.NoError(t, err)

	poolID, err := tx.CreateStoragePool(ctx, "fast", "", "dir", nil)
	require.NoError(t, err)

	_, err = tx.CreateStoragePool(ctx, "slow", "", "dir", nil)
	require.NoError(t, err)

	_, err = tx.CreateStoragePoolVolume(ctx, "p1", "v1", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"size": "5B"}, db.StoragePoolVolumeContentTypeFS, time.Now())
	require.NoError(t, err)

	// Get the budget without a pool and for each of the two pools.
	budgets := func(config map[string]string) []int64 {
		err := cluster.UpdateConfig(ctx, tx.Tx(), "projects", "project", int(id), config)
		require.NoError(t, err)

		result := []int64{}
		for _, poolName := range []string{"", "fast", "slow"} {
			budget, err := project.GetSpaceBudget(tx, "p1", poolName)
			require.NoError(t, err)

			result = append(result, budget)
		}

		return result
	}

	assert.Equal(t, []int64{-1, -1, -1}, budgets(map[string]string{"limits.instances": "5"}))
	assert.Equal(t, []int64{25, 25, 25}, budgets(map[string]string{"limits.disk": "30B"}))
	assert.Equal(t, []int64{-1, 15, -1}, budgets(map[string]string{"limits.disk.pool.fast": "20B"}))
	assert.Equal(t, []int64{65, 15, 50}, budgets(map[string]string{"limits.disk.pool.fast": "20B", "limits.disk.pool.slow": "50B"}))
	assert.Equal(t, []int64{25, 15, 25}, budgets(map[string]string{"limits.disk": "30B", "limits.disk.pool.fast": "20B", "limits.disk.pool.slow": "50B"}))
	assert.Equal(t, []int64{15, 15, 0}, budgets(map[string]string{"limits.disk.pool.fast": "20B", "limits.disk.pool.slow": "0"}))
	assert.Equal(t, []int64{15, 15, 0}, budgets(map[string]string{"limits.disk.pool.fast": "20B", "restricted": "true", "restricted.storage-pools.access": "fast"}))

	// A pool that doesn't exist has no budget.
	_, err = project.GetSpaceBudget(tx, "p1", "missing")
	assert.True(t, api.StatusErrorCheck(err, http.StatusNotFound))
}
