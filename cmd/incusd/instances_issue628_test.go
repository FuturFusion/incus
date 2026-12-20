package main

import (
	"context"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue628Suite checks through the API that the root disk of an instance needs a size where a disk limit of the project applies.
type issue628Suite struct {
	daemonTestSuite
}

// TestIssue628RootDiskSize runs the issue 628 tests.
func TestIssue628RootDiskSize(t *testing.T) {
	suite.Run(t, &issue628Suite{})
}

// root returns devices with a root disk of the given size.
func (s *issue628Suite) root(size string) map[string]map[string]string {
	return map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "pa", "size": size}}
}

// create creates a container without an image, or a copy of one.
func (s *issue628Suite) create(client incus.InstanceServer, name string, source api.InstanceSource, profiles []string, devices map[string]map[string]string) error {
	op, err := client.CreateInstance(api.InstancesPost{Name: name, Type: api.InstanceTypeContainer, Source: source, InstancePut: api.InstancePut{Profiles: profiles, Devices: devices}})
	if err != nil {
		return err
	}

	return op.Wait()
}

// update replaces the devices and the description of an instance.
func (s *issue628Suite) update(client incus.InstanceServer, name string, devices map[string]map[string]string, description string) error {
	inst, etag, err := client.GetInstance(name)
	s.Req.NoError(err)

	inst.Devices = devices
	inst.Description = description

	op, err := client.UpdateInstance(name, inst.Writable(), etag)
	if err != nil {
		return err
	}

	return op.Wait()
}

// TestSizeZero checks that nothing gives a root disk a size of 0, and that an instance that has one already stays usable.
func (s *issue628Suite) TestSizeZero() {
	const refused = `Root disks in project "p1" need a size because of its disk limits`

	ctx := context.Background()
	st := s.d.State()
	none := api.InstanceSource{Type: "none"}

	// A real pool, as the mock one has no volumes to resize.
	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "pa", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.StoragePoolCreated("pa")
	})
	s.Req.NoError(err)

	for _, dir := range []string{internalUtil.VarPath("containers"), internalUtil.VarPath("storage-pools", "pa", "containers")} {
		err := os.MkdirAll(dir, 0o711)
		s.Req.NoError(err)
	}

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = true }()

	err = client.CreateProject(api.ProjectsPost{Name: "p1", ProjectPut: api.ProjectPut{Config: api.ConfigMap{"features.profiles": "true"}}})
	s.Req.NoError(err)

	client = client.UseProject("p1")

	err = client.CreateProfile(api.ProfilesPost{Name: "prof", ProfilePut: api.ProfilePut{Devices: s.root("1GiB")}})
	s.Req.NoError(err)

	err = s.create(client, "c1", none, []string{"prof"}, nil)
	s.Req.NoError(err)

	// Without a limit, a root disk doesn't need a size.
	err = s.create(client, "old", none, []string{}, s.root("0"))
	s.Req.NoError(err)

	project, etag, err := client.GetProject("p1")
	s.Req.NoError(err)

	project.Config["limits.disk"] = "10GiB"
	err = client.UpdateProject("p1", project.Writable(), etag)
	s.Req.NoError(err)

	// With one, nothing sets it to 0.
	s.ErrorContains(s.create(client, "c2", none, []string{}, s.root("0")), refused)
	s.ErrorContains(s.create(client, "c2", api.InstanceSource{Type: "copy", Source: "old"}, []string{}, s.root("0")), refused)
	s.ErrorContains(s.update(client, "c1", s.root("0"), ""), refused)

	_, _, err = client.RawQuery(http.MethodPatch, "/1.0/instances/c1?project=p1", map[string]any{"devices": s.root("0")}, "")
	s.ErrorContains(err, refused)

	err = client.UpdateProfile("prof", api.ProfilePut{Devices: s.root("0")}, "")
	if s.ErrorContains(err, refused) {
		s.NotContains(err.Error(), "c1")
	}

	inst, _, err := client.GetInstance("c1")
	s.Req.NoError(err)
	s.Equal("1GiB", inst.ExpandedDevices["root"]["size"])

	// An instance that has no size stays usable, also next to changes of others.
	s.NoError(s.update(client, "old", s.root("0"), "changed"))
	s.NoError(client.UpdateProfile("prof", api.ProfilePut{Devices: s.root("2GiB")}, ""))

	// As a refresh keeps the root disk of its target, the size of the source doesn't matter. The copy of the data isn't tested here.
	op, err := client.CreateInstance(api.InstancesPost{Name: "c1", Source: api.InstanceSource{Type: "copy", Source: "old", Refresh: true}, InstancePut: api.InstancePut{Profiles: []string{"prof"}, Devices: s.root("0")}})
	s.Req.NoError(err)
	_ = op.Wait()

	inst, _, err = client.GetInstance("c1")
	s.Req.NoError(err)
	s.Equal("2GiB", inst.ExpandedDevices["root"]["size"])

	s.NoError(s.update(client, "old", s.root("1GiB"), "changed"))
}
