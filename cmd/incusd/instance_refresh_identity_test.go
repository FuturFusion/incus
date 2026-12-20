package main

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/google/uuid"

	incus "github.com/lxc/incus/v7/client"
	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/revert"
)

// refreshIdentityKeys are the keys that tell one instance from another.
var refreshIdentityKeys = []string{"volatile.uuid", "volatile.uuid.generation", "volatile.cloud-init.instance-id", "volatile.eth0.hwaddr"}

// refreshIdentityLoad loads an instance.
func (s *containerTestSuite) refreshIdentityLoad(projectName string, name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), projectName, name)
	s.Require().NoError(err)

	return inst
}

// refreshIdentityOf returns the identity of an instance.
func (s *containerTestSuite) refreshIdentityOf(projectName string, name string) map[string]string {
	config := s.refreshIdentityLoad(projectName, name).LocalConfig()
	identity := map[string]string{}
	for _, key := range refreshIdentityKeys {
		s.NotEmpty(config[key], "%s of %s", key, name)
		identity[key] = config[key]
	}

	return identity
}

// refreshIdentityVolume adds the volume record of a container, which the mock storage doesn't create.
func (s *containerTestSuite) refreshIdentityVolume(projectName string, name string) {
	s.Require().NoError(s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, projectName, name, "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	}))
}

// refreshIdentityCreate creates a stopped container with a bridged NIC and the traces of its last run.
func (s *containerTestSuite) refreshIdentityCreate(name string) instance.Instance {
	devices := bug123Root(daemonTestSuiteDefaultStoragePool)
	devices["eth0"] = map[string]string{"type": "nic", "nictype": "bridged", "parent": "br0", "name": "eth0"}
	inst, op, _, err := instance.CreateInternal(s.d.State(), db.InstanceArgs{Name: name, Type: instancetype.Container, Devices: deviceConfig.NewDevices(devices)}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)
	s.refreshIdentityVolume(api.ProjectDefaultName, name)
	s.Require().NoError(inst.VolatileSet(map[string]string{"volatile.eth0.host_name": "veth614", "volatile.eth0.last_state.hwaddr": "10:66:6a:61:40:00", "volatile.uuid.generation": uuid.New().String()}))

	return inst
}

// refreshIdentityStart validates the NIC of a container as its start does.
func (s *containerTestSuite) refreshIdentityStart(projectName string, name string) error {
	inst := s.refreshIdentityLoad(projectName, name)
	nic, err := inst.FillNetworkDevice("eth0", inst.ExpandedDevices()["eth0"])
	s.Require().NoError(err)
	_, err = device.New(inst, s.d.State(), "eth0", nic, false, func() map[string]string { return map[string]string{} }, func(map[string]string) error { return nil })

	return err
}

// refreshIdentityUpdate updates a container after a refresh as clients do, with the config of its source.
func (s *containerTestSuite) refreshIdentityUpdate(client incus.InstanceServer, name string, source api.InstancePut, restricted bool) error {
	target, etag, err := client.GetInstance(name)
	if err != nil {
		return err
	}

	// Clients keep the target's idmap allocation and, in a restricted project, its protected keys.
	config := maps.Clone(source.Config)
	isTargets := func(key string, _ string) bool {
		protected := strings.HasPrefix(key, internalInstance.ConfigVolatilePrefix) && !internalInstance.IsSafeVolatileKey(key)

		return strings.HasPrefix(key, "volatile.idmap.") || (restricted && protected)
	}

	maps.DeleteFunc(config, isTargets)
	for key, value := range target.Config {
		if isTargets(key, value) {
			config[key] = value
		}
	}

	source.Config = config
	op, err := client.UpdateInstance(name, source, etag)

	return liveMoveWait(op, err)
}

// refreshIdentityConfig returns what clients send of the source.
func (s *containerTestSuite) refreshIdentityConfig(client incus.InstanceServer, name string, overrides map[string]string) api.InstancePut {
	source, _, err := client.GetInstance(name)
	s.Require().NoError(err)
	delete(source.Config, "volatile.last_state.power")
	maps.Copy(source.Config, overrides)

	return source.Writable()
}

// refreshIdentityRun runs "incus copy --refresh" within the server.
func (s *containerTestSuite) refreshIdentityRun(source string, projectName string, name string, overrides map[string]string, restricted bool) {
	client, err := incus.ConnectIncusUnix(s.d.State().OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	defer client.Disconnect()

	parent, _, _ := api.GetParentAndSnapshotName(source)
	put := s.refreshIdentityConfig(client, parent, overrides)
	post := put
	post.Config = maps.Clone(put.Config)
	target := client.UseProject(projectName)
	_, _, err = target.GetInstance(name)
	create := err != nil

	op, err := target.CreateInstance(api.InstancesPost{Name: name, Type: api.InstanceTypeContainer, InstancePut: post, Source: api.InstanceSource{Type: "copy", Source: source, Project: api.ProjectDefaultName, InstanceOnly: true, Refresh: true}})
	s.Require().NoError(liveMoveWait(op, err))
	if create {
		s.refreshIdentityVolume(projectName, name)
		sourceConfig := s.refreshIdentityLoad(api.ProjectDefaultName, parent).LocalConfig()
		created := s.refreshIdentityOf(projectName, name)
		for key, value := range created {
			s.NotEqual(sourceConfig[key], value, "created with the source's %s", key)
		}

		if overrides["volatile.eth0.hwaddr"] != "" {
			s.Equal(overrides["volatile.eth0.hwaddr"], created["volatile.eth0.hwaddr"], "created")
		}
	}

	s.Require().NoError(s.refreshIdentityUpdate(target, name, put, restricted))
}

// refreshIdentityFailedStart is an instance whose start fails.
type refreshIdentityFailedStart struct {
	instance.Instance
}

// Start fails.
func (i *refreshIdentityFailedStart) Start(_ bool) error { return errors.New("Injected start failure") }

// TestRefreshNextToSource checks that a replica next to its source has its own identity at every refresh, and that both can start.
func (s *containerTestSuite) TestRefreshNextToSource() {
	st := s.d.State()
	const restrictedProject = "p614-restricted"
	s.Require().NoError(st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p614"})
		if err != nil {
			return err
		}

		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: restrictedProject})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.profiles": "true", "restricted": "true", "restricted.devices.nic": "allow"})
		if err != nil {
			return err
		}

		_, err = dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: restrictedProject, Name: "default"})

		return err
	}))

	for _, tt := range []struct {
		name       string
		project    string
		plainCopy  bool
		shared     []string
		override   string
		noID       bool
		restricted bool
	}{
		{name: "new"},
		{name: "other-project", project: "p614"},
		{name: "restricted-project", project: restrictedProject, restricted: true},
		{name: "plain-copy", plainCopy: true},
		{name: "existing-replica", plainCopy: true, shared: []string{"volatile.uuid", "volatile.uuid.generation", "volatile.cloud-init.instance-id", "volatile.eth0.hwaddr", "volatile.eth0.host_name"}},
		{name: "existing-restricted-replica", project: restrictedProject, restricted: true, plainCopy: true, shared: []string{"volatile.eth0.hwaddr"}},
		{name: "existing-replica-restricted-later", project: restrictedProject, restricted: true, plainCopy: true, shared: []string{"volatile.uuid", "volatile.uuid.generation", "volatile.cloud-init.instance-id", "volatile.eth0.hwaddr", "volatile.eth0.host_name"}},
		{name: "mac-override", override: "10:66:6a:61:40:99"},
		{name: "source-without-instance-id", noID: true},
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			projectName := tt.project
			if projectName == "" {
				projectName = api.ProjectDefaultName
			}

			source := "src-" + tt.name
			name := "dr-" + tt.name
			if tt.project == "p614" {
				name = source
			}

			inst := s.refreshIdentityCreate(source)
			sourceConfig := maps.Clone(s.refreshIdentityLoad(api.ProjectDefaultName, source).LocalConfig())
			if tt.noID {
				req.NoError(inst.VolatileSet(map[string]string{"volatile.cloud-init.instance-id": ""}))
				delete(sourceConfig, "volatile.cloud-init.instance-id")
			}

			before := map[string]string{}
			if tt.plainCopy {
				client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
				req.NoError(err)
				defer client.Disconnect()

				op, err := client.UseProject(projectName).CreateInstance(api.InstancesPost{Name: name, Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Source: source, Project: api.ProjectDefaultName, InstanceOnly: true}})
				req.NoError(liveMoveWait(op, err))
				s.refreshIdentityVolume(projectName, name)
				before = s.refreshIdentityOf(projectName, name)
				changes := map[string]string{}
				for _, key := range tt.shared {
					changes[key] = sourceConfig[key]
					before[key] = sourceConfig[key]
				}

				req.NoError(s.refreshIdentityLoad(projectName, name).VolatileSet(changes))
			}

			overrides := map[string]string{}
			if tt.override != "" {
				overrides["volatile.eth0.hwaddr"] = tt.override
			}

			s.refreshIdentityRun(source, projectName, name, overrides, tt.restricted)

			// The source's record is untouched, and neither keeps the other from starting.
			s.Equal(sourceConfig, s.refreshIdentityLoad(api.ProjectDefaultName, source).LocalConfig())
			s.NoError(s.refreshIdentityStart(api.ProjectDefaultName, source), "start of the source")
			s.NoError(s.refreshIdentityStart(projectName, name), "start of the replica")

			first := s.refreshIdentityOf(projectName, name)
			for key, value := range first {
				s.NotEqual(sourceConfig[key], value, "%s is the source's", key)
				if before[key] != "" && before[key] != sourceConfig[key] {
					s.Equal(before[key], value, "own %s", key)
				}
			}

			config := s.refreshIdentityLoad(projectName, name).LocalConfig()
			s.NotContains(config, "volatile.eth0.host_name")
			s.NotContains(config, "volatile.eth0.last_state.hwaddr")
			if tt.override != "" {
				s.Equal(tt.override, first["volatile.eth0.hwaddr"])
				overrides["volatile.eth0.hwaddr"] = "10:66:6a:61:40:aa"
				first["volatile.eth0.hwaddr"] = "10:66:6a:61:40:aa"
			}

			// Other changes of the source still arrive.
			req.NoError(inst.VolatileSet(map[string]string{"volatile.eth0.host_name": "veth615"}))
			req.NoError(s.refreshIdentityLoad(api.ProjectDefaultName, source).Update(db.InstanceArgs{Config: func() map[string]string {
				updated := maps.Clone(s.refreshIdentityLoad(api.ProjectDefaultName, source).LocalConfig())
				updated["user.issue614"] = "later"

				return updated
			}(), Devices: inst.LocalDevices(), Profiles: inst.Profiles(), Description: "later"}, true))
			s.refreshIdentityRun(source, projectName, name, overrides, tt.restricted)
			s.Equal(first, s.refreshIdentityOf(projectName, name), "identity after a later refresh")
			config = s.refreshIdentityLoad(projectName, name).LocalConfig()
			s.Equal("later", config["user.issue614"])
			s.NotContains(config, "volatile.eth0.host_name")
		})
	}

	s.Run("set-by-user", func() {
		req := s.Require()
		client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
		req.NoError(err)
		defer client.Disconnect()

		want := s.refreshIdentityOf(api.ProjectDefaultName, "src-new")
		put, etag, err := client.GetInstance("dr-new")
		req.NoError(err)
		put.Config["volatile.uuid"] = want["volatile.uuid"]
		put.Config["volatile.eth0.hwaddr"] = want["volatile.eth0.hwaddr"]
		op, err := client.UpdateInstance("dr-new", put.Writable(), etag)
		req.NoError(liveMoveWait(op, err))

		got := s.refreshIdentityOf(api.ProjectDefaultName, "dr-new")
		s.Equal(want["volatile.uuid"], got["volatile.uuid"])
		s.Equal(want["volatile.eth0.hwaddr"], got["volatile.eth0.hwaddr"])
	})

	s.Run("update-without-config", func() {
		req := s.Require()
		client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
		req.NoError(err)
		defer client.Disconnect()

		want := s.refreshIdentityOf(api.ProjectDefaultName, "dr-source-without-instance-id")
		op, err := client.CreateInstance(api.InstancesPost{Name: "dr-source-without-instance-id", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Source: "src-source-without-instance-id", InstanceOnly: true, Refresh: true}})
		req.NoError(liveMoveWait(op, err))
		put, etag, err := client.GetInstance("dr-source-without-instance-id")
		req.NoError(err)
		put.Config = nil
		op, err = client.UpdateInstance("dr-source-without-instance-id", put.Writable(), etag)
		s.EqualError(liveMoveWait(op, err), "Volatile idmap keys can't be deleted by the user")
		s.Equal(want, s.refreshIdentityOf(api.ProjectDefaultName, "dr-source-without-instance-id"))

		// The client may try again.
		req.NoError(s.refreshIdentityUpdate(client, "dr-source-without-instance-id", s.refreshIdentityConfig(client, "src-source-without-instance-id", nil), false))
		s.Equal(want, s.refreshIdentityOf(api.ProjectDefaultName, "dr-source-without-instance-id"))
	})

	s.Run("failed-start", func() {
		req := s.Require()
		client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
		req.NoError(err)
		defer client.Disconnect()

		unwrap := bug123WrapLoad("dr-plain-copy", func(inst instance.Instance) instance.Instance { return &refreshIdentityFailedStart{Instance: inst} })
		op, err := client.CreateInstance(api.InstancesPost{Name: "dr-plain-copy", Type: api.InstanceTypeContainer, Start: true, Source: api.InstanceSource{Type: "copy", Source: "src-plain-copy", InstanceOnly: true, Refresh: true}})
		err = liveMoveWait(op, err)
		unwrap()
		s.EqualError(err, "Injected start failure")

		// The client stops here, so the next update is somebody else's.
		put := s.refreshIdentityConfig(client, "src-plain-copy", nil)
		req.NoError(s.refreshIdentityUpdate(client, "dr-plain-copy", put, false))
		s.Equal(s.refreshIdentityOf(api.ProjectDefaultName, "src-plain-copy"), s.refreshIdentityOf(api.ProjectDefaultName, "dr-plain-copy"))
	})

	s.Run("without-refresh", func() {
		client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
		s.Require().NoError(err)
		defer client.Disconnect()

		// A move to another pool or project sends its copy like this.
		put := s.refreshIdentityConfig(client, "src-new", nil)
		op, err := client.CreateInstance(api.InstancesPost{Name: "moved", Type: api.InstanceTypeContainer, InstancePut: put, Source: api.InstanceSource{Type: "copy", Source: "src-new", InstanceOnly: true}})
		s.Require().NoError(liveMoveWait(op, err))
		want := s.refreshIdentityOf(api.ProjectDefaultName, "src-new")
		got := s.refreshIdentityOf(api.ProjectDefaultName, "moved")
		for _, key := range []string{"volatile.uuid", "volatile.cloud-init.instance-id", "volatile.eth0.hwaddr"} {
			s.Equal(want[key], got[key], key)
		}
	})

	s.Run("onto-itself", func() {
		inst := s.refreshIdentityCreate("src-itself")
		s.Require().NoError(inst.Snapshot("snap0", time.Time{}, false))
		want := maps.Clone(s.refreshIdentityLoad(api.ProjectDefaultName, "src-itself").LocalConfig())
		for _, source := range []string{"src-itself", "src-itself/snap0"} {
			s.refreshIdentityRun(source, api.ProjectDefaultName, "src-itself", nil, false)
			s.Equal(want, s.refreshIdentityLoad(api.ProjectDefaultName, "src-itself").LocalConfig(), source)
		}
	})
}

// refreshIdentityReceive replaces the transfer of a received container by nothing.
func refreshIdentityReceive(name string) func() {
	wrap := func(inst instance.Instance) instance.Instance {
		return &backupExclusionReceiver{Instance: inst, receive: func(args instance.MigrateReceiveArgs) error {
			args.InstanceOperation.Done(nil)

			return nil
		}}
	}

	unwrapLoad := bug123WrapLoad(name, wrap)
	create := instance.Create
	instance.Create = func(st *state.State, args db.InstanceArgs, p api.Project, partial bool, op *operations.Operation) (instance.Instance, revert.Hook, error) {
		inst, hook, err := create(st, args, p, partial, op)
		if err != nil || args.Name != name {
			return inst, hook, err
		}

		return wrap(inst), hook, nil
	}

	return func() {
		instance.Create = create
		unwrapLoad()
	}
}

// TestReceivedRefreshIdentity checks which received refreshes are from another server, where the replica takes over the source's identity.
func (s *containerTestSuite) TestReceivedRefreshIdentity() {
	st := s.d.State()
	server, _, cleanup := s.bug123Member(st, false)
	defer cleanup()
	nodeID := s.bug123RegisterMember(st, server, "refresh-identity-member")

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	defer client.Disconnect()

	for _, tt := range []struct {
		name       string
		existing   bool // The target exists with its own identity.
		sibling    bool // Another replica of the source has its identity.
		afterLocal bool // A local refresh without an update came before.
		ownSource  bool // The source's operation is one of ours.
		redirected bool // A copy between two cluster members.
	}{
		{name: "other-server"},
		{name: "other-server-existing", existing: true},
		{name: "other-server-sibling", sibling: true},
		{name: "other-server-existing-sibling", existing: true, sibling: true},
		{name: "other-server-after-local", existing: true, sibling: true, afterLocal: true},
		{name: "two-remotes", ownSource: true},
		{name: "two-remotes-existing", existing: true, ownSource: true},
		{name: "cluster-redirect", existing: true, redirected: true},
	} {
		s.Run(tt.name, func() {
			req := s.Require()
			source := s.refreshIdentityCreate("src-" + tt.name)
			name := "dr-" + tt.name
			architecture := s.bug123Architecture(source)
			put := s.refreshIdentityConfig(client, source.Name(), nil)
			sourceIdentity := s.refreshIdentityOf(api.ProjectDefaultName, source.Name())
			local := tt.ownSource || tt.redirected
			if !local && !tt.sibling {
				// The source is on the other server only.
				req.NoError(source.VolatileSet(map[string]string{"volatile.uuid": "99999999-9999-4999-8999-999999999999", "volatile.eth0.hwaddr": "10:66:6a:99:99:99"}))
			}

			if tt.existing {
				s.refreshIdentityCreate(name)
			}

			if tt.afterLocal {
				op, err := client.CreateInstance(api.InstancesPost{Name: name, Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Source: source.Name(), InstanceOnly: true, Refresh: true}})
				req.NoError(liveMoveWait(op, err))
			}

			operationURL := ""
			if tt.ownSource {
				stop := make(chan struct{})
				op, err := operations.OperationCreate(s.d.State(), api.ProjectDefaultName, operations.OperationClassTask, operationtype.InstanceMigrate, nil, nil, func(*operations.Operation) error {
					<-stop

					return nil
				}, nil, nil, nil)
				req.NoError(err)
				req.NoError(op.Start())
				defer close(stop)
				operationURL = server.URL + "/1.0/operations/" + op.ID()
			}

			run := func() {
				restore := refreshIdentityReceive(name)
				defer restore()

				post := bug123Request(name, architecture, daemonTestSuiteDefaultStoragePool)
				post.Config = maps.Clone(put.Config)
				post.Devices = deviceConfig.NewDevices(put.Devices).CloneNative()
				r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
				if tt.redirected {
					post.Source.Type = "copy"
					post.Source.Source = source.Name()
					s.bug123AttachSource(st, source, nodeID)
					req.NoError(s.bug123Wait(clusterCopyContainerInternal(context.Background(), st, r, source, api.ProjectDefaultName, nil, &post)))
				} else {
					bug123Pull(&post, st, server)
					if operationURL != "" {
						post.Source.Operation = operationURL
					}

					req.NoError(s.bug123Wait(createFromMigration(context.Background(), st, r, api.ProjectDefaultName, nil, &post)))
				}
			}

			before := map[string]string{}
			if tt.existing {
				before = s.refreshIdentityOf(api.ProjectDefaultName, name)
			}

			for _, when := range []string{"first", "later"} {
				run()
				if !tt.existing && when == "first" {
					s.refreshIdentityVolume(api.ProjectDefaultName, name)
				}

				req.NoError(s.refreshIdentityUpdate(client, name, put, false))
				got := s.refreshIdentityOf(api.ProjectDefaultName, name)
				if !local {
					s.Equal(sourceIdentity, got, when)
					continue
				}

				for key, value := range got {
					s.NotEqual(sourceIdentity[key], value, "%s: %s is the source's", when, key)
					if before[key] != "" {
						s.Equal(before[key], value, "%s: own %s", when, key)
					}
				}

				before = got
			}
		})
	}
}
