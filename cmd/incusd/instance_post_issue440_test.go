package main

import (
	"context"
	"crypto/tls"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

const issue440Refusal = `Can't change the pool or volume of dependent disk "data" during a near-live move with the root disk on shared storage; stop the instance and retry the move`

// issue440VM reports the instance as a virtual machine.
type issue440VM struct {
	instance.Instance
}

// Type returns the VM type.
func (i *issue440VM) Type() instancetype.Type {
	return instancetype.VM
}

// issue440Pools creates the shared ceph pool "shared" and the member-local btrfs pool "local440" with fake tools, and returns the btrfs call log.
func (s *instanceMoveTestSuite) issue440Pools() string {
	binDir := s.T().TempDir()
	for _, name := range []string{"ceph", "rbd"} {
		s.Req.NoError(os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho 'ceph version 19.2.0 (0) squid (stable)'\n"), 0o755))
	}

	// Loading the btrfs driver only asks for its version, a pre-copy snapshot is refused.
	btrfs := "#!/bin/sh\necho \"$*\" >> \"$ISSUE440_LOG\"\nif [ \"$1 $2\" = \"subvolume snapshot\" ]; then\n\techo 'Injected snapshot failure' >&2\n\texit 1\nfi\n\nif [ \"$1\" = version ]; then\n\techo 'btrfs-progs v6.6.3'\nfi\n"
	s.Req.NoError(os.WriteFile(filepath.Join(binDir, "btrfs"), []byte(btrfs), 0o755))

	logPath := filepath.Join(s.T().TempDir(), "btrfs.log")
	s.Req.NoError(os.WriteFile(logPath, nil, 0o600))
	s.T().Setenv("ISSUE440_LOG", logPath)
	s.T().Setenv("PATH", binDir)

	st := s.d.State()
	for name, driver := range map[string]string{"shared": "ceph", "local440": "btrfs"} {
		_, err := dbStoragePoolCreateAndUpdateCache(context.Background(), st, name, "", driver, map[string]string{})
		s.Req.NoError(err)
	}

	for _, dir := range [][]string{{"shared", "containers"}, {"local440", "custom-snapshots"}, {"local440", "custom", "default_vol440"}} {
		s.Req.NoError(os.MkdirAll(internalUtil.VarPath(append([]string{"storage-pools"}, dir...)...), 0o711))
	}

	return logPath
}

// issue440Disk returns a dependent disk device on the pool.
func issue440Disk(pool string, volume string) map[string]string {
	return map[string]string{"type": "disk", "pool": pool, "source": volume, "path": "/" + volume, "dependent": "true"}
}

// issue440Override returns the device with one key changed.
func issue440Override(device map[string]string, key string, value string) map[string]string {
	override := maps.Clone(device)
	override[key] = value

	return override
}

// TestIssue440NearLiveDependentOverrides checks which dependent-disk overrides a near-live move with the root disk on shared storage refuses.
func (s *instanceMoveTestSuite) TestIssue440NearLiveDependentOverrides() {
	s.issue440Pools()
	s.createDependentVolume("local440", "vol440", "")
	s.createDependentVolume("local440", "vol440l", "")
	s.createDependentVolume("shared", "svol440", "")

	data := issue440Disk("local440", "vol440")
	sdata := issue440Disk("shared", "svol440")
	shared := s.createDependentInstance("c440", "shared", map[string]map[string]string{"data": data, "sdata": sdata})
	local := s.createDependentInstance("c440l", "local440", map[string]map[string]string{"data": issue440Disk("local440", "vol440l")})

	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = true }()

	tests := []struct {
		name    string
		inst    instance.Instance
		devices api.DevicesMap
		want    string
	}{
		{name: "pool_change", inst: shared, devices: api.DevicesMap{"data": issue440Override(data, "pool", "other440")}, want: issue440Refusal},
		{name: "volume_change", inst: shared, devices: api.DevicesMap{"data": issue440Override(data, "source", "other440")}, want: issue440Refusal},
		{name: "no_override", inst: shared},
		{name: "identical", inst: shared, devices: api.DevicesMap{"data": data}},
		{name: "subpath_only", inst: shared, devices: api.DevicesMap{"data": issue440Override(data, "source", "vol440/sub")}},
		{name: "empty_values", inst: shared, devices: api.DevicesMap{"data": {"pool": "", "source": ""}}},
		{name: "local_root", inst: local, devices: api.DevicesMap{"data": issue440Override(local.LocalDevices()["data"], "pool", "other440")}},
		{name: "shared_dependent", inst: shared, devices: api.DevicesMap{"sdata": issue440Override(sdata, "pool", "other440")}},
		{name: "vm", inst: &issue440VM{Instance: shared}, devices: api.DevicesMap{"data": issue440Override(data, "pool", "other440")}, want: "Near-live migration is only supported for containers"},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			err := nearLiveMigrationSupported(s.d.State(), test.inst, api.InstancePost{Migration: true, Refresh: true, Devices: test.devices}, "m2")
			if test.want == "" {
				s.NoError(err)
			} else {
				s.EqualError(err, test.want)
			}
		})
	}
}

// issue440Member starts a fake target member that counts every request.
func (s *instanceMoveTestSuite) issue440Member(requests *atomic.Int64) (*state.State, *db.NodeInfo) {
	stop := make(chan struct{})
	upgrader := websocket.Upgrader{HandshakeTimeout: 10 * time.Second}

	mux := http.NewServeMux()
	mux.HandleFunc("/1.0/events", func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		select {
		case <-stop:
		case <-time.After(10 * time.Second):
		}
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"type":"error","error":"Fake target refused","error_code":500}`))
	})

	cert := tlstest.TestingKeyPair(s.T())
	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.Config.ReadTimeout = 10 * time.Second
	server.Config.WriteTimeout = 10 * time.Second
	server.StartTLS()
	s.T().Cleanup(server.Close)

	// Registered after the server's cleanup, so it runs first and lets the event handler return.
	s.T().Cleanup(func() { close(stop) })

	st := s.d.State()
	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(cert)
	st.ServerCert = func() *localtls.CertInfo { return cert }

	return st, &db.NodeInfo{Name: "m2", Address: server.Listener.Addr().String()}
}

// TestIssue440SharedNearLiveRefusesBeforePreCopy checks that the refused override stops the move before anything is copied.
func (s *instanceMoveTestSuite) TestIssue440SharedNearLiveRefusesBeforePreCopy() {
	logPath := s.issue440Pools()
	s.createDependentVolume("local440", "vol440", "")
	inst := s.createDependentInstance("c440", "shared", map[string]map[string]string{"data": issue440Disk("local440", "vol440")})
	before := inst.LocalDevices().CloneNative()

	// The move loads the instance again, keep it running.
	realLoad := instance.Load
	instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		loaded, err := realLoad(s, args, p)
		if err == nil && args.Name == "c440" {
			return &issue399Running{Instance: loaded}, nil
		}

		return loaded, err
	}

	defer func() { instance.Load = realLoad }()

	var requests atomic.Int64
	st, member := s.issue440Member(&requests)

	baseline := operations.Clone()
	defer s.crossMemberCancelOperations(baseline)

	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = true }()

	override := issue440Override(before["data"], "pool", "other440")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := migrateInstance(ctx, st, &issue399Running{Instance: inst}, api.InstancePost{Migration: true, Refresh: true, Devices: api.DevicesMap{"data": override}}, nil, member, "", false, &operations.Operation{}, func(api.Operation) {})
	s.EqualError(err, issue440Refusal)
	s.Equal(int64(0), requests.Load())

	calls, err := os.ReadFile(logPath)
	s.Req.NoError(err)
	s.NotContains(string(calls), "subvolume snapshot")

	stored, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c440")
	s.Req.NoError(err)
	s.Equal(before, stored.LocalDevices().CloneNative())
}
