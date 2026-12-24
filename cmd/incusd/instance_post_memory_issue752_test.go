package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lxc/incus/v7/internal/server/auth"
	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	instanceDrivers "github.com/lxc/incus/v7/internal/server/instance/drivers"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

// issue752Member is a fake cluster member with an amount of memory and instances.
type issue752Member struct {
	total     int64
	instances []api.Instance
	fail      bool
	asked     atomic.Int32 // The requests for the memory and the instances.
}

// ServeHTTP answers like a member of any version, and only the requests of another member.
func (m *issue752Member) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && (r.URL.Path == "/1.0/resources" || r.URL.Path == "/1.0/instances") {
		m.asked.Add(1)
	}

	var metadata any
	switch {
	case m.fail || r.Header.Get("User-Agent") != clusterRequest.UserAgentNotifier:
	case r.URL.Path == "/1.0/resources":
		metadata = api.Resources{Memory: api.ResourcesMemory{Total: uint64(m.total)}}
	case r.URL.Path == "/1.0/instances" && r.Method == http.MethodGet && r.URL.Query().Get("recursion") == "1" && r.URL.Query().Get("all-projects") == "true":
		metadata = m.instances
	}

	w.Header().Set("Content-Type", "application/json")
	if metadata == nil {
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Fake failure"})
		return
	}

	_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: metadata})
}

// issue752VM is a VM whose move records the memory that is on its way to the members.
type issue752VM struct {
	instance.Instance

	stopped  bool
	limit    string
	reserved *map[movingVM]int64
}

// Type returns the type of a VM.
func (i *issue752VM) Type() instancetype.Type { return instancetype.VM }

// IsRunning returns whether the VM runs.
func (i *issue752VM) IsRunning() bool { return !i.stopped }

// ExpandedConfig returns the memory limit.
func (i *issue752VM) ExpandedConfig() map[string]string {
	return map[string]string{"limits.memory": i.limit}
}

// SetOperation is called by the move's operation.
func (i *issue752VM) SetOperation(op *operations.Operation) {
	movingVMsLock.Lock()
	defer movingVMsLock.Unlock()

	*i.reserved = maps.Clone(movingVMs)
	i.Instance.SetOperation(op)
}

// issue752Authorizer lets nobody view sensitive information of the server.
type issue752Authorizer struct {
	auth.Authorizer
}

// CheckPermission refuses to view sensitive information.
func (a *issue752Authorizer) CheckPermission(ctx context.Context, r *http.Request, object auth.Object, entitlement auth.Entitlement) error {
	if object.Type() == auth.ObjectTypeServer && entitlement == auth.EntitlementCanViewSensitive {
		return api.StatusErrorf(http.StatusForbidden, "Certificate is restricted")
	}

	return a.Authorizer.CheckPermission(ctx, r, object, entitlement)
}

// issue752Setting loads the global configuration with the setting into the clustered daemon.
func (s *instanceMoveTestSuite) issue752Setting(reserve string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.UpdateClusterConfig(map[string]string{"instances.memory.reserve": reserve})
		if err != nil {
			return err
		}

		config, err := clusterConfig.Load(ctx, tx)
		if err != nil {
			return err
		}

		s.d.globalConfigMu.Lock()
		defer s.d.globalConfigMu.Unlock()
		s.d.globalConfig = config

		return nil
	})
	s.Req.NoError(err)
}

// TestIssue752MoveMemory checks the live move of a VM against the memory of the target member.
func (s *instanceMoveTestSuite) TestIssue752MoveMemory() {
	const gib = int64(1) << 30
	st := s.d.State()
	inst := s.createDependentInstance("c1", daemonTestSuiteDefaultStoragePool, nil)

	// Two members that the VM can go to, in this order: "m3" has an instance and "m2" none.
	cert := tlstest.TestingKeyPair(s.T())
	members := map[string]*issue752Member{"m2": {}, "m3": {}}
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"m2", "m3"} {
			server := httptest.NewUnstartedServer(members[name])
			server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
			server.StartTLS()
			s.T().Cleanup(server.Close)

			address := server.Listener.Addr().String()
			id, err := tx.CreateNode(name, address)
			if err != nil {
				return err
			}

			err = tx.SetNodeHeartbeat(address, time.Now())
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, "INSERT INTO cluster_groups (id, name, description) VALUES (752, 'room', '') ON CONFLICT DO NOTHING")
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, "INSERT INTO nodes_cluster_groups (node_id, group_id) VALUES (?, 752)", id)
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)

	oldEndpoints, oldCert, oldLoad := s.d.endpoints, s.d.serverCertInt, instance.Load
	defer func() {
		s.d.endpoints, s.d.serverCertInt, instance.Load = oldEndpoints, oldCert, oldLoad
		s.d.serverClustered = false
		_ = s.d.authorizer.Configure(nil, nil, false)
	}()

	s.d.endpoints = &endpoints.Endpoints{}
	s.d.endpoints.NetworkUpdateCert(cert)
	s.d.serverCertInt = cert
	s.d.serverClustered = true

	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	vm := func(limit string, status api.StatusCode) api.Instance {
		return api.Instance{Type: "virtual-machine", StatusCode: status, ExpandedConfig: map[string]string{"limits.memory": limit}}
	}

	container := vm("", api.Running)
	container.Type = "container"
	percent, err := instanceDrivers.ParseMemoryStr("1%")
	s.Req.NoError(err)
	full := []api.Instance{vm("90GiB", api.Running)}
	refused := `Cluster member "m2" has too little memory for instance "c1": it needs 8.0GiB, but only 0B of 100.0GiB are left after its running instances (90.0GiB), moves to it (0B) and the reserve (10.0GiB)`

	for _, tc := range []struct {
		name      string
		reserve   string // 10% unless set.
		off       bool
		target    string // "m2" unless set.
		limit     string // 8GiB unless set.
		stopped   bool
		m2        []api.Instance
		m3        []api.Instance
		pending   int64  // The memory of a VM that is on its way already.
		pendingID int    // Its ID.
		pendingTo string // "m2" unless set.
		again     bool   // It is the same VM.
		fail      bool
		user      bool
		refused   string
		reserved  int64 // The memory on its way to "m2" during the move.
		other     int64 // The same for "m3".
		untouched bool  // No request is sent for the memory.
	}{
		{name: "off", off: true, m2: full, untouched: true},
		{name: "room", reserved: 8 * gib},
		{name: "full", m2: full, refused: refused},
		{name: "full-for-a-user", m2: full, user: true, refused: `No target for instance "c1" has enough memory, or it couldn't be checked`},
		{name: "exact", m2: []api.Instance{vm("82GiB", api.Running)}, reserved: 8 * gib},
		{name: "stopped-ones-dont-count", m2: []api.Instance{vm("90GiB", api.Stopped)}, reserved: 8 * gib},
		{name: "paused-ones-count", m2: []api.Instance{vm("90GiB", api.Frozen)}, refused: refused},
		{name: "percent-on-the-target", m2: []api.Instance{vm("82%", api.Running)}, reserved: 8 * gib},
		{name: "percent-on-the-target-too-much", m2: []api.Instance{vm("83%", api.Running)}, refused: `Cluster member "m2" has too little memory for instance "c1": it needs 8.0GiB, but only 7.0GiB of 100.0GiB are left after its running instances (83.0GiB), moves to it (0B) and the reserve (10.0GiB)`},
		{name: "percent-of-this-server", limit: "1%", reserved: percent},
		{name: "no-limits", limit: "", reserve: "98GiB", m2: []api.Instance{vm("", api.Running), container}, reserved: gib},
		{name: "no-limits-full", reserve: "99GiB", m2: []api.Instance{vm("", api.Running), container}, refused: `Cluster member "m2" has too little memory for instance "c1": it needs 1.0GiB, but only 0B of 100.0GiB are left after its running instances (1.0GiB), moves to it (0B) and the reserve (99.0GiB)`},
		{name: "size-reserve", reserve: "93GiB", refused: `Cluster member "m2" has too little memory for instance "c1": it needs 8.0GiB, but only 7.0GiB of 100.0GiB are left after its running instances (0B), moves to it (0B) and the reserve (93.0GiB)`},
		{name: "absurd-percent", reserve: "17179869184%", refused: `Failed checking the memory of cluster member "m2": strconv.ParseInt: parsing "17179869184": value out of range`},
		{name: "another-move-on-its-way", pending: 83 * gib, refused: `Cluster member "m2" has too little memory for instance "c1": it needs 8.0GiB, but only 7.0GiB of 100.0GiB are left after its running instances (0B), moves to it (83.0GiB) and the reserve (10.0GiB)`},
		{name: "move-to-another-member", pending: 83 * gib, pendingTo: "m3", reserved: 8 * gib},
		{name: "same-vm-asked-again", pending: 83 * gib, pendingID: inst.ID(), again: true},
		{name: "same-vm-asked-again-without-room", pending: 8 * gib, pendingID: inst.ID(), again: true, m2: full, refused: refused},
		{name: "absurd-limits", m2: []api.Instance{vm("8191PiB", api.Running), vm("8191PiB", api.Running)}, refused: `Cluster member "m2" has too little memory for instance "c1": it needs 8.0GiB, but only 0B of 100.0GiB are left after its running instances (200.0GiB), moves to it (0B) and the reserve (10.0GiB)`},
		{name: "member-fails", fail: true, refused: `Failed checking the memory of cluster member "m2": Fake failure`},
		{name: "member-fails-for-a-user", fail: true, user: true, refused: `No target for instance "c1" has enough memory, or it couldn't be checked`},
		{name: "stopped-vm", stopped: true, m2: full, untouched: true},
		{name: "group-skips-full-member", target: "@room", m2: full, other: 8 * gib},
		{name: "group-prefers-the-first", target: "@room", reserved: 8 * gib},
		{name: "group-full", target: "@room", m2: full, m3: full, refused: refused + "\n" + strings.Replace(refused, `"m2"`, `"m3"`, 1)},
		{name: "group-full-for-a-user", target: "@room", m2: full, m3: full, user: true, refused: `No target for instance "c1" has enough memory, or it couldn't be checked`},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			for name, instances := range map[string][]api.Instance{"m2": tc.m2, "m3": tc.m3} {
				members[name].total, members[name].instances, members[name].fail = 100*gib, instances, tc.fail
				members[name].asked.Store(0)
			}

			switch {
			case tc.off:
				s.issue752Setting("")
			case tc.reserve == "":
				s.issue752Setting("10%")
			default:
				s.issue752Setting(tc.reserve)
			}

			routes := map[string]string{}
			if tc.user {
				routes["unix"] = "issue752"
			}

			require.NoError(s.d.authorizer.Configure(routes, map[string]auth.Authorizer{"issue752": &issue752Authorizer{allow}}, false))

			limit := tc.limit
			if limit == "" && !strings.HasPrefix(tc.name, "no-limits") {
				limit = "8GiB"
			}

			var reserved map[movingVM]int64
			instance.Load = func(*state.State, db.InstanceArgs, api.Project) (instance.Instance, error) {
				return &issue752VM{Instance: inst, stopped: tc.stopped, limit: limit, reserved: &reserved}, nil
			}

			pending := map[movingVM]int64{}
			if tc.pending > 0 {
				pending[movingVM{tc.pendingID, cmp.Or(tc.pendingTo, "m2")}] = tc.pending
			}

			movingVMs = maps.Clone(pending)

			target := tc.target
			if target == "" {
				target = "m2"
			}

			before := operations.Clone()
			req := httptest.NewRequest(http.MethodPost, "/1.0/instances/c1?target="+target, strings.NewReader(`{"migration": true, "live": true}`))
			req.SetPathValue("name", "c1")
			ctx := context.WithValue(context.WithValue(req.Context(), request.CtxProtocol, "unix"), request.CtxUsername, "issue752")
			resp := instancePost(s.d, req.WithContext(ctx))

			if tc.refused != "" {
				require.Equal(http.StatusBadRequest, resp.Code())
				require.Equal(tc.refused, resp.String())
				for id := range operations.Clone() {
					require.Contains(before, id, "The refused move left an operation")
				}
			} else {
				rec := httptest.NewRecorder()
				require.NoError(resp.Render(rec))
				require.Equal(http.StatusAccepted, rec.Code, rec.Body.String())
				op, err := operations.OperationGetInternal(resp.String())
				require.NoError(err)

				// The fake member takes no instance.
				require.Error(op.Wait(context.Background()))
				switch {
				case tc.again:
					require.Equal(pending, reserved)
				case tc.reserved > 0:
					require.Equal(tc.reserved, reserved[movingVM{inst.ID(), "m2"}])
					require.Len(reserved, len(pending)+1)
				case tc.other > 0:
					require.Equal(map[movingVM]int64{{inst.ID(), "m3"}: tc.other}, reserved)
				default:
					require.Empty(reserved)
				}

				s.crossMemberCancelOperations(before)
			}

			if tc.untouched {
				require.Zero(members["m2"].asked.Load())
			}

			// Whatever the move ended with, its memory is given back, and only its own.
			require.Equal(pending, movingVMs)
			movingVMs = map[movingVM]int64{}
		})
	}
}
