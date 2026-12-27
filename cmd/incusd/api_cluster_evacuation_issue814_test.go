package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/ovn-kubernetes/libovsdb/database/inmemory"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	ovsdbServer "github.com/ovn-kubernetes/libovsdb/server"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	ovnSB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-sb"
	"github.com/lxc/incus/v7/internal/server/network/ovs"
	ovsSwitch "github.com/lxc/incus/v7/internal/server/network/ovs/schema/ovs"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// issue814Session is one relayed client connection.
type issue814Session struct {
	client *net.TCPConn
	server net.Conn
	lost   atomic.Bool
}

// issue814Relay sits between an OVSDB client and its server and can make the server forget a session without the
// client noticing, as when the member's path to the database goes away for a while.
type issue814Relay struct {
	listener net.Listener
	target   string

	down  atomic.Bool
	reset atomic.Bool

	mu       sync.Mutex
	sessions []*issue814Session
	accepted int
}

// newIssue814Relay relays TCP connections on a local port to the unix socket target. Like the servers, it stays up for
// the rest of the test binary.
func newIssue814Relay(t *testing.T, target string) *issue814Relay {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	r := &issue814Relay{listener: listener, target: target}
	go r.serve()

	return r
}

// serve accepts client connections and relays each one to its own server connection.
func (r *issue814Relay) serve() {
	for {
		conn, err := r.listener.Accept()
		if err != nil {
			return
		}

		// No path to the database: the connection goes nowhere.
		if r.down.Load() {
			_ = conn.Close()
			continue
		}

		server, err := net.Dial("unix", r.target)
		if err != nil {
			_ = conn.Close()
			continue
		}

		client, ok := conn.(*net.TCPConn)
		if !ok {
			_ = conn.Close()
			_ = server.Close()
			continue
		}

		sess := &issue814Session{client: client, server: server}

		r.mu.Lock()
		if r.down.Load() {
			r.mu.Unlock()
			_ = client.Close()
			_ = server.Close()
			continue
		}

		r.sessions = append(r.sessions, sess)
		r.accepted++
		r.mu.Unlock()

		// Server to client, nothing reaches the client once the session is lost.
		go func() {
			buf := make([]byte, 64*1024)
			for {
				n, err := server.Read(buf)
				if n > 0 && !sess.lost.Load() {
					_, _ = client.Write(buf[:n])
				}

				if err != nil {
					break
				}
			}

			if !sess.lost.Load() {
				_ = client.Close()
			}
		}()

		// Client to server, the first bytes on a lost session get a reset as from a server without that session.
		go func() {
			buf := make([]byte, 64*1024)
			for {
				n, err := client.Read(buf)
				if n > 0 {
					if sess.lost.Load() {
						r.reset.Store(true)
						_ = client.SetLinger(0)
						_ = client.Close()
						return
					}

					_, _ = server.Write(buf[:n])
				}

				if err != nil {
					_ = client.Close()
					_ = server.Close()
					return
				}
			}
		}()
	}
}

// pathDown takes the path to the database away: the server drops every current session while its client still believes
// it open, and new connections go nowhere.
func (r *issue814Relay) pathDown() {
	r.down.Store(true)

	r.mu.Lock()
	defer r.mu.Unlock()

	for _, sess := range r.sessions {
		sess.lost.Store(true)
		_ = sess.server.Close()
	}

	r.sessions = nil
}

// pathUp brings the path to the database back.
func (r *issue814Relay) pathUp() {
	r.down.Store(false)
}

// connections returns how many client connections the relay accepted.
func (r *issue814Relay) connections() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.accepted
}

// issue814Serve serves an in-memory OVSDB database on a unix socket. It stays up for the rest of the test binary:
// the OVN clients have no Close and would otherwise keep redialling a closed server.
func issue814Serve(t *testing.T, schema ovsdb.DatabaseSchema, clientModel ovsdbModel.ClientDBModel, socket string) {
	discard := logr.Discard()
	dbModel, errs := ovsdbModel.NewDatabaseModel(schema, clientModel)
	require.Empty(t, errs)

	database := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{schema.Name: clientModel}, &discard)
	server, err := ovsdbServer.NewOvsdbServer(database, &discard, dbModel)
	require.NoError(t, err)

	go func() { _ = server.Serve("unix", socket) }()

	require.Eventually(t, server.Ready, 5*time.Second, 10*time.Millisecond)
}

// issue814TestSuite exercises a restore through the mock daemon with OVN databases in memory.
type issue814TestSuite struct {
	daemonTestSuite
}

// TestIssue814Suite runs the restore tests of issue 814.
func TestIssue814Suite(t *testing.T) {
	suite.Run(t, &issue814TestSuite{})
}

// TearDownTest stops the restored networks before the mock daemon shuts down.
func (s *issue814TestSuite) TearDownTest() {
	networkShutdown(s.d.State())
	s.daemonTestSuite.TearDownTest()
}

// issue814Setup connects the daemon to in-memory OVN and OVS databases, the northbound one through a relay, and
// creates and starts one OVN network per name.
func (s *issue814TestSuite) issue814Setup(names ...string) (*issue814Relay, *networkOVN.NB, []int64) {
	t := s.T()
	ctx := context.Background()
	dir := t.TempDir()

	nbModel, err := ovnNB.FullDatabaseModel()
	s.Require().NoError(err)

	issue814Serve(t, ovnNB.Schema(), nbModel, filepath.Join(dir, "nb.sock"))
	relay := newIssue814Relay(t, filepath.Join(dir, "nb.sock"))

	nb, err := networkOVN.NewNB("tcp:"+relay.listener.Addr().String(), "", "", "")
	s.Require().NoError(err)

	sbModel, err := ovnSB.FullDatabaseModel()
	s.Require().NoError(err)

	issue814Serve(t, ovnSB.Schema(), sbModel, filepath.Join(dir, "sb.sock"))
	sb, err := networkOVN.NewSB("unix:"+filepath.Join(dir, "sb.sock"), "", "", "")
	s.Require().NoError(err)

	vsModel, err := ovsSwitch.FullDatabaseModel()
	s.Require().NoError(err)

	issue814Serve(t, ovsSwitch.Schema(), vsModel, filepath.Join(dir, "ovs.sock"))
	func() {
		writer, err := ovsClient.NewOVSDBClient(vsModel, ovsClient.WithEndpoint("unix:"+filepath.Join(dir, "ovs.sock")))
		s.Require().NoError(err)

		wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()

		s.Require().NoError(writer.Connect(wctx))
		defer writer.Close()

		ops, err := writer.Create(&ovsSwitch.OpenvSwitch{UUID: "root", ExternalIDs: map[string]string{"system-id": "chassis-local"}})
		s.Require().NoError(err)

		results, err := writer.Transact(wctx, ops...)
		s.Require().NoError(err)

		_, err = ovsdb.CheckOperationResults(results, ops)
		s.Require().NoError(err)
	}()

	vswitch, err := ovs.NewVSwitch("unix:" + filepath.Join(dir, "ovs.sock"))
	s.Require().NoError(err)

	s.d.ovnnb = nb
	s.d.ovnsb = sb
	s.d.ovs = vswitch
	st := s.d.State()

	networkIDs := make([]int64, 0, len(names))
	for i, name := range names {
		var networkID int64
		err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, map[string]string{
				"network": "none", "ipv4.address": fmt.Sprintf("10.81.%d.1/24", 4+i), "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": fmt.Sprintf("00:16:3e:81:40:%02x", 1+i),
			})

			return err
		})
		s.Require().NoError(err)

		n, err := network.LoadByName(st, api.ProjectDefaultName, name)
		s.Require().NoError(err)
		s.Require().NoError(n.Create(clusterRequest.ClientTypeNormal))
		s.Require().NoError(n.Start())

		err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			err := tx.NetworkNodeCreated(networkID)
			if err != nil {
				return err
			}

			return tx.NetworkCreated(api.ProjectDefaultName, name)
		})
		s.Require().NoError(err)
		s.Require().True(network.IsAvailable(api.ProjectDefaultName, name))

		networkIDs = append(networkIDs, networkID)
	}

	return relay, nb, networkIDs
}

// issue814EvacuateRestore evacuates the member, which stops its networks, and restores it. Before that it removes the
// networks' port groups, so that the restore's network starts send requests to the northbound database. With cutPath
// the path to the database goes away during the evacuation, unnoticed by the client, and comes back for the restore.
func (s *issue814TestSuite) issue814EvacuateRestore(ctx context.Context, relay *issue814Relay, nb *networkOVN.NB, networkIDs []int64, cutPath bool) error {
	st := s.d.State()

	for _, networkID := range networkIDs {
		portGroup := acl.OVNIntSwitchPortGroupName(networkID)
		s.Require().NoError(nb.DeletePortGroup(ctx, portGroup))
		s.Require().Eventually(func() bool {
			uuid, _, err := nb.GetPortGroupInfo(ctx, portGroup)
			return err == nil && uuid == ""
		}, 5*time.Second, 10*time.Millisecond)
	}

	if cutPath {
		relay.pathDown()
	}

	err := evacuateClusterMember(ctx, st, &operations.Operation{}, st.ServerName, "stop", evacuateStopInstance, evacuateMigrateInstance(nil))
	if cutPath {
		relay.pathUp()
	}

	s.Require().NoError(err)

	req := httptest.NewRequest(http.MethodPost, "/1.0/cluster/members/"+st.ServerName+"/state", nil)
	req.SetPathValue("name", st.ServerName)
	resp := restoreClusterMember(s.d, req, true)
	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().NoError(resp.Render(httptest.NewRecorder()))

	return op.Wait(ctx)
}

// issue814CheckStarted checks that the networks are available right after the restore and recreated their port groups.
func (s *issue814TestSuite) issue814CheckStarted(ctx context.Context, nb *networkOVN.NB, names []string, networkIDs []int64) {
	for _, name := range names {
		s.True(network.IsAvailable(api.ProjectDefaultName, name), "network %q unavailable after the restore", name)
	}

	for i, name := range names {
		portGroup := acl.OVNIntSwitchPortGroupName(networkIDs[i])
		s.Eventually(func() bool {
			uuid, _, err := nb.GetPortGroupInfo(ctx, portGroup)
			return err == nil && uuid != ""
		}, 5*time.Second, 10*time.Millisecond, "port group of network %q missing after the restore", name)
	}
}

// TestRestoreAfterOVNPathCut checks that the networks a restore starts don't use a connection to the northbound
// database that died during the evacuation without the client noticing.
func (s *issue814TestSuite) TestRestoreAfterOVNPathCut() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	names := []string{"ovn814cut1", "ovn814cut2"}
	relay, nb, networkIDs := s.issue814Setup(names...)

	err := s.issue814EvacuateRestore(ctx, relay, nb, networkIDs, true)
	s.Require().NoError(err)

	s.issue814CheckStarted(ctx, nb, names, networkIDs)
	s.False(relay.reset.Load(), "the client sent data on the lost northbound session")
	s.GreaterOrEqual(relay.connections(), 2, "the client never reconnected")
}

// TestRestoreWithOVNPathKept is the control: the same evacuation and restore with the path kept.
func (s *issue814TestSuite) TestRestoreWithOVNPathKept() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	names := []string{"ovn814kept1", "ovn814kept2"}
	relay, nb, networkIDs := s.issue814Setup(names...)

	err := s.issue814EvacuateRestore(ctx, relay, nb, networkIDs, false)
	s.Require().NoError(err)

	s.issue814CheckStarted(ctx, nb, names, networkIDs)
}
