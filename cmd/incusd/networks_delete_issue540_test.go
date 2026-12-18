package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cowsqlcluster "github.com/cowsql/go-cowsql/cluster"
	cowsqlTLS "github.com/cowsql/go-cowsql/cluster/tls"
	"github.com/go-logr/logr"
	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/ovn-kubernetes/libovsdb/database/inmemory"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	ovsdbServer "github.com/ovn-kubernetes/libovsdb/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/incusos"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/bgp"
	"github.com/lxc/incus/v7/internal/server/certificate"
	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/network/acl"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/network/ovs"
	ovsSwitch "github.com/lxc/incus/v7/internal/server/network/ovs/schema/ovs"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
	"github.com/lxc/incus/v7/shared/util"
)

// issue540NetworkConfig is the global config of the OVN network the tests delete.
var issue540NetworkConfig = map[string]string{
	"network":       "none",
	"ipv4.address":  "10.54.0.1/24",
	"ipv6.address":  "none",
	"bridge.mtu":    "1442",
	"bridge.hwaddr": "00:16:3e:54:00:01",
}

// issue540Record is the database state of a network: its global status and the status of each member row.
type issue540Record struct {
	status string
	rows   map[int64]string
}

// issue540SkipOnIncusOS skips a test on a host that runs the IncusOS API, as the tests rely on its socket being absent.
func issue540SkipOnIncusOS(t *testing.T) {
	t.Helper()

	if util.PathExists("/run/incus-os/unix.socket") {
		t.Skip("The IncusOS API socket exists on this host")
	}
}

// issue540Cluster returns a test database with the local member 1 and a member 2 "B".
func issue540Cluster(t *testing.T) *db.Cluster {
	t.Helper()

	t.Setenv("INCUS_DIR", t.TempDir())

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateNode("B", "192.0.2.2:8443")
		return err
	})
	require.NoError(t, err)

	return c
}

// issue540CreateNetwork defines an OVN network as a clustered create leaves it: member 1 created it, member 2 has the
// given row ("pending", "created" or "absent"), and the global status is the given one ("pending", "errored" or "created").
func issue540CreateNetwork(t *testing.T, c *db.Cluster, name string, global string, rowB string) int64 {
	t.Helper()

	members := []string{"none"}
	if rowB != "absent" {
		members = append(members, "B")
	}

	var networkID int64
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, member := range members {
			err := tx.CreatePendingNetwork(ctx, member, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, nil)
			if err != nil {
				return err
			}
		}

		var err error
		networkID, err = tx.GetNetworkID(ctx, api.ProjectDefaultName, name)
		if err != nil {
			return err
		}

		err = tx.CreateNetworkConfig(networkID, 0, issue540NetworkConfig)
		if err != nil {
			return err
		}

		switch global {
		case "errored":
			err = tx.NetworkErrored(api.ProjectDefaultName, name)
		case "created":
			err = tx.NetworkCreated(api.ProjectDefaultName, name)
		}

		if err != nil {
			return err
		}

		return tx.NetworkNodeCreated(networkID)
	})
	require.NoError(t, err)

	if rowB == "created" {
		issue540AsMember(c, 2, func() {
			err = c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.NetworkNodeCreated(networkID)
			})
		})
		require.NoError(t, err)
	}

	return networkID
}

// issue540AsMember runs f with the database acting as the given member, then as member 1 again.
func issue540AsMember(c *db.Cluster, memberID int64, f func()) {
	c.NodeID(memberID)
	defer c.NodeID(1)

	f()
}

// issue540ReadRecord returns the database state of a network, or nil if it doesn't exist.
func issue540ReadRecord(t *testing.T, c *db.Cluster, name string) *issue540Record {
	t.Helper()

	var record *issue540Record
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, info, nodes, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, name)
		if err != nil {
			if api.StatusErrorCheck(err, http.StatusNotFound) {
				return nil
			}

			return err
		}

		record = &issue540Record{status: info.Status, rows: map[int64]string{}}
		for id, node := range nodes {
			record.rows[id] = db.NetworkStateToAPIStatus(node.State)
		}

		return nil
	})
	require.NoError(t, err)

	return record
}

// issue540FailingDaemon returns a member daemon that cannot load OVN networks: its IncusOS client can't reach the
// IncusOS API, so the OVN driver fails on the IncusOS service check.
func issue540FailingDaemon(t *testing.T, c *db.Cluster) *Daemon {
	t.Helper()

	client, err := incusos.NewClient()
	require.NoError(t, err)

	return &Daemon{db: &db.DB{Cluster: c}, os: &sys.OS{VarDir: t.TempDir(), IncusOS: client}, shutdownCtx: context.Background()}
}

// issue540Render renders a handler response and returns its HTTP status code and error text.
func issue540Render(t *testing.T, resp response.Response) (int, string) {
	t.Helper()

	rec := httptest.NewRecorder()
	require.NoError(t, resp.Render(rec))

	body := api.ResponseRaw{}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))

	return rec.Code, body.Error
}

// TestNetworkDeleteIssue540Notification checks that a member that cannot load an OVN network acknowledges the delete
// notification of a network that is not created cluster-wide and that its row never marked created, and refuses otherwise.
func TestNetworkDeleteIssue540Notification(t *testing.T) {
	issue540SkipOnIncusOS(t)

	tests := []struct {
		name    string
		global  string
		rowB    string
		notify  bool
		project string
		missing bool
		wantErr string
	}{
		{name: "errored-pending-row", global: "errored", rowB: "pending", notify: true},
		{name: "pending-pending-row", global: "pending", rowB: "pending", notify: true},
		{name: "errored-no-row", global: "errored", rowB: "absent", notify: true},
		{name: "pending-no-row", global: "pending", rowB: "absent", notify: true},
		{name: "errored-pending-row-denied-project", global: "errored", rowB: "pending", notify: true, project: "p1", wantErr: "Network not found"},
		{name: "errored-created-row", global: "errored", rowB: "created", notify: true, wantErr: "Failed loading network"},
		{name: "created-no-row", global: "created", rowB: "absent", notify: true, wantErr: "Failed loading network"},
		{name: "errored-pending-row-client", global: "errored", rowB: "pending", wantErr: "Failed loading network"},
		{name: "no-record", notify: true, missing: true, wantErr: "Failed loading network"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := issue540Cluster(t)

			err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})
				if err != nil {
					return err
				}

				return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "restricted.devices.nic": "block"})
			})
			require.NoError(t, err)

			if !tt.missing {
				issue540CreateNetwork(t, c, "net1", tt.global, tt.rowB)
			}

			before := issue540ReadRecord(t, c, "net1")
			d := issue540FailingDaemon(t, c)

			target := "/1.0/networks/net1"
			if tt.project != "" {
				target += "?project=" + tt.project
			}

			r := httptest.NewRequest(http.MethodDelete, target, nil)
			r.SetPathValue("networkName", "net1")
			if tt.notify {
				r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
			}

			var code int
			var errText string
			issue540AsMember(c, 2, func() {
				code, errText = issue540Render(t, networkDelete(d, r))
			})

			if tt.wantErr == "" {
				assert.Equal(t, http.StatusOK, code, errText)
				assert.Empty(t, errText)
			} else {
				assert.Contains(t, errText, tt.wantErr)
				if tt.wantErr == "Network not found" {
					assert.NotContains(t, errText, "Failed loading network")
				}
			}

			// A notification never changes the record, that's the work of the member serving the request.
			assert.Equal(t, before, issue540ReadRecord(t, c, "net1"))
		})
	}
}

// issue540Gateway is a cluster gateway whose notifier reaches the given peers, handing each one over to its handler.
type issue540Gateway struct {
	cowsqlcluster.Gateway

	peers   []string
	start   chan struct{}
	done    chan struct{}
	reached func() bool
}

// NewNotifier returns a notifier calling the hook for each peer, waiting for the peer's handler to finish.
func (g *issue540Gateway) NewNotifier(ctx context.Context, networkCert cowsqlTLS.CertInfo, serverCert cowsqlTLS.CertInfo, _ cowsqlcluster.NotifierPolicy) (cowsqlcluster.Notifier, error) {
	return func(hook func(context.Context, string, cowsqlTLS.CertInfo, cowsqlTLS.CertInfo) error) []error {
		errs := []error{}
		for _, address := range g.peers {
			g.start <- struct{}{}

			err := hook(ctx, address, networkCert, serverCert)
			if err != nil {
				errs = append(errs, err)
			}

			if g.reached() {
				select {
				case <-g.done:
				case <-time.After(10 * time.Second):
					errs = append(errs, errors.New("Timed out waiting for the peer's handler"))
				}
			}
		}

		return errs
	}, nil
}

// issue540OVSDB serves an in-memory OVSDB database for the given schema and returns its endpoint.
func issue540OVSDB(t *testing.T, schema ovsdb.DatabaseSchema, clientModel ovsdbModel.ClientDBModel) string {
	t.Helper()

	dbModel, errs := ovsdbModel.NewDatabaseModel(schema, clientModel)
	require.Empty(t, errs)

	discard := logr.Discard()
	database := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{schema.Name: clientModel}, &discard)
	server, err := ovsdbServer.NewOvsdbServer(database, &discard, dbModel)
	require.NoError(t, err)

	socket := filepath.Join(t.TempDir(), "db.sock")
	go func() { _ = server.Serve("unix", socket) }()

	t.Cleanup(server.Close)
	require.Eventually(t, server.Ready, 5*time.Second, 10*time.Millisecond)

	return "unix:" + socket
}

// issue540NBObjects returns the names of the logical routers and switches in the northbound database that belong to
// the given network.
func issue540NBObjects(t *testing.T, endpoint string, clientModel ovsdbModel.ClientDBModel, networkID int64) []string {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	reader, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(endpoint))
	require.NoError(t, err)
	require.NoError(t, reader.Connect(ctx))
	defer reader.Close()

	_, err = reader.MonitorAll(ctx)
	require.NoError(t, err)

	routers := []ovnNB.LogicalRouter{}
	require.NoError(t, reader.List(ctx, &routers))

	switches := []ovnNB.LogicalSwitch{}
	require.NoError(t, reader.List(ctx, &switches))

	prefix := acl.OVNNetworkPrefix(networkID) + "-"
	names := []string{}
	for _, router := range routers {
		if strings.HasPrefix(router.Name, prefix) {
			names = append(names, router.Name)
		}
	}

	for _, sw := range switches {
		if strings.HasPrefix(sw.Name, prefix) {
			names = append(names, sw.Name)
		}
	}

	slices.Sort(names)

	return names
}

// TestNetworkDeleteIssue540Cluster checks that a delete of a failed OVN network through a member that can load it
// completes while another member cannot load it, unless that other member created it.
func TestNetworkDeleteIssue540Cluster(t *testing.T) {
	issue540SkipOnIncusOS(t)

	tests := []struct {
		name    string
		rowB    string
		wantErr string
	}{
		{name: "peer-pending-row", rowB: "pending"},
		{name: "peer-created-row", rowB: "created", wantErr: "Failed loading network"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			c := issue540Cluster(t)

			nbModel, err := ovnNB.FullDatabaseModel()
			require.NoError(t, err)

			nbEndpoint := issue540OVSDB(t, ovnNB.Schema(), nbModel)
			nb, err := networkOVN.NewNB(nbEndpoint, "", "", "")
			require.NoError(t, err)

			vsModel, err := ovsSwitch.FullDatabaseModel()
			require.NoError(t, err)

			vsEndpoint := issue540OVSDB(t, ovsSwitch.Schema(), vsModel)
			func() {
				writer, err := ovsClient.NewOVSDBClient(vsModel, ovsClient.WithEndpoint(vsEndpoint))
				require.NoError(t, err)
				require.NoError(t, writer.Connect(ctx))
				defer writer.Close()

				ops, err := writer.Create(&ovsSwitch.OpenvSwitch{UUID: "root", ExternalIDs: map[string]string{"system-id": "chassis-a"}})
				require.NoError(t, err)

				results, err := writer.Transact(ctx, ops...)
				require.NoError(t, err)

				_, err = ovsdb.CheckOperationResults(results, ops)
				require.NoError(t, err)
			}()

			vswitch, err := ovs.NewVSwitch(vsEndpoint)
			require.NoError(t, err)

			var globalConfig *clusterConfig.Config
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				globalConfig, err = clusterConfig.Load(ctx, tx)
				return err
			})
			require.NoError(t, err)

			networkID := issue540CreateNetwork(t, c, "net1", "errored", tt.rowB)

			// The peer cannot load OVN networks and serves the delete notifications as member 2.
			peerDaemon := issue540FailingDaemon(t, c)

			var calls atomic.Int32
			start := make(chan struct{}, 1)
			done := make(chan struct{}, 1)

			mux := http.NewServeMux()
			mux.HandleFunc("DELETE /1.0/networks/{networkName}", func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)

				select {
				case <-start:
				case <-time.After(10 * time.Second):
					w.WriteHeader(http.StatusInternalServerError)
					return
				}

				var resp response.Response
				issue540AsMember(c, 2, func() {
					resp = networkDelete(peerDaemon, r)
				})

				done <- struct{}{}

				assert.NoError(t, resp.Render(w))
			})

			peer := httptest.NewUnstartedServer(mux)
			cert := tlstest.TestingKeyPair(t)
			peer.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
			peer.StartTLS()
			t.Cleanup(peer.Close)

			networkEndpoints := &endpoints.Endpoints{}
			networkEndpoints.NetworkUpdateCert(cert)

			router, err := auth.NewRouter(ctx, logger.Log, &certificate.Cache{})
			require.NoError(t, err)

			// The coordinator can load OVN networks and serves the client's request as member 1.
			d := &Daemon{
				db:              &db.DB{Cluster: c},
				os:              &sys.OS{VarDir: t.TempDir()},
				gateway:         &issue540Gateway{peers: []string{peer.Listener.Addr().String()}, start: start, done: done, reached: func() bool { return calls.Load() > 0 }},
				endpoints:       networkEndpoints,
				serverCert:      func() *localtls.CertInfo { return cert },
				serverClustered: true,
				ovnnb:           nb,
				ovnsb:           &networkOVN.SB{},
				ovs:             vswitch,
				bgp:             bgp.NewServer(),
				authorizer:      router,
				events:          events.NewServer(false, false, nil),
				globalConfig:    globalConfig,
				shutdownCtx:     ctx,
			}

			// Member 1 created the network in OVN before the create failed on another member.
			n, err := network.LoadByName(d.State(), api.ProjectDefaultName, "net1")
			require.NoError(t, err)
			require.NoError(t, n.Create(clusterRequest.ClientTypeNormal))

			objects := issue540NBObjects(t, nbEndpoint, nbModel, networkID)
			require.NotEmpty(t, objects)
			before := issue540ReadRecord(t, c, "net1")

			r := httptest.NewRequest(http.MethodDelete, "/1.0/networks/net1", nil)
			r.SetPathValue("networkName", "net1")
			code, errText := issue540Render(t, networkDelete(d, r))

			assert.Equal(t, int32(1), calls.Load())
			assert.Equal(t, int64(1), c.GetNodeID())
			if tt.wantErr == "" {
				assert.Equal(t, http.StatusOK, code, errText)
				assert.Nil(t, issue540ReadRecord(t, c, "net1"))
				assert.Empty(t, issue540NBObjects(t, nbEndpoint, nbModel, networkID))
			} else {
				assert.Contains(t, errText, tt.wantErr)
				assert.Equal(t, before, issue540ReadRecord(t, c, "net1"))
				assert.Equal(t, objects, issue540NBObjects(t, nbEndpoint, nbModel, networkID))
			}
		})
	}
}
