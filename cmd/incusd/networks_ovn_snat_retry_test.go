package main

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"
	ovsClient "github.com/ovn-kubernetes/libovsdb/client"
	"github.com/ovn-kubernetes/libovsdb/database/inmemory"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	ovsdbServer "github.com/ovn-kubernetes/libovsdb/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/bgp"
	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/network"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

// TestNetworksPostClusterOVNSNATRetry verifies a retried child create applies its parent's current external address to its SNAT.
func TestNetworksPostClusterOVNSNATRetry(t *testing.T) {
	for _, variant := range []string{"created-member", "pending-member"} {
		t.Run(variant, func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())

			c, cleanup := db.NewTestCluster(t)
			t.Cleanup(cleanup)

			ctx := context.Background()
			clientModel, err := ovnNB.FullDatabaseModel()
			require.NoError(t, err)

			schema := ovnNB.Schema()
			dbModel, errs := ovsdbModel.NewDatabaseModel(schema, clientModel)
			require.Empty(t, errs)

			discard := logr.Discard()
			database := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{schema.Name: clientModel}, &discard)
			nbServer, err := ovsdbServer.NewOvsdbServer(database, &discard, dbModel)
			require.NoError(t, err)

			socketPath := filepath.Join(t.TempDir(), "ovnnb.sock")
			go func() { _ = nbServer.Serve("unix", socketPath) }()

			t.Cleanup(nbServer.Close)
			require.Eventually(t, nbServer.Ready, 5*time.Second, 10*time.Millisecond)

			endpoint := "unix:" + socketPath
			nb, err := networkOVN.NewNB(endpoint, "", "", "")
			require.NoError(t, err)

			s := &state.State{
				DB:         &db.DB{Cluster: c},
				OS:         &sys.OS{VarDir: t.TempDir()},
				BGP:        bgp.NewServer(),
				OVN:        func() (*networkOVN.NB, *networkOVN.SB, error) { return nb, nil, nil },
				Endpoints:  &endpoints.Endpoints{},
				ServerCert: func() *localtls.CertInfo { return nil },
			}

			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				globalConfig, err := clusterConfig.Load(ctx, tx)
				s.GlobalConfig = globalConfig

				return err
			})
			require.NoError(t, err)

			var memberID int64
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				memberID, err = tx.CreateNode("B", "192.0.2.2:8443")
				return err
			})
			require.NoError(t, err)
			require.Equal(t, int64(2), memberID)

			load := func(name string) network.Network {
				t.Helper()

				n, err := network.LoadByName(s, api.ProjectDefaultName, name)
				require.NoError(t, err)

				return n
			}

			var uplinkID int64
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "uplink", "", db.NetworkTypePhysical, map[string]string{
					"parent": "none", "ipv4.gateway": "198.51.100.1/24", "ipv4.ovn.ranges": "198.51.100.10-198.51.100.20", "ipv6.gateway": "none",
				})
				if err != nil {
					return err
				}

				uplinkID = id

				return tx.NetworkNodeCreated(id)
			})
			require.NoError(t, err)
			require.Equal(t, int64(1), uplinkID)

			var ownerID int64
			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "netU", "", db.NetworkTypeOVN, map[string]string{
					"network": "uplink", "ipv4.address": "10.29.4.1/24", "ipv4.nat": "true", "ipv6.address": "none", "bridge.mtu": "1442", "bridge.hwaddr": "00:16:3e:29:30:04",
				})
				ownerID = id

				return err
			})
			require.NoError(t, err)
			require.Equal(t, int64(2), ownerID)
			require.NoError(t, load("netU").Create(clusterRequest.ClientTypeNormal))

			err = c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.NetworkNodeCreated(ownerID)
			})
			require.NoError(t, err)

			owner := load("netU")
			require.Equal(t, "198.51.100.10", owner.Config()["volatile.network.ipv4.address"])

			ovnType, err := network.LoadByType("ovn")
			require.NoError(t, err)

			clusterCreate := func(name string, config map[string]string) error {
				t.Helper()

				var netInfo *api.Network
				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, info, _, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, name)
					if err != nil && !api.StatusErrorCheck(err, http.StatusNotFound) {
						return err
					}

					netInfo = info
					if netInfo != nil {
						return nil
					}

					members, err := tx.GetNodes(ctx)
					if err != nil {
						return err
					}

					for _, member := range members {
						err = tx.CreatePendingNetwork(ctx, member.Name, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, nil)
						if err != nil {
							return err
						}
					}

					return nil
				})
				require.NoError(t, err)

				return networksPostCluster(ctx, s, api.ProjectDefaultName, netInfo, api.NetworksPost{
					Name: name, Type: "ovn", NetworkPut: api.NetworkPut{Config: config},
				}, clusterRequest.ClientTypeNormal, ovnType)
			}

			execSQL := func(stmt string) {
				t.Helper()

				err := c.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.Tx().ExecContext(ctx, stmt)
					return err
				})
				require.NoError(t, err)
			}

			childConfig := func(subnet string) map[string]string {
				return map[string]string{"parent": "netU", "ipv4.address": subnet, "ipv4.nat": "true", "ipv6.address": "none", "bridge.mtu": "1442"}
			}

			readNAT := func() []string {
				t.Helper()

				reader, err := ovsClient.NewOVSDBClient(clientModel, ovsClient.WithEndpoint(endpoint))
				require.NoError(t, err)

				rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()

				require.NoError(t, reader.Connect(rctx))
				defer reader.Close()

				_, err = reader.MonitorAll(rctx)
				require.NoError(t, err)

				routers := []ovnNB.LogicalRouter{}
				require.NoError(t, reader.List(rctx, &routers))

				natRows := []ovnNB.NAT{}
				require.NoError(t, reader.List(rctx, &natRows))

				natByUUID := map[string]string{}
				for _, row := range natRows {
					natByUUID[row.UUID] = fmt.Sprintf("%s %s %s", row.Type, row.LogicalIP, row.ExternalIP)
				}

				tuples := []string{}
				found := false
				for _, router := range routers {
					if router.Name != fmt.Sprintf("incus-net%d-lr", ownerID) {
						continue
					}

					found = true
					for _, id := range router.Nat {
						tuple, ok := natByUUID[id]
						require.True(t, ok, "Missing NAT row %s", id)
						tuples = append(tuples, tuple)
					}
				}

				require.True(t, found)
				slices.Sort(tuples)

				return tuples
			}

			require.NoError(t, clusterCreate("childC", childConfig("10.29.5.1/24")))
			execSQL("CREATE TRIGGER snat_retry_member_down BEFORE UPDATE OF state ON networks WHEN NEW.name = 'childR' AND NEW.state = 1 BEGIN SELECT RAISE(ABORT, 'member down'); END")
			require.ErrorContains(t, clusterCreate("childR", childConfig("10.29.6.1/24")), "member down")

			child := load("childR")
			require.Equal(t, api.NetworkStatusErrored, child.Status())
			require.Equal(t, api.NetworkStatusCreated, child.LocalStatus())
			require.Equal(t, []string{
				"snat 10.29.4.0/24 198.51.100.10",
				"snat 10.29.5.0/24 198.51.100.10",
				"snat 10.29.6.0/24 198.51.100.10",
			}, readNAT())

			execSQL("DROP TRIGGER snat_retry_member_down")

			newConfig := maps.Clone(owner.Config())
			newConfig["volatile.network.ipv4.address"] = "198.51.100.15"
			require.NoError(t, owner.Update(api.NetworkPut{Config: newConfig}, "", clusterRequest.ClientTypeNormal))
			require.Equal(t, []string{
				"snat 10.29.4.0/24 198.51.100.15",
				"snat 10.29.5.0/24 198.51.100.15",
				"snat 10.29.6.0/24 198.51.100.10",
			}, readNAT())

			expectedLocalStatus := api.NetworkStatusCreated
			if variant == "pending-member" {
				c.NodeID(memberID)
				expectedLocalStatus = api.NetworkStatusPending
			}

			child = load("childR")
			require.Equal(t, api.NetworkStatusErrored, child.Status())
			require.Equal(t, expectedLocalStatus, child.LocalStatus())
			require.NoError(t, clusterCreate("childR", nil))

			child = load("childR")
			assert.Equal(t, api.NetworkStatusCreated, child.Status())
			assert.Equal(t, api.NetworkStatusCreated, child.LocalStatus())
			assert.Equal(t, []string{
				"snat 10.29.4.0/24 198.51.100.15",
				"snat 10.29.5.0/24 198.51.100.15",
				"snat 10.29.6.0/24 198.51.100.15",
			}, readNAT())
		})
	}
}
