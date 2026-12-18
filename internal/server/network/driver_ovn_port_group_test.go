//go:build linux && cgo && !agent

package network

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/uuid"
	ovsdbDatabase "github.com/ovn-kubernetes/libovsdb/database"
	"github.com/ovn-kubernetes/libovsdb/database/inmemory"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
	ovsdbServer "github.com/ovn-kubernetes/libovsdb/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	networkOVN "github.com/lxc/incus/v7/internal/server/network/ovn"
	ovnNB "github.com/lxc/incus/v7/internal/server/network/ovn/schema/ovn-nb"
)

const (
	ovnPortGroupTestPass int32 = iota
	ovnPortGroupTestRPCError
	ovnPortGroupTestResultError
)

// ovnPortGroupTestRelay relays an OVSDB connection and, when told to, answers transactions itself with a failure.
type ovnPortGroupTestRelay struct {
	mode atomic.Int32
}

// newOVNPortGroupTestRelay listens on a new unix socket and relays each connection to the target socket.
func newOVNPortGroupTestRelay(t *testing.T, target string) (*ovnPortGroupTestRelay, string) {
	t.Helper()

	relay := &ovnPortGroupTestRelay{}
	socketPath := filepath.Join(t.TempDir(), "relay.sock")

	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)

	var connsMu sync.Mutex
	conns := []net.Conn{}
	t.Cleanup(func() {
		_ = listener.Close()

		connsMu.Lock()
		defer connsMu.Unlock()

		for _, conn := range conns {
			_ = conn.Close()
		}
	})

	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}

			server, err := net.Dial("unix", target)
			if err != nil {
				_ = client.Close()
				return
			}

			connsMu.Lock()
			conns = append(conns, client, server)
			connsMu.Unlock()

			// Whole messages only, so injected replies never interleave with relayed ones.
			var writeMu sync.Mutex
			writeClient := func(msg []byte) error {
				writeMu.Lock()
				defer writeMu.Unlock()

				_, err := client.Write(msg)

				return err
			}

			go func() {
				decoder := json.NewDecoder(server)
				for {
					var msg json.RawMessage
					if decoder.Decode(&msg) != nil || writeClient(msg) != nil {
						return
					}
				}
			}()

			go func() {
				decoder := json.NewDecoder(client)
				for {
					var msg json.RawMessage
					if decoder.Decode(&msg) != nil {
						return
					}

					req := struct {
						Method string          `json:"method"`
						ID     json.RawMessage `json:"id"`
					}{}

					_ = json.Unmarshal(msg, &req)

					mode := relay.mode.Load()
					if req.Method == "transact" && mode != ovnPortGroupTestPass {
						reply := map[string]any{"id": req.ID, "result": nil, "error": "Injected failure"}
						if mode == ovnPortGroupTestResultError {
							reply = map[string]any{"id": req.ID, "result": []map[string]string{{"error": "resources exhausted", "details": "Injected failure"}}, "error": nil}
						}

						replyJSON, err := json.Marshal(reply)
						if err != nil || writeClient(replyJSON) != nil {
							return
						}

						continue
					}

					_, err := server.Write(msg)
					if err != nil {
						return
					}
				}
			}()
		}
	}()

	return relay, socketPath
}

// TestOVNNetworkPortGroupExisting checks that a network accepts a port group that exists on the server but not yet in its cache.
func TestOVNNetworkPortGroupExisting(t *testing.T) {
	tests := []struct {
		name  string
		check func(t *testing.T, nb *networkOVN.NB, relay *ovnPortGroupTestRelay, nbDatabase ovsdbDatabase.Database, schemaName string, n *ovn)
	}{
		{
			name: "committed-elsewhere",
			check: func(t *testing.T, nb *networkOVN.NB, relay *ovnPortGroupTestRelay, nbDatabase ovsdbDatabase.Database, schemaName string, n *ovn) {
				// A commit straight into the database sends no monitor update, as for a member whose cache lags.
				rowUUID := uuid.NewString()
				txn := nbDatabase.NewTransaction(schemaName)
				_, update := txn.Transact(ovsdb.Operation{Op: ovsdb.OperationInsert, Table: "Port_Group", Row: ovsdb.Row{"name": "incus_net1"}, UUID: rowUUID})
				require.NoError(t, nbDatabase.Commit(schemaName, uuid.New(), update))

				pgUUID, _, err := nb.GetPortGroupInfo(context.Background(), "incus_net1")
				require.NoError(t, err)
				require.Empty(t, pgUUID)

				require.NoError(t, n.ensureNetworkPortGroup(1))

				rows, err := nbDatabase.List(schemaName, "Port_Group")
				require.NoError(t, err)
				assert.Len(t, rows, 1)
				assert.Contains(t, rows, rowUUID)
			},
		},
		{
			name: "strict-duplicate",
			check: func(t *testing.T, nb *networkOVN.NB, relay *ovnPortGroupTestRelay, nbDatabase ovsdbDatabase.Database, schemaName string, n *ovn) {
				require.NoError(t, nb.CreatePortGroup(context.Background(), 1, "incus_net1", nil, ""))

				err := nb.CreatePortGroup(context.Background(), 1, "incus_net1", nil, "")
				assert.ErrorIs(t, err, networkOVN.ErrExists)

				var constraintErr *ovsdb.ConstraintViolation
				assert.ErrorAs(t, err, &constraintErr)
			},
		},
		{
			name: "cached",
			check: func(t *testing.T, nb *networkOVN.NB, relay *ovnPortGroupTestRelay, nbDatabase ovsdbDatabase.Database, schemaName string, n *ovn) {
				require.NoError(t, nb.CreatePortGroup(context.Background(), 1, "incus_net1", nil, ""))
				require.Eventually(t, func() bool {
					pgUUID, _, err := nb.GetPortGroupInfo(context.Background(), "incus_net1")

					return err == nil && pgUUID != ""
				}, 5*time.Second, 10*time.Millisecond)

				// Any transaction would now fail, so a pass shows that no insert was attempted.
				relay.mode.Store(ovnPortGroupTestRPCError)
				require.NoError(t, n.ensureNetworkPortGroup(1))
				relay.mode.Store(ovnPortGroupTestPass)

				rows, err := nbDatabase.List(schemaName, "Port_Group")
				require.NoError(t, err)
				assert.Len(t, rows, 1)
			},
		},
		{
			name: "rpc-error",
			check: func(t *testing.T, nb *networkOVN.NB, relay *ovnPortGroupTestRelay, nbDatabase ovsdbDatabase.Database, schemaName string, n *ovn) {
				relay.mode.Store(ovnPortGroupTestRPCError)
				err := n.ensureNetworkPortGroup(1)
				relay.mode.Store(ovnPortGroupTestPass)

				require.ErrorContains(t, err, "Injected failure")
				assert.NotErrorIs(t, err, networkOVN.ErrExists)

				rows, err := nbDatabase.List(schemaName, "Port_Group")
				require.NoError(t, err)
				assert.Empty(t, rows)
			},
		},
		{
			name: "result-error",
			check: func(t *testing.T, nb *networkOVN.NB, relay *ovnPortGroupTestRelay, nbDatabase ovsdbDatabase.Database, schemaName string, n *ovn) {
				relay.mode.Store(ovnPortGroupTestResultError)
				err := n.ensureNetworkPortGroup(1)
				relay.mode.Store(ovnPortGroupTestPass)

				require.ErrorContains(t, err, "1 ovsdb operations failed")
				assert.NotErrorIs(t, err, networkOVN.ErrExists)

				rows, err := nbDatabase.List(schemaName, "Port_Group")
				require.NoError(t, err)
				assert.Empty(t, rows)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clientModel, err := ovnNB.FullDatabaseModel()
			require.NoError(t, err)

			schema := ovnNB.Schema()
			dbModel, errs := ovsdbModel.NewDatabaseModel(schema, clientModel)
			require.Empty(t, errs)

			discard := logr.Discard()
			database := inmemory.NewDatabase(map[string]ovsdbModel.ClientDBModel{schema.Name: clientModel}, &discard)
			server, err := ovsdbServer.NewOvsdbServer(database, &discard, dbModel)
			require.NoError(t, err)

			socketPath := filepath.Join(t.TempDir(), "ovnnb.sock")
			go func() { _ = server.Serve("unix", socketPath) }()

			t.Cleanup(server.Close)
			require.Eventually(t, server.Ready, 5*time.Second, 10*time.Millisecond)

			relay, relayPath := newOVNPortGroupTestRelay(t, socketPath)
			nb, err := networkOVN.NewNB("unix:"+relayPath, "", "", "")
			require.NoError(t, err)

			f := ovnCleanupNewFixture(t)
			f.nb = nb

			id := f.create("net29", db.NetworkTypeOVN, map[string]string{"network": "none", "ipv4.address": "10.32.6.1/24", "ipv6.address": "none"})
			require.Equal(t, int64(1), id)

			tt.check(t, nb, relay, database, schema.Name, f.load("net29"))
		})
	}
}
