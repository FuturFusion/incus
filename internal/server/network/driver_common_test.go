//go:build linux && cgo && !agent

package network

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// newPeerTestNetwork creates a network backed only by a test cluster database.
func newPeerTestNetwork(t *testing.T) (*db.Cluster, *common, int64) {
	t.Helper()

	c, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)

	var firstID, otherID int64

	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		firstID, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
			Project: api.ProjectDefaultName,
			Name:    "acl-first",
			Ingress: []api.NetworkACLRule{
				{Action: "allow", Source: "@net1/peer1", State: "enabled"},
			},
		})
		if err != nil {
			return err
		}

		otherID, err = dbCluster.CreateNetworkACL(ctx, tx.Tx(), dbCluster.NetworkACL{
			Project: api.ProjectDefaultName,
			Name:    "acl-other",
			Ingress: []api.NetworkACLRule{
				{Action: "allow", Source: "192.0.2.0/24,@net1/peer1", State: "enabled"},
			},
		})
		return err
	})
	require.NoError(t, err)
	require.Less(t, firstID, otherID)

	s := &state.State{DB: &db.DB{Cluster: c}}
	return c, &common{state: s, project: api.ProjectDefaultName, name: "net1"}, otherID
}

// TestPeerUsedByACLSnapshot checks both usage wrappers against concurrent ACL changes.
func TestPeerUsedByACLSnapshot(t *testing.T) {
	tests := []struct {
		name   string
		rename bool
	}{
		{name: "delete"},
		{name: "rename", rename: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, method := range []string{"PeerUsedBy", "peerIsUsed"} {
				t.Run(method, func(t *testing.T) {
					c, n, otherID := newPeerTestNetwork(t)

					var usedBy []string
					var used bool
					var scanErr error
					scan := func() {
						if method == "PeerUsedBy" {
							usedBy, scanErr = n.PeerUsedBy("peer1")
							return
						}

						used, scanErr = n.peerIsUsed("peer2")
					}

					change := func(ctx context.Context, tx *db.ClusterTx) error {
						if tt.rename {
							return dbCluster.RenameNetworkACL(ctx, tx.Tx(), api.ProjectDefaultName, "acl-other", "acl-renamed")
						}

						return dbCluster.DeleteNetworkACL(ctx, tx.Tx(), int(otherID))
					}

					changeBetweenTransactions(t, c, scan, change)
					require.NoError(t, scanErr)
					if method == "PeerUsedBy" {
						require.Equal(t, []string{
							"/1.0/network-acls/acl-first",
							"/1.0/network-acls/acl-other",
						}, usedBy)
					} else {
						require.False(t, used)
					}
				})
			}
		})
	}
}

// changeBetweenTransactions commits after the list and before a reload on the unfixed code.
// The fixed scan may finish before the change; the change must still commit.
// This helper requires sole use of c, no other EnterExclusive call, and no parallel subtests.
// The barriers establish ordering; deadlines depend on scheduling and database progress.
// EnterExclusive's 20-second timeout leaves its inner goroutine running; a blocked RLock cannot be cancelled.
// Such timeouts are reported as incomplete cleanup because the helper cannot repair them.
func changeBetweenTransactions(t *testing.T, c *db.Cluster, scan func(), change func(context.Context, *db.ClusterTx) error) {
	t.Helper()

	pending, err := peerTestWriterPending()
	require.NoError(t, err)
	require.False(t, pending, "Another EnterExclusive is already waiting")

	held, err := c.DB.Begin()
	require.NoError(t, err)
	waits := c.DB.Stats().WaitCount
	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		scan()
	}()

	err = waitForPeerScan("the scan to wait for the connection", func() (bool, error) {
		return c.DB.Stats().WaitCount > waits, nil
	})

	var locked chan error
	if err == nil {
		locked = make(chan error, 1)
		go func() {
			locked <- c.EnterExclusive()
		}()

		err = waitForPeerScan("the exclusive writer to become pending", peerTestWriterPending)
	}

	rollbackErr := held.Rollback()
	if rollbackErr != nil {
		err = errors.Join(err, fmt.Errorf("Failed to release held transaction: %w", rollbackErr))
	}

	if locked != nil {
		select {
		case lockErr := <-locked:
			if lockErr != nil {
				err = errors.Join(err, fmt.Errorf("Cleanup incomplete: EnterExclusive failed: %w", lockErr))
			} else if err != nil {
				c.ReleaseTx(true)
			} else {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				changeErr := c.ExitExclusive(ctx, change)
				cancel()
				if changeErr != nil {
					err = errors.Join(err, fmt.Errorf("Failed to change ACL: %w", changeErr))
				}
			}

		case <-time.After(25 * time.Second):
			err = errors.Join(err, errors.New("Cleanup incomplete: timed out waiting for EnterExclusive"))
		}
	}

	select {
	case <-scanDone:
	case <-time.After(10 * time.Second):
		err = errors.Join(err, errors.New("Cleanup incomplete: timed out waiting for the ACL scan"))
	}

	require.NoError(t, err)
}

// waitForPeerScan polls a barrier until it is observed or its deadline expires.
func waitForPeerScan(what string, ready func() (bool, error)) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		ok, err := ready()
		if err != nil {
			return err
		}

		if ok {
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("Timed out waiting for %s", what)
		}

		time.Sleep(time.Millisecond)
	}
}

// peerTestWriterPending identifies EnterExclusive's inner goroutine waiting for readers.
func peerTestWriterPending() (bool, error) {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	if n == len(buf) {
		return false, errors.New("Goroutine dump was truncated")
	}

	for _, goroutine := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(goroutine, "[sync.RWMutex.Lock") && strings.Contains(goroutine, "github.com/lxc/incus/v7/internal/server/db.(*Cluster).EnterExclusive.func1(") {
			return true, nil
		}
	}

	return false, nil
}

// TestValidateZoneNamesRestricted checks that a restricted project's existing network keeps its DNS zones and doesn't get others.
func TestValidateZoneNamesRestricted(t *testing.T) {
	c, n, _ := newPeerTestNetwork(t)
	err := c.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"old.example.net", "new.example.net", "given.example.net"} {
			_, err := dbCluster.CreateNetworkZone(ctx, tx.Tx(), dbCluster.NetworkZone{Project: api.ProjectDefaultName, Name: name})
			if err != nil {
				return err
			}
		}

		id, err := dbCluster.GetProjectID(ctx, tx.Tx(), api.ProjectDefaultName)
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"restricted": "true", "restricted.networks.zones": "given.example.net"})
	})
	require.NoError(t, err)

	n.config = map[string]string{"dns.zone.forward": "old.example.net"}

	const refused = "not allowed in project"
	const created = db.NetworkState(1)
	for _, tc := range []struct {
		name       string
		status     string
		clientType request.ClientType
		pending    bool // Whether this member still creates its part.
		zone       string
		refused    bool
	}{
		{name: "existing", status: api.NetworkStatusCreated, zone: "old.example.net"},
		{name: "existing-other", status: api.NetworkStatusCreated, zone: "new.example.net", refused: true},
		{name: "existing-given", status: api.NetworkStatusCreated, zone: "given.example.net"},
		{name: "joiner", status: api.NetworkStatusCreated, clientType: request.ClientTypeJoiner, pending: true, zone: "old.example.net"},
		{name: "member-part", status: api.NetworkStatusCreated, pending: true, zone: "old.example.net", refused: true},
		{name: "new", status: api.NetworkStatusPending, zone: "old.example.net", refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n.status = tc.status
			n.nodes = map[int64]db.NetworkNode{c.GetNodeID(): {State: created}}
			if tc.pending {
				n.nodes = map[int64]db.NetworkNode{c.GetNodeID(): {}}
			}

			err := n.validateZoneNames(map[string]string{"dns.zone.forward": tc.zone}, tc.clientType)
			if tc.refused {
				require.ErrorContains(t, err, refused)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
