package cluster

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// eventListenerWaitTimeout bounds every EventListenerWait call of these tests.
const eventListenerWaitTimeout = 200 * time.Millisecond

// Addresses of the members in the event-hub tests.
const (
	testHub1Address   = "192.0.2.1:8443"
	testHub2Address   = "192.0.2.2:8443"
	testHub3Address   = "192.0.2.3:8443"
	testNonHubAddress = "192.0.2.4:8443"
)

// Errors of EventListenerWait: a wait that ran into its deadline, and an unavailable target.
const (
	testMissingEventConnection = "Missing event connection with target cluster member"
	testTargetUnavailable      = "Target cluster member is unavailable"
)

// isolateEventListeners gives the test empty event listener state and restores the previous state afterwards.
func isolateEventListeners(t *testing.T) {
	t.Helper()

	listenersLock.Lock()
	defer listenersLock.Unlock()

	oldEventMode := eventMode
	oldEventHubAddresses := eventHubAddresses
	oldListeners := listeners
	oldListenersUnavailable := listenersUnavailable
	oldListenersNotify := listenersNotify

	eventMode = EventModeFullMesh
	eventHubAddresses = nil
	listeners = map[string]*eventListenerClient{}
	listenersUnavailable = map[string]bool{}
	listenersNotify = map[chan struct{}][]string{}

	t.Cleanup(func() {
		listenersLock.Lock()
		defer listenersLock.Unlock()

		eventMode = oldEventMode
		eventHubAddresses = oldEventHubAddresses
		listeners = oldListeners
		listenersUnavailable = oldListenersUnavailable
		listenersNotify = oldListenersNotify
	})
}

// setEventHubState sets the event mode, the other event hub addresses and the given unavailable flags.
func setEventHubState(mode EventMode, peers []string, unavailable map[string]bool) {
	listenersLock.Lock()
	defer listenersLock.Unlock()

	eventMode = mode
	eventHubAddresses = peers
	for address, isUnavailable := range unavailable {
		listenersUnavailable[address] = isUnavailable
	}
}

// waitForEventListener runs EventListenerWait for the address with a short deadline. It returns whether the
// deadline had expired when the wait returned, and the error of the wait. Only a wait that blocked can have run into
// the deadline; an immediate return is told apart by its result alone, as the test may be descheduled after it.
func waitForEventListener(t *testing.T, address string) (bool, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), eventListenerWaitTimeout)
	defer cancel()

	err := EventListenerWait(ctx, address)
	expired := errors.Is(ctx.Err(), context.DeadlineExceeded)

	listenersLock.Lock()
	notifiers := len(listenersNotify)
	listenersLock.Unlock()

	assert.Zero(t, notifiers, "Event listener notification left behind")

	return expired, err
}

// testHeartbeatMember returns a heartbeat member, with the event-hub role if hub is true.
func testHeartbeatMember(id int64, name string, address string, online bool, hub bool) cowsqldb.HeartbeatMember {
	member := cowsqldb.HeartbeatMember{ID: id, Name: name, Address: address, Online: online}
	if hub {
		member.Roles = []string{string(db.ClusterRoleEventHub)}
	}

	return member
}

// TestHubAddressesLocalMemberByName checks that the local member is found by its name, so a member with the
// event-hub role is a hub server whatever its listener address, and that only the other hubs are returned.
func TestHubAddressesLocalMemberByName(t *testing.T) {
	twoHubs := map[int64]cowsqldb.HeartbeatMember{
		1: testHeartbeatMember(1, "h1", testHub1Address, true, true),
		2: testHeartbeatMember(2, "h2", testHub2Address, true, true),
		3: testHeartbeatMember(3, "n1", testNonHubAddress, true, false),
	}

	oneHub := map[int64]cowsqldb.HeartbeatMember{
		1: testHeartbeatMember(1, "h1", testHub1Address, true, true),
		3: testHeartbeatMember(3, "n1", testNonHubAddress, true, false),
	}

	tests := []struct {
		name      string
		localName string
		members   map[int64]cowsqldb.HeartbeatMember
		wantMode  EventMode
		wantPeers []string // Not checked when nil (full-mesh mode does not use the list).
	}{
		{name: "hub member", localName: "h1", members: twoHubs, wantMode: EventModeHubServer, wantPeers: []string{testHub2Address}},
		{name: "non-hub member", localName: "n1", members: twoHubs, wantMode: EventModeHubClient, wantPeers: []string{testHub1Address, testHub2Address}},
		{name: "single hub", localName: "h1", members: oneHub, wantMode: EventModeFullMesh},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			peers, mode := hubAddresses(tt.localName, tt.members)
			assert.Equal(t, tt.wantMode, mode)

			if tt.wantPeers != nil {
				slices.Sort(peers)
				assert.Equal(t, tt.wantPeers, peers)
			}
		})
	}
}

// TestEventsUpdateListenersSurvivingHub checks the HypervisorOS shape end to end: the network listener address of
// the local hub differs from its member address (a wildcard core.https_address), the other hub is offline, and a
// request to a non-hub member must not wait for an event connection that a hub never opens.
func TestEventsUpdateListenersSurvivingHub(t *testing.T) {
	isolateEventListeners(t)

	// A stale unavailable flag of the online non-hub member is cleared by the refresh.
	setEventHubState(EventModeFullMesh, nil, map[string]bool{testNonHubAddress: true})

	s := &state.State{ServerName: "h1", Endpoints: &endpoints.Endpoints{}}
	members := map[int64]cowsqldb.HeartbeatMember{
		1: testHeartbeatMember(1, "h1", testHub1Address, true, true),
		2: testHeartbeatMember(2, "h2", testHub2Address, false, true),
		3: testHeartbeatMember(3, "n1", testNonHubAddress, true, false),
	}

	EventsUpdateListeners(s, members, func(api.Event, events.EventSource) {})

	_, err := waitForEventListener(t, testNonHubAddress)

	assert.Equal(t, EventModeHubServer, ServerEventMode())

	listenersLock.Lock()
	peers := slices.Clone(eventHubAddresses)
	otherHubUnavailable := listenersUnavailable[testHub2Address]
	_, nonHubFlagged := listenersUnavailable[testNonHubAddress]
	listenerCount := len(listeners)
	listenersLock.Unlock()

	assert.Equal(t, []string{testHub2Address}, peers)
	assert.True(t, otherHubUnavailable)
	assert.False(t, nonHubFlagged)
	assert.Zero(t, listenerCount)

	require.NoError(t, err)
}

// TestEventListenerWaitSurvivingHub checks that a hub server whose other hubs are all unavailable does not wait for
// an event connection to a non-hub member.
func TestEventListenerWaitSurvivingHub(t *testing.T) {
	isolateEventListeners(t)

	members := map[int64]cowsqldb.HeartbeatMember{
		1: testHeartbeatMember(1, "h1", testHub1Address, true, true),
		2: testHeartbeatMember(2, "h2", testHub2Address, false, true),
		3: testHeartbeatMember(3, "h3", testHub3Address, false, true),
		4: testHeartbeatMember(4, "n1", testNonHubAddress, true, false),
	}

	peers, mode := hubAddresses("h1", members)
	setEventHubState(mode, peers, map[string]bool{testHub2Address: true, testHub3Address: true})

	_, err := waitForEventListener(t, testNonHubAddress)

	assert.Equal(t, EventModeHubServer, mode)

	sortedPeers := slices.Clone(peers)
	slices.Sort(sortedPeers)
	assert.Equal(t, []string{testHub2Address, testHub3Address}, sortedPeers)

	require.NoError(t, err)
}

// TestEventListenerWaitKeepsWaiting checks that the wait is only skipped for a hub server whose other hubs are all
// unavailable, and that an unavailable target still fails at once.
func TestEventListenerWaitKeepsWaiting(t *testing.T) {
	tests := []struct {
		name        string
		mode        EventMode
		peers       []string
		unavailable map[string]bool
		target      string
		wantErr     string
		wantExpired bool
	}{
		{
			name:        "full mesh",
			mode:        EventModeFullMesh,
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
		{
			name:        "hub client with all hubs unavailable",
			mode:        EventModeHubClient,
			peers:       []string{testHub1Address, testHub2Address},
			unavailable: map[string]bool{testHub1Address: true, testHub2Address: true},
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
		{
			name:        "hub server with another hub available",
			mode:        EventModeHubServer,
			peers:       []string{testHub2Address},
			unavailable: map[string]bool{testHub2Address: false},
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
		{
			name:        "hub server with another hub of unknown state",
			mode:        EventModeHubServer,
			peers:       []string{testHub2Address},
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
		{
			name:        "hub server with one of two other hubs available",
			mode:        EventModeHubServer,
			peers:       []string{testHub2Address, testHub3Address},
			unavailable: map[string]bool{testHub2Address: true, testHub3Address: false},
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
		{
			name:        "hub server with one of two other hubs available, reversed order",
			mode:        EventModeHubServer,
			peers:       []string{testHub3Address, testHub2Address},
			unavailable: map[string]bool{testHub2Address: true, testHub3Address: false},
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
		{
			name:        "hub server with one of two other hubs of unknown state",
			mode:        EventModeHubServer,
			peers:       []string{testHub2Address, testHub3Address},
			unavailable: map[string]bool{testHub2Address: true},
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
		{
			name:        "hub server with an unavailable target",
			mode:        EventModeHubServer,
			peers:       []string{testHub2Address},
			unavailable: map[string]bool{testHub2Address: true, testNonHubAddress: true},
			target:      testNonHubAddress,
			wantErr:     testTargetUnavailable,
		},
		{
			name:        "hub server with the unavailable other hub as target",
			mode:        EventModeHubServer,
			peers:       []string{testHub2Address},
			unavailable: map[string]bool{testHub2Address: true},
			target:      testHub2Address,
			wantErr:     testTargetUnavailable,
		},
		{
			name:        "hub server without other hubs",
			mode:        EventModeHubServer,
			target:      testNonHubAddress,
			wantErr:     testMissingEventConnection,
			wantExpired: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isolateEventListeners(t)
			setEventHubState(tt.mode, tt.peers, tt.unavailable)

			expired, err := waitForEventListener(t, tt.target)
			require.EqualError(t, err, tt.wantErr)

			if tt.wantExpired {
				assert.True(t, expired)
			}
		})
	}
}
