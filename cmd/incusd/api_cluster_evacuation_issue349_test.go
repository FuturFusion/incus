package main

import (
	"context"
	"maps"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/api"
)

// issue349DelayProbe counts the configuration reads of one instance once its evacuation outcome is known.
type issue349DelayProbe struct {
	mu    sync.Mutex
	armed bool
	pools int
	reads int
}

// arm starts counting, from the point where only the boot delay still reads the configuration.
func (p *issue349DelayProbe) arm() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.armed = true
}

// counts returns the pool lookups and the configuration reads made once armed.
func (p *issue349DelayProbe) counts() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.pools, p.reads
}

// issue349ProbeInstance reports no boot delay once its probe is armed, and arms it on a storage pool lookup.
type issue349ProbeInstance struct {
	instance.Instance

	probe *issue349DelayProbe
}

// ExpandedConfig counts the reads made once armed and leaves the delay out of them.
func (i *issue349ProbeInstance) ExpandedConfig() map[string]string {
	config := i.Instance.ExpandedConfig()

	i.probe.mu.Lock()
	defer i.probe.mu.Unlock()

	if !i.probe.armed {
		return config
	}

	i.probe.reads++
	config = maps.Clone(config)
	config["boot.autostart.delay"] = "0"

	return config
}

// StoragePool arms the probe, as healing decides with it whether it skips the instance.
func (i *issue349ProbeInstance) StoragePool() (string, error) {
	pool, err := i.Instance.StoragePool()

	i.probe.mu.Lock()
	defer i.probe.mu.Unlock()

	i.probe.pools++
	i.probe.armed = true

	return pool, err
}

// issue349EvacuationFixture returns a state whose local member is evacuating, with member "B" as the only target if asked, and running instances "a" and "b" in start order.
func issue349EvacuationFixture(t *testing.T, withTarget bool) (*state.State, map[string]*evacuationBackupTestInstance) {
	t.Helper()

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)

	// Both are in the sequential start order, "a" first with a delay that outlasts any test.
	byName := map[string]*evacuationBackupTestInstance{
		"a": {name: "a", action: "migrate", running: true, config: map[string]string{"boot.autostart.priority": "10", "boot.autostart.delay": "3600"}},
		"b": {name: "b", action: "migrate", running: true, config: map[string]string{"boot.autostart.priority": "5"}},
	}

	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		s.GlobalConfig, err = clusterConfig.Load(ctx, tx)
		if err != nil {
			return err
		}

		err = tx.UpdateNodeStatus(1, db.ClusterMemberStateEvacuating)
		if err != nil {
			return err
		}

		if withTarget {
			_, err = tx.CreateNode("B", "10.0.0.2:8443")
			if err != nil {
				return err
			}

			err = tx.SetNodeHeartbeat("10.0.0.2:8443", time.Now())
			if err != nil {
				return err
			}
		}

		for name := range byName {
			_, err = dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{Project: api.ProjectDefaultName, Name: name, Node: "none", Type: instancetype.Container, Architecture: 1, CreationDate: time.Now()})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	// The evacuation loads an instance again before it moves it.
	for name, inst := range byName {
		t.Cleanup(liveMoveWrapLoad(name, func(_ instance.Instance) instance.Instance { return inst }))
	}

	return s, byName
}

// TestEvacuationDelaysOnlyStartedInstances checks that an evacuation without a target doesn't wait the boot delay of an instance it stopped in place.
func TestEvacuationDelaysOnlyStartedInstances(t *testing.T) {
	// The source is the only member and is being evacuated, so no target is left.
	s, byName := issue349EvacuationFixture(t, false)
	a, b := byName["a"], byName["b"]

	opts := evacuateOpts{
		s:             s,
		srcMemberName: "none",
		stopInstance: func(_ *state.State, inst instance.Instance, _ string) error {
			current := byName[inst.Name()]
			current.stops++
			current.running = false
			return nil
		},
		op: &operations.Operation{},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	err := evacuateProjectInstances(ctx, newInstanceLimiter(2), []instance.Instance{a, b}, opts)
	require.NoError(t, err)

	for _, inst := range []*evacuationBackupTestInstance{a, b} {
		assert.Equal(t, 1, inst.stops, inst.name)
		assert.Zero(t, inst.moves, inst.name)
		assert.False(t, inst.running, inst.name)
	}
}

// TestHealDelaysOnlyStartedInstances checks that healing doesn't wait the boot delay of an instance it leaves where it is.
func (s *instanceMoveTestSuite) TestHealDelaysOnlyStartedInstances() {
	st := s.d.State()
	ctx := context.Background()

	// In start order: one without a storage pool, one on the local pool, and a last one that never delays.
	configs := map[string]map[string]string{
		"a-missing": {"boot.autostart.priority": "3", "boot.autostart.delay": "1"},
		"b-local":   {"boot.autostart.priority": "2", "boot.autostart.delay": "1"},
		"c-last":    {"boot.autostart.priority": "1"},
	}

	for name := range configs {
		s.createDependentInstance(name, daemonTestSuiteDefaultStoragePool, nil)
	}

	// Member "A" has no port, so it isn't pinged and counts as dead.
	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		local, err := tx.GetNodeByName(ctx, st.ServerName)
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat(local.Address, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.CreateNode("A", "192.0.2.1")
		if err != nil {
			return err
		}

		err = tx.SetNodeHeartbeat("192.0.2.1", time.Now().Add(-time.Hour))
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for name, config := range configs {
			id, err := tx.GetInstanceID(ctx, api.ProjectDefaultName, name)
			if err != nil {
				return err
			}

			config["boot.autostart"] = "true"
			config["cluster.evacuate"] = "migrate"
			err = tx.UpdateInstanceConfig(id, config)
			if err != nil {
				return err
			}

			err = tx.UpdateInstanceNode(ctx, api.ProjectDefaultName, name, name, "A", poolID, db.StoragePoolVolumeTypeContainer)
			if err != nil {
				return err
			}
		}

		// Without its volume the instance has no storage pool.
		_, err = tx.Tx().ExecContext(ctx, "DELETE FROM storage_volumes WHERE name = 'a-missing'")

		return err
	})
	s.Req.NoError(err)

	// Check that the two instances reach the two ways healing skips an instance.
	missing, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "a-missing")
	s.Req.NoError(err)
	_, err = missing.StoragePool()
	s.Req.True(api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)

	local, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "b-local")
	s.Req.NoError(err)
	poolName, err := local.StoragePool()
	s.Req.NoError(err)
	pool, err := storagePools.LoadByName(st, poolName)
	s.Req.NoError(err)
	s.Req.False(pool.Driver().Info().Remote)

	probes := map[string]*issue349DelayProbe{}
	for name := range configs {
		probes[name] = &issue349DelayProbe{}
	}

	load := instance.Load
	instance.Load = func(loadState *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
		inst, err := load(loadState, args, p)
		if err != nil {
			return nil, err
		}

		probe, ok := probes[args.Name]
		if !ok {
			return inst, nil
		}

		return &issue349ProbeInstance{Instance: inst, probe: probe}, nil
	}

	defer func() { instance.Load = load }()

	err = healClusterMember(s.d, &operations.Operation{}, "A", time.Second)
	s.Req.NoError(err)

	for name, probe := range probes {
		pools, reads := probe.counts()
		s.Equal(1, pools, name)
		s.Zero(reads, "Boot delay waited after %q, which healing left in place", name)
	}

	instance.Load = load
	for name := range configs {
		inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
		s.Req.NoError(err)
		s.Equal("A", inst.Location(), name)
	}

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		member, err := tx.GetNodeByName(ctx, "A")
		if err != nil {
			return err
		}

		s.Equal(db.ClusterMemberStateEvacuated, member.State)

		return nil
	})
	s.Req.NoError(err)
}
