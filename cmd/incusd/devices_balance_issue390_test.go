package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/cgroup"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/resources"
)

// issue390CgroupWriter records writes without accessing container cgroups.
type issue390CgroupWriter struct {
	writes []string
}

// Get refuses unexpected cgroup reads.
func (w *issue390CgroupWriter) Get(controller string, key string) (string, error) {
	return "", fmt.Errorf("Unexpected cgroup read %s/%s", controller, key)
}

// Set records a cgroup write.
func (w *issue390CgroupWriter) Set(controller string, key string, value string) error {
	w.writes = append(w.writes, fmt.Sprintf("%s/%s=%s", controller, key, value))

	return nil
}

// issue390Instance supplies the methods used by deviceTaskBalance.
type issue390Instance struct {
	instance.Instance

	name    string
	config  map[string]string
	running bool
	writer  issue390CgroupWriter
}

// Name returns the container name.
func (i *issue390Instance) Name() string {
	return i.name
}

// Project returns the default project.
func (i *issue390Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// ExpandedConfig returns the simulated expanded configuration.
func (i *issue390Instance) ExpandedConfig() map[string]string {
	return i.config
}

// InitPID reports whether the fake container is running.
func (i *issue390Instance) InitPID() int {
	if !i.running {
		return 0
	}

	return 1
}

// CGroup returns a cgroup backed by the recording writer.
func (i *issue390Instance) CGroup() (*cgroup.CGroup, error) {
	return cgroup.New(&i.writer)
}

// issue390TestSuite exercises CPU balancing through the mock daemon.
type issue390TestSuite struct {
	daemonTestSuite
}

// TestIssue390Suite runs the CPU balancing regression tests.
func TestIssue390Suite(t *testing.T) {
	suite.Run(t, &issue390TestSuite{})
}

// TestBalanceSkipsContainerWithUnusableCPUSet checks that bad CPU limits do not stop other containers being pinned.
func (s *issue390TestSuite) TestBalanceSkipsContainerWithUnusableCPUSet() {
	if !cgroup.Supports(cgroup.CPUSet) {
		s.T().Skip("CPUSet controller unavailable")
	}

	topology, err := resources.GetCPU()
	s.Require().NoError(err, "Environment/setup: Failed to load CPU topology")

	cpuIDs := map[int64]struct{}{}
	var missingNode uint64
	for _, socket := range topology.Sockets {
		for _, core := range socket.Cores {
			for _, thread := range core.Threads {
				cpuIDs[thread.ID] = struct{}{}
				if thread.NUMANode >= missingNode {
					missingNode = thread.NUMANode + 1
				}
			}
		}
	}

	node := strconv.FormatUint(missingNode, 10)
	st := s.d.State()
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"issue390-bad", "issue390-healthy"} {
			_, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
				Project:      api.ProjectDefaultName,
				Name:         name,
				Node:         st.ServerName,
				Type:         instancetype.Container,
				Architecture: 1,
				CreationDate: time.Now(),
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	cases := []struct {
		name   string
		config map[string]string
	}{
		{
			name:   "missing_numa_node",
			config: map[string]string{"limits.cpu.nodes": node},
		},
		{
			name:   "profile_cpu_topology",
			config: map[string]string{"limits.cpu": "sockets=1,cores=2,threads=1"},
		},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			bad := &issue390Instance{
				name:   "issue390-bad",
				config: tc.config,
			}

			healthy := &issue390Instance{
				name: "issue390-healthy",
				config: map[string]string{
					"limits.cpu":       "1",
					"limits.cpu.nodes": node,
				},
				running: true,
			}

			// Return the bad fake first regardless of database iteration order.
			loads := 0
			load := instance.Load
			instance.Load = func(_ *state.State, _ db.InstanceArgs, _ api.Project) (instance.Instance, error) {
				ordinal := loads
				loads++
				switch ordinal {
				case 0:
					return bad, nil
				case 1:
					return healthy, nil
				default:
					return nil, fmt.Errorf("Unexpected instance load %d", ordinal)
				}
			}

			defer func() { instance.Load = load }()

			for _, running := range []bool{false, true} {
				phase := "Stopped-bad control (environment, or the healthy path)"
				if running {
					phase = "Running-bad regression"
				}

				bad.running = running
				bad.writer.writes = nil
				healthy.writer.writes = nil
				loads = 0

				deviceTaskBalance(st)

				s.Require().Equal(2, loads, "%s: Unexpected instance load count", phase)
				s.Require().Empty(bad.writer.writes, "%s: Bad container must remain unchanged", phase)
				s.Require().Len(healthy.writer.writes, 1, "%s: Healthy container must receive a cpuset write", phase)

				cpuText, ok := strings.CutPrefix(healthy.writer.writes[0], "cpuset/cpuset.cpus=")
				s.Require().True(ok, "%s: Unexpected cgroup write %q", phase, healthy.writer.writes[0])
				cpuID, err := strconv.ParseInt(cpuText, 10, 64)
				s.Require().NoError(err, "%s: Expected one CPU ID", phase)
				s.Require().Contains(cpuIDs, cpuID, "%s: CPU ID missing from host topology", phase)
			}
		})
	}
}
