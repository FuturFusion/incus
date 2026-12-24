package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/warningtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
)

// issue37Suite checks the live migration markers a crash leaves on this member, on the mock daemon.
type issue37Suite struct {
	daemonTestSuite
}

// TestIssue37Instances runs the suite.
func TestIssue37Instances(t *testing.T) {
	suite.Run(t, &issue37Suite{})
}

// issue37Create creates a stopped VM.
func (s *issue37Suite) issue37Create(name string) instance.Instance {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}
	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.VM, Name: name}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)
	return inst
}

// issue37Seed writes a marker of an attempt on the instance's root disk and returns its path.
func (s *issue37Suite) issue37Seed(inst instance.Instance, attempt string, suffix string) string {
	dir := filepath.Join(os.Getenv("INCUS_DIR"), "virtual-machines-migration", inst.Name())
	s.Require().NoError(os.MkdirAll(dir, 0o700))
	data, err := json.Marshal(map[string]any{
		"version": 1, "attempt": attempt, "project": inst.Project().Name, "instance": inst.Name(),
		"instance_id": inst.ID(), "instance_uuid": inst.LocalConfig()["volatile.uuid"],
		"member": s.d.State().ServerName, "started": "2026-01-02T03:04:05Z", "disks": []string{"root"},
	})
	s.Require().NoError(err)
	path := filepath.Join(dir, attempt+suffix)
	s.Require().NoError(os.WriteFile(path, data, 0o600))
	return path
}

// issue37Warnings returns this member's interrupted storage live migration warnings.
func (s *issue37Suite) issue37Warnings() []dbCluster.Warning {
	var rows []dbCluster.Warning
	err := s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		code := warningtype.Type(28)
		node := s.d.State().ServerName
		var err error
		rows, err = dbCluster.GetWarnings(ctx, tx.Tx(), dbCluster.WarningFilter{Node: &node, TypeCode: &code})
		return err
	})
	s.Require().NoError(err)
	return rows
}

// TestStoppedSweep checks that the daemon start publishes the attempt of a stopped VM once, also when run again.
func (s *issue37Suite) TestStoppedSweep() {
	inst := s.issue37Create("issue37-stopped")
	path := s.issue37Seed(inst, "11111111-1111-4111-8111-111111111111", ".json")
	instancesStart(s.d.State(), nil)
	rows := s.issue37Warnings()
	s.Require().Len(rows, 1)
	s.Equal(dbCluster.TypeInstance, rows[0].EntityTypeCode)
	s.Equal(inst.ID(), rows[0].EntityID)
	s.Equal(inst.Project().Name, rows[0].Project)
	s.Equal(s.d.State().ServerName, rows[0].Node)
	s.Equal(warningtype.SeverityHigh, rows[0].TypeCode.Severity())
	s.NoFileExists(path)
	s.NoDirExists(filepath.Dir(path))
	instancesStart(s.d.State(), nil)
	s.Equal(rows, s.issue37Warnings())
}

// TestOrphanSweep checks the warning of an attempt whose instance record went away while this member was down.
func (s *issue37Suite) TestOrphanSweep() {
	inst := s.issue37Create("issue37-orphan")
	attempt := "22222222-2222-4222-8222-222222222222"
	path := s.issue37Seed(inst, attempt, ".json")
	err := s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.DeleteInstance(ctx, inst.Project().Name, inst.Name())
	})
	s.Require().NoError(err)
	instancesStart(s.d.State(), nil)
	rows := s.issue37Warnings()
	s.Require().Len(rows, 1)
	s.Equal(-1, rows[0].EntityTypeCode)
	s.Equal(inst.ID(), rows[0].EntityID)
	s.Empty(rows[0].Project)
	s.Equal(s.d.State().ServerName, rows[0].Node)
	s.Contains(rows[0].LastMessage, inst.Name())
	s.Contains(rows[0].LastMessage, attempt)
	s.Contains(rows[0].LastMessage, inst.LocalConfig()["volatile.uuid"])
	s.NoDirExists(filepath.Dir(path))
	err = s.d.db.Cluster.Transaction(context.Background(), func(_ context.Context, tx *db.ClusterTx) error {
		return tx.UpdateWarningStatus(rows[0].UUID, warningtype.StatusAcknowledged)
	})
	s.Require().NoError(err)
	acknowledged := s.issue37Warnings()
	s.issue37Seed(inst, attempt, ".json")
	instancesStart(s.d.State(), nil)
	s.Equal(acknowledged, s.issue37Warnings())
	s.NoDirExists(filepath.Dir(path))
}

// TestLiveSweepKeepsLiveAndPublishesLost checks that a running QEMU keeps its live marker while an earlier loss is published.
func (s *issue37Suite) TestLiveSweepKeepsLiveAndPublishesLost() {
	inst := s.issue37Create("issue37-live")
	instanceUUID := inst.LocalConfig()["volatile.uuid"]
	s.Require().NotEmpty(instanceUUID)

	// Only a process whose binary is a QEMU counts.
	shell, err := exec.LookPath("sh")
	s.Require().NoError(err)
	binary, err := os.ReadFile(shell)
	s.Require().NoError(err)
	qemuPath := filepath.Join(s.T().TempDir(), "qemu-system-issue37")
	s.Require().NoError(os.WriteFile(qemuPath, binary, 0o755))
	cmd := exec.Command(qemuPath, "-c", "read unused", "sh", "-uuid", instanceUUID)
	input, err := cmd.StdinPipe()
	s.Require().NoError(err)
	err = cmd.Start()
	if err != nil {
		_ = input.Close()
		s.Require().NoError(err)
	}

	s.T().Cleanup(func() {
		_ = input.Close()
		_ = cmd.Wait()
	})
	s.Require().Eventually(func() bool {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", cmd.Process.Pid))
		return err == nil && bytes.Contains(data, []byte("qemu-system-issue37")) && bytes.Contains(data, []byte(instanceUUID))
	}, 5*time.Second, time.Millisecond)
	live := s.issue37Seed(inst, "33333333-3333-4333-8333-333333333333", ".json")
	lost := s.issue37Seed(inst, "44444444-4444-4444-8444-444444444444", ".lost")
	instancesStart(s.d.State(), nil)
	s.FileExists(live)
	s.NoFileExists(lost)
	s.DirExists(filepath.Dir(live))
	rows := s.issue37Warnings()
	s.Require().Len(rows, 1)
	s.Contains(rows[0].LastMessage, "44444444-4444-4444-8444-444444444444")
	s.NotContains(rows[0].LastMessage, "33333333-3333-4333-8333-333333333333")
}

// TestRenameCarriesMarkers checks that the markers follow a renamed instance.
func (s *issue37Suite) TestRenameCarriesMarkers() {
	inst := s.issue37Create("issue37-before")
	path := s.issue37Seed(inst, "55555555-5555-4555-8555-555555555555", ".lost")
	before, err := os.ReadFile(path)
	s.Require().NoError(err)
	s.Require().NoError(inst.Rename("issue37-after", false))
	moved := filepath.Join(os.Getenv("INCUS_DIR"), "virtual-machines-migration", "issue37-after", filepath.Base(path))
	after, err := os.ReadFile(moved)
	s.Require().NoError(err)
	s.Equal(before, after)
	s.NoDirExists(filepath.Dir(path))
}

// TestDeleteRemovesMarkers checks that the markers go with a deleted instance.
func (s *issue37Suite) TestDeleteRemovesMarkers() {
	inst := s.issue37Create("issue37-delete")
	path := s.issue37Seed(inst, "66666666-6666-4666-8666-666666666666", ".lost")
	s.Require().NoError(inst.Delete(true, false))
	s.NoDirExists(filepath.Dir(path))
}
