package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/warningtype"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/osarch"
)

// Fixed identities keep the expected warning messages exact.
const (
	issue37AttemptA = "11111111-1111-4111-8111-111111111111"
	issue37AttemptB = "22222222-2222-4222-8222-222222222222"
	issue37UUID     = "33333333-3333-4333-8333-333333333333"
)

// issue37Record mirrors the JSON of a live migration marker.
type issue37Record struct {
	Version      int       `json:"version"`
	Attempt      string    `json:"attempt"`
	Project      string    `json:"project"`
	Instance     string    `json:"instance"`
	InstanceID   int       `json:"instance_id"`
	InstanceUUID string    `json:"instance_uuid"`
	Member       string    `json:"member"`
	Started      time.Time `json:"started"`
	Disks        []string  `json:"disks"`
}

// issue37Dir returns the folder of an instance's live migration markers.
func issue37Dir(name string) string {
	return filepath.Join(os.Getenv("INCUS_DIR"), "virtual-machines-migration", name)
}

// issue37Seed writes a marker of an attempt on the data and root disks and returns its path.
func issue37Seed(t *testing.T, d *qemu, attempt string, suffix string) string {
	t.Helper()
	dir := issue37Dir(d.Name())
	require.NoError(t, os.MkdirAll(dir, 0o700))
	record := issue37Record{
		Version: 1, Attempt: attempt, Project: d.Project().Name, Instance: d.Name(),
		InstanceID: d.ID(), InstanceUUID: issue37UUID, Member: "none",
		Started: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Disks: []string{"data", "root"},
	}

	data, err := json.Marshal(record)
	require.NoError(t, err)
	path := filepath.Join(dir, attempt+suffix)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}

// issue37Warnings returns this member's interrupted storage live migration warnings.
func issue37Warnings(t *testing.T, s *state.State) []dbCluster.Warning {
	t.Helper()
	var rows []dbCluster.Warning
	err := s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		code := warningtype.Type(28)
		var err error
		rows, err = dbCluster.GetWarnings(ctx, tx.Tx(), dbCluster.WarningFilter{Node: &s.ServerName, TypeCode: &code})
		return err
	})
	require.NoError(t, err)
	return rows
}

// issue37Acknowledge acknowledges a warning as an operator does.
func issue37Acknowledge(t *testing.T, s *state.State, id string) {
	t.Helper()
	err := s.DB.Cluster.Transaction(context.Background(), func(_ context.Context, tx *db.ClusterTx) error {
		return tx.UpdateWarningStatus(id, warningtype.StatusAcknowledged)
	})
	require.NoError(t, err)
}

// issue37AttachDB gives a fixture VM a database with its instance record, as this member's server.
func issue37AttachDB(t *testing.T, d *qemu) {
	t.Helper()
	cluster, cleanup := db.NewTestCluster(t)
	t.Cleanup(cleanup)
	d.state.DB = &db.DB{Cluster: cluster}
	d.state.ServerName = "none"
	err := cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateInstance(ctx, tx.Tx(), dbCluster.Instance{
			Project: d.Project().Name, Name: d.Name(), Node: "none", Type: instancetype.VM,
			Architecture: osarch.ARCH_64BIT_INTEL_X86, CreationDate: time.Now(),
		})
		d.id = int(id)
		return err
	})
	require.NoError(t, err)
}

// issue37Observation is what a send showed when QEMU received a command.
type issue37Observation struct {
	command string
	paths   []string
	data    []byte
	err     error
}

// TestIssue37Send checks the marker a storage live migration writes before its first temporary snapshot and removes once merged.
func TestIssue37Send(t *testing.T) {
	for _, mode := range []string{"handover", "failure-merged", "failure-retained", "switchover-retained", "failure-removal"} {
		t.Run(mode, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model := newBug109Fixture(t)
			d.state.ServerName = "none"
			d.localConfig["volatile.uuid"] = issue37UUID
			reachSwitchover := mode == "handover" || mode == "switchover-retained"
			retained := mode == "failure-retained" || mode == "switchover-retained"
			if reachSwitchover {
				d.ephemeral = true
				called, err := bug109Prime(t, d, `{"Live":true,"Move":true}`)
				require.True(t, called)
				require.ErrorIs(t, err, errBug109Primed)
			}

			observed := make(chan issue37Observation, 4)
			model.mu.Lock()
			if retained {
				model.fail["block-commit"] = errors.New("Issue 37 commit failure")
			}

			if mode == "failure-removal" {
				model.fail["blockdev-del"] = errors.New("Issue 37 removal failure")
			}

			model.beforeReply = func(command bug107Command) bool {
				observation := issue37Observation{command: command.Execute}
				switch command.Execute {
				case "blockdev-snapshot":
					observation.paths, observation.err = filepath.Glob(filepath.Join(issue37Dir(d.Name()), "*.json"))
					if observation.err == nil && len(observation.paths) == 1 {
						observation.data, observation.err = os.ReadFile(observation.paths[0])
					}

				case "migrate-continue":
					_, observation.err = os.Stat(issue37Dir(d.Name()))

				default:
					return true
				}

				observed <- observation
				return true
			}

			model.mu.Unlock()
			source, target := net.Pipe()
			t.Cleanup(func() {
				_ = source.Close()
				_ = target.Close()
			})
			require.NoError(t, target.SetWriteDeadline(time.Now().Add(10*time.Second)))
			go func() { _, _ = target.Write([]byte("NBDMAGIC")) }()

			pool := &bug107Pool{check: func() error {
				if !reachSwitchover {
					return errors.New("Issue 37 transfer failure")
				}

				return nil
			}}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			committed := false
			sendErr := bug109Run(t, d, model, func() error {
				return d.migrateSendLive(ctx, pool, "", "", 64*1024*1024, source, nil, bug109Discard{}, nil, &localMigration.VolumeSourceArgs{}, false, &committed)
			})

			var activation issue37Observation
			select {
			case activation = <-observed:
			default:
				t.Fatal("The send did not activate an overlay")
			}

			require.Equal(t, "blockdev-snapshot", activation.command)
			require.NoError(t, activation.err)
			require.Len(t, activation.paths, 1, "A marker must exist at the first activation")
			var record issue37Record
			require.NoError(t, json.Unmarshal(activation.data, &record))
			require.Equal(t, 1, record.Version)
			_, err := uuid.Parse(record.Attempt)
			require.NoError(t, err)
			require.Equal(t, record.Attempt+".json", filepath.Base(activation.paths[0]))
			require.Equal(t, d.Project().Name, record.Project)
			require.Equal(t, d.Name(), record.Instance)
			require.Equal(t, d.ID(), record.InstanceID)
			require.Equal(t, issue37UUID, record.InstanceUUID)
			require.Equal(t, "none", record.Member)
			require.False(t, record.Started.IsZero())
			require.Equal(t, []string{"root"}, record.Disks)
			if retained {
				require.FileExists(t, activation.paths[0])
			} else {
				require.NoDirExists(t, issue37Dir(d.Name()))
			}

			if mode == "handover" {
				select {
				case continued := <-observed:
					require.Equal(t, "migrate-continue", continued.command)
					require.ErrorIs(t, continued.err, os.ErrNotExist)

				default:
					t.Fatal("The send did not reach migrate-continue")
				}

				require.NoError(t, sendErr)
				require.True(t, committed)
				return
			}

			require.False(t, committed)
			root := d.blockNodeName("root")
			overlay := ephemeralSnapshotName(root)
			model.mu.Lock()
			top := model.devices["root"]
			model.mu.Unlock()

			if retained {
				require.Equal(t, overlay, top)
			} else {
				require.Equal(t, root, top)
			}

			if mode == "switchover-retained" {
				select {
				case next := <-observed:
					t.Fatalf("Unexpected %s after failed root transfer", next.command)
				default:
				}

				require.ErrorContains(t, sendErr, "Failed transferring root snapshot disk")
			} else {
				require.ErrorContains(t, sendErr, "Issue 37 transfer failure")
			}

			const (
				runningWarning = "The source instance may still be running"
				crashWarning   = "a QEMU crash can lose the unmerged writes"
			)

			if retained {
				require.ErrorContains(t, sendErr, fmt.Sprintf("Failed merging temporary storage snapshot %q", overlay))
				require.ErrorContains(t, sendErr, "Issue 37 commit failure")
				require.ErrorContains(t, sendErr, fmt.Sprintf("Guest writes remain in temporary migration snapshot %q of disk %q", overlay, root))
				require.ErrorContains(t, sendErr, runningWarning)
				require.ErrorContains(t, sendErr, crashWarning)
				return
			}

			require.NotContains(t, sendErr.Error(), "Guest writes remain")
			require.NotContains(t, sendErr.Error(), runningWarning)
			require.NotContains(t, sendErr.Error(), crashWarning)
			if mode == "failure-removal" {
				require.ErrorContains(t, sendErr, fmt.Sprintf("Temporary storage snapshot %q was merged, but its block device could not be removed", overlay))
				require.ErrorContains(t, sendErr, "Issue 37 removal failure")
			}
		})
	}
}

// TestIssue37AbortKeepsItsReport checks that a send its snapshots aborted keeps the paused guest's report, not the rollback advisory.
func TestIssue37AbortKeepsItsReport(t *testing.T) {
	run := issue460Send(t, issue460Options{
		setup: func(_ *qemu, model *bug107Monitor) {
			model.fail = map[string]error{"block-commit": errors.New("Issue 37 commit failure")}
		},
		events: []map[string]any{issue460Quota},
	})
	require.ErrorContains(t, run.err, "stays paused")
	require.ErrorContains(t, run.err, "Issue 37 commit failure")
	require.NotContains(t, run.err.Error(), "Guest writes remain in temporary migration snapshot")
	require.NotContains(t, run.err.Error(), "The source instance may still be running")
}

// TestIssue37RefusesUnwritableMarker checks that a migration whose marker can't be written is refused before any snapshot.
func TestIssue37RefusesUnwritableMarker(t *testing.T) {
	run := issue460Send(t, issue460Options{setup: func(_ *qemu, _ *bug107Monitor) {
		path := filepath.Join(os.Getenv("INCUS_DIR"), "virtual-machines-migration")
		require.NoError(t, os.WriteFile(path, []byte("blocked"), 0o600))
	}})
	require.ErrorContains(t, run.err, "Live migration refused")
	require.NotContains(t, run.commands, "blockdev-snapshot")
}

// TestIssue37StopLossIdentity checks the warning a stop hook publishes for a gone QEMU, and its identity across retries and incidents.
func TestIssue37StopLossIdentity(t *testing.T) {
	inst, s := issue114Instance(t, "qemu", "issue37-loss", false, nil)
	d, ok := inst.(*qemu)
	require.True(t, ok)
	s.ServerName = "none"
	path := issue37Seed(t, d, issue37AttemptA, ".json")
	issue114StartStopHook(t, inst)()
	rows := issue37Warnings(t, s)
	require.Len(t, rows, 1)
	first := rows[0]
	require.Equal(t, warningtype.Type(28), first.TypeCode)
	require.Equal(t, warningtype.SeverityHigh, first.TypeCode.Severity())
	require.True(t, first.TypeCode.SurvivesRestart())
	require.Equal(t, "Interrupted storage live migration", warningtype.TypeNames[first.TypeCode])
	require.Equal(t, "none", first.Node)
	require.Equal(t, "default", first.Project)
	require.Equal(t, dbCluster.TypeInstance, first.EntityTypeCode)
	require.Equal(t, d.ID(), first.EntityID)
	for _, text := range []string{issue37AttemptA, issue37UUID, d.Name(), "data, root", "2026-01-02T03:04:05Z", "may be lost"} {
		require.Contains(t, first.LastMessage, text)
	}

	require.NoFileExists(t, path)
	require.NoDirExists(t, issue37Dir(d.Name()))
	issue37Acknowledge(t, s, first.UUID)
	acknowledged := issue37Warnings(t, s)
	issue37Seed(t, d, issue37AttemptA, ".json")
	issue114StartStopHook(t, inst)()
	require.Equal(t, acknowledged, issue37Warnings(t, s))
	require.NoDirExists(t, issue37Dir(d.Name()))
	issue37Seed(t, d, issue37AttemptB, ".json")
	issue114StartStopHook(t, inst)()
	rows = issue37Warnings(t, s)
	require.Len(t, rows, 1)
	require.Equal(t, first.UUID, rows[0].UUID)
	require.Equal(t, warningtype.StatusNew, rows[0].Status)
	require.Equal(t, first.Count+1, rows[0].Count)
	require.Contains(t, rows[0].LastMessage, issue37AttemptB)
	require.NoDirExists(t, issue37Dir(d.Name()))
}

// TestIssue37StopMergesLiveMarker checks that a stop merging back in a live QEMU retires its attempt, while an earlier loss is still published.
func TestIssue37StopMergesLiveMarker(t *testing.T) {
	for _, held := range []bool{true, false} {
		t.Run(fmt.Sprintf("held-%t", held), func(t *testing.T) {
			d, model := newIssue63Fixture(t, held)
			issue37AttachDB(t, d)
			issue37Seed(t, d, issue37AttemptA, ".json")
			issue37Seed(t, d, issue37AttemptB, ".lost")
			err := d.onStop("stop", qmp.EventVMShutdownReasonGuestShutdown)
			require.ErrorIs(t, err, errIssue63Reached)
			require.Equal(t, held, issue63Count(model, "block-commit") > 0)
			require.NoDirExists(t, issue37Dir(d.Name()))
			rows := issue37Warnings(t, d.state)
			require.Len(t, rows, 1)
			require.Contains(t, rows[0].LastMessage, issue37AttemptB)
			require.NotContains(t, rows[0].LastMessage, issue37AttemptA)

			// B was published once; A was retired without publication.
			require.Equal(t, 1, rows[0].Count)
		})
	}
}

// issue37Start starts the VM under its own start lock.
func issue37Start(t *testing.T, d *qemu) error {
	t.Helper()
	op, err := operationlock.Create(d.Project().Name, d.Name(), nil, operationlock.ActionStart, false, false)
	require.NoError(t, err)
	err = d.start(false, op, nil)
	op.Done(err)
	return err
}

// TestIssue37StartPublishesWithoutChangingFailure checks that a start publishes an earlier loss and is never changed by it.
func TestIssue37StartPublishesWithoutChangingFailure(t *testing.T) {
	for _, publicationFails := range []bool{false, true} {
		name := "published"
		if publicationFails {
			name = "publication-failed"
		}

		t.Run(name, func(t *testing.T) {
			inst, s := issue114Instance(t, "qemu", "issue37-start", false, nil)
			d, ok := inst.(*qemu)
			require.True(t, ok)
			s.ServerName = "none"
			logPath := filepath.Join(os.Getenv("INCUS_DIR"), "logs", d.Name(), "qemu.log")
			require.NoError(t, os.MkdirAll(logPath+".old", 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(logPath+".old", "keep"), nil, 0o600))
			require.NoError(t, os.WriteFile(logPath, nil, 0o600))
			before := issue37Start(t, d)
			require.ErrorContains(t, before, "rename")
			path := issue37Seed(t, d, issue37AttemptA, ".json")
			if publicationFails {
				s.ServerName = "issue37-missing-member"
			}

			after := issue37Start(t, d)
			require.EqualError(t, after, before.Error())
			require.NoFileExists(t, path)
			if publicationFails {
				require.FileExists(t, strings.TrimSuffix(path, ".json")+".lost")
				require.Empty(t, issue37Warnings(t, s))
				s.ServerName = "none"
				require.EqualError(t, issue37Start(t, d), before.Error())
			}

			require.Len(t, issue37Warnings(t, s), 1)
			require.NoDirExists(t, issue37Dir(d.Name()))
		})
	}
}

// TestIssue37RecoveryFailureThenLoss checks the notice of a failed recovery and its escalation once the QEMU dies.
func TestIssue37RecoveryFailureThenLoss(t *testing.T) {
	d, model, recovery := issue503Fixture(t)
	issue37AttachDB(t, d)
	path := issue37Seed(t, d, issue37AttemptA, ".json")
	model.mu.Lock()
	model.fail["block-commit"] = errors.New("Issue 37 recovery failure")
	model.mu.Unlock()
	d.RegisterDevices()
	require.Error(t, recovery.wait(t))
	rows := issue37Warnings(t, d.state)
	require.Len(t, rows, 1)
	require.Contains(t, rows[0].LastMessage, "may still be held only by the running QEMU")
	require.NotContains(t, rows[0].LastMessage, "may be lost")
	require.FileExists(t, path)
	id := rows[0].UUID
	issue37Acknowledge(t, d.state, id)
	monitor, err := d.qmpConnect()
	require.NoError(t, err)
	require.NoError(t, os.Remove(d.monitorPath()))
	monitor.Disconnect()
	err = d.onStop("stop", qmp.EventVMShutdownReasonQuit)
	require.ErrorIs(t, err, errIssue63Reached)
	rows = issue37Warnings(t, d.state)
	require.Len(t, rows, 1)
	require.Equal(t, id, rows[0].UUID)
	require.Equal(t, warningtype.StatusNew, rows[0].Status)
	require.Contains(t, rows[0].LastMessage, "may be lost")
	require.NoDirExists(t, issue37Dir(d.Name()))
}

// TestIssue37RegisterRetiresOnlyLiveMarkers checks that a restart finding no snapshot in the running QEMU retires only its live markers.
func TestIssue37RegisterRetiresOnlyLiveMarkers(t *testing.T) {
	d, model := newIssue63Fixture(t, false)
	issue37AttachDB(t, d)
	d.expandedDevices["root"]["path"] = "/data"
	model.mu.Lock()
	model.status = "running"
	model.mu.Unlock()
	live := issue37Seed(t, d, issue37AttemptA, ".json")
	lost := issue37Seed(t, d, issue37AttemptB, ".lost")
	d.RegisterDevices()
	require.NoFileExists(t, live)
	require.FileExists(t, lost)
	require.DirExists(t, issue37Dir(d.Name()))
	require.Empty(t, issue37Warnings(t, d.state))
}
