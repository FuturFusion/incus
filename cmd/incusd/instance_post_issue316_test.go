package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue316Refusal is the error the test trigger raises when a refused volume record is deleted.
const issue316Refusal = "issue316 refused volume delete"

// issue316Logger records the warnings logged during a cleanup and passes everything on.
type issue316Logger struct {
	logger.Logger

	mu       sync.Mutex
	warnings []issue316Warning
}

// issue316Warning is one recorded warning with its merged context.
type issue316Warning struct {
	msg string
	ctx logger.Ctx
}

// Warn records the warning and passes it on.
func (l *issue316Logger) Warn(msg string, args ...logger.Ctx) {
	ctx := logger.Ctx{}
	for _, arg := range args {
		maps.Copy(ctx, arg)
	}

	l.mu.Lock()
	l.warnings = append(l.warnings, issue316Warning{msg: msg, ctx: ctx})
	l.mu.Unlock()

	l.Logger.Warn(msg, args...)
}

// issue316VM reports a container as a virtual machine, as only virtual machine volumes follow their instance.
type issue316VM struct {
	instance.Instance
}

// Type returns the virtual machine type.
func (i *issue316VM) Type() instancetype.Type {
	return instancetype.VM
}

// issue316Cleanup runs cleanup on "c1" with the volumes "broken1", "broken2" (whose record deletes fail) and "deleted" on a real dir pool, and returns the warnings with the given message.
func (s *instanceMoveTestSuite) issue316Cleanup(following bool, message string, cleanup func(st *state.State, inst instance.Instance) error) []issue316Warning {
	st := s.d.State()
	ctx := context.Background()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	disks := map[string]map[string]string{}
	for _, name := range []string{"broken1", "broken2", "deleted"} {
		disk := map[string]string{"type": "disk", "path": "/mnt/" + name, "pool": "dirpool", "source": name}
		if following {
			err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
				if err != nil {
					return err
				}

				_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{"migration.follow_instance": "true"}, db.StoragePoolVolumeContentTypeFS, time.Now())

				return err
			})
			s.Req.NoError(err)
		} else {
			s.createDependentVolume("dirpool", name, "")
			disk["dependent"] = "true"
		}

		disks[name] = disk
	}

	s.execSQL(fmt.Sprintf("CREATE TRIGGER issue316_refuse BEFORE DELETE ON storage_volumes WHEN OLD.name LIKE 'broken%%' BEGIN SELECT RAISE(ABORT, '%s'); END", issue316Refusal))

	inst := s.createDependentInstance("c1", daemonTestSuiteDefaultStoragePool, disks)

	log := &issue316Logger{Logger: logger.Log}
	logger.Log = log
	defer func() { logger.Log = log.Logger }()

	// The dir pool is only a real pool when MockMode is off.
	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = true }()

	err = cleanup(st, inst)
	s.Req.NoError(err, "A failed volume delete must not fail the move")

	log.mu.Lock()
	defer log.mu.Unlock()

	found := []issue316Warning{}
	for _, warning := range log.warnings {
		if warning.msg == message {
			found = append(found, warning)
		}
	}

	return found
}

// issue316Check checks the warnings and volumes left by issue316Cleanup.
func (s *instanceMoveTestSuite) issue316Check(warnings []issue316Warning) {
	volumes := []string{}
	for _, warning := range warnings {
		volumes = append(volumes, fmt.Sprint(warning.ctx["volume"]))
		s.Equal(api.ProjectDefaultName, warning.ctx["project"])
		s.Equal("c1", warning.ctx["instance"])
		s.Equal(api.ProjectDefaultName, warning.ctx["volumeProject"])
		s.Equal("dirpool", warning.ctx["pool"])
		s.Contains(fmt.Sprint(warning.ctx["err"]), issue316Refusal)
	}

	slices.Sort(volumes)
	s.Equal([]string{"broken1", "broken2"}, volumes, "Each failed volume delete must be logged once")

	s.True(s.dependentVolumeExists("dirpool", "broken1"))
	s.True(s.dependentVolumeExists("dirpool", "broken2"))
	s.False(s.dependentVolumeExists("dirpool", "deleted"), "The cleanup must go on after a failed delete")
}

// TestIssue316CleanupDependentDisksLogsFailedDelete checks that a failed delete of a dependent volume after a move is logged and the cleanup goes on.
func (s *instanceMoveTestSuite) TestIssue316CleanupDependentDisksLogsFailedDelete() {
	warnings := s.issue316Cleanup(false, "Failed deleting dependent volume on the source after the move", func(st *state.State, inst instance.Instance) error {
		return cleanupDependentDisks(st, inst, nil, "", &operations.Operation{})
	})

	s.issue316Check(warnings)
}

// TestIssue316CleanupFollowingDisksLogsFailedDelete checks that a failed delete of a following volume after a move is logged and the cleanup goes on.
func (s *instanceMoveTestSuite) TestIssue316CleanupFollowingDisksLogsFailedDelete() {
	warnings := s.issue316Cleanup(true, "Failed deleting following volume on the source after the move", func(st *state.State, inst instance.Instance) error {
		return cleanupFollowingDisks(st, &issue316VM{Instance: inst}, &operations.Operation{})
	})

	s.issue316Check(warnings)
}
