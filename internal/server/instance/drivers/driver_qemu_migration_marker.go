package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/warningtype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// qemuMigrationMarker records a storage live migration attempt whose guest writes may only be in temporary snapshots.
type qemuMigrationMarker struct {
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

const (
	// qemuMigrationMarkerLive ends a marker whose QEMU may still hold the attempt's temporary snapshots.
	qemuMigrationMarkerLive = ".json"

	// qemuMigrationMarkerLost ends a marker whose QEMU is gone, awaiting its warning.
	qemuMigrationMarkerLost = ".lost"
)

// qemuMigrationMarkerBase returns the member-local folder of all migration markers.
func qemuMigrationMarkerBase() string {
	return internalUtil.VarPath("virtual-machines-migration")
}

// migrationMarkerDir returns the folder of the instance's migration markers.
func (d *qemu) migrationMarkerDir() string {
	return filepath.Join(qemuMigrationMarkerBase(), project.Instance(d.project.Name, d.name))
}

// qemuSyncDir flushes the entries of a folder to disk.
func qemuSyncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}

	defer func() { _ = dir.Close() }()

	return dir.Sync()
}

// qemuMigrationMarkers returns the paths of a folder's markers with the given suffix.
func qemuMigrationMarkers(dir string, suffix string) []string {
	paths, _ := filepath.Glob(filepath.Join(dir, "*"+suffix))
	return paths
}

// writeMigrationMarker records an attempt on the disks before any of their temporary snapshots exists, it returns the marker's path.
func (d *qemu) writeMigrationMarker(disks []string) (string, error) {
	marker := qemuMigrationMarker{Version: 1, Attempt: uuid.New().String(), Project: d.project.Name, Instance: d.name, InstanceID: d.id, InstanceUUID: d.localConfig["volatile.uuid"], Member: d.state.ServerName, Started: time.Now().UTC(), Disks: disks}

	content, err := json.Marshal(marker)
	if err != nil {
		return "", err
	}

	dir := d.migrationMarkerDir()
	err = os.MkdirAll(dir, 0o700)
	if err != nil {
		return "", fmt.Errorf("Failed creating migration marker directory: %w", err)
	}

	path := filepath.Join(dir, marker.Attempt+qemuMigrationMarkerLive)
	tmpPath := path + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", fmt.Errorf("Failed creating migration marker: %w", err)
	}

	_, err = f.Write(content)
	if err == nil {
		err = f.Sync()
	}

	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}

	if err == nil {
		err = os.Rename(tmpPath, path)
	}

	// The marker only survives a host crash once the folders holding it are synced too.
	for _, syncPath := range []string{dir, qemuMigrationMarkerBase(), internalUtil.VarPath()} {
		if err == nil {
			err = qemuSyncDir(syncPath)
		}
	}

	if err != nil {
		_ = os.Remove(tmpPath)
		_ = os.Remove(path)
		return "", fmt.Errorf("Failed writing migration marker: %w", err)
	}

	return path, nil
}

// qemuRemoveMigrationMarker deletes a marker durably, and its instance folder once empty; a marker already gone is removed.
func qemuRemoveMigrationMarker(path string) error {
	err := os.Remove(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	if err != nil {
		return err
	}

	err = qemuSyncDir(filepath.Dir(path))
	if err != nil {
		return err
	}

	_ = os.Remove(filepath.Dir(path))

	return nil
}

// removeMigrationMarker removes a marker whose attempt can no longer lose guest writes.
func (d *qemu) removeMigrationMarker(path string) {
	err := qemuRemoveMigrationMarker(path)
	if err != nil {
		d.logger.Warn("Failed removing live migration marker", logger.Ctx{"path": path, "err": err})
	}
}

// retireMigrationMarkers removes the live markers once no temporary snapshot holds guest writes in the running QEMU.
func (d *qemu) retireMigrationMarkers() {
	for _, path := range qemuMigrationMarkers(d.migrationMarkerDir(), qemuMigrationMarkerLive) {
		d.removeMigrationMarker(path)
	}
}

// publishMigrationLoss reports the attempts whose guest writes went with the instance's QEMU, the caller made sure it is gone.
func (d *qemu) publishMigrationLoss() {
	qemuPublishMigrationMarkers(d.state, d.migrationMarkerDir(), d.project.Name, dbCluster.TypeInstance, d.id, false)
}

// publishMigrationRecoveryFailure reports the attempts whose temporary snapshots the running QEMU still holds after a failed recovery.
func (d *qemu) publishMigrationRecoveryFailure() {
	for _, path := range qemuMigrationMarkers(d.migrationMarkerDir(), qemuMigrationMarkerLive) {
		marker, err := qemuReadMigrationMarker(path)
		if err == nil {
			err = qemuPublishMigrationWarning(d.state, d.project.Name, dbCluster.TypeInstance, d.id, qemuMigrationMessage(marker, false))
		}

		if err != nil {
			d.logger.Error("Failed reporting temporary migration snapshots left in the running QEMU", logger.Ctx{"path": path, "err": err})
		}
	}
}

// PublishMigrationMarkers reports the storage live migrations a crash interrupted on this member.
func PublishMigrationMarkers(s *state.State) {
	entries, err := os.ReadDir(qemuMigrationMarkerBase())
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		logger.Warn("Failed listing live migration markers", logger.Ctx{"err": err})
	}

	for _, entry := range entries {
		dir := filepath.Join(qemuMigrationMarkerBase(), entry.Name())

		// Any of the folder's markers names the instance.
		var marker *qemuMigrationMarker
		for _, path := range append(qemuMigrationMarkers(dir, qemuMigrationMarkerLive), qemuMigrationMarkers(dir, qemuMigrationMarkerLost)...) {
			found, err := qemuReadMigrationMarker(path)
			if err == nil {
				marker = &found
				break
			}
		}

		if marker == nil {
			_ = os.Remove(dir)
			continue
		}

		inst, err := instance.LoadByID(s, marker.InstanceID)
		if err != nil {
			if !api.StatusErrorCheck(err, http.StatusNotFound) {
				logger.Warn("Failed loading the instance of live migration markers", logger.Ctx{"dir": dir, "err": err})
				continue
			}

			// A move may have replaced the record while this member was down, the data can live on under another one.
			qemuPublishMigrationMarkers(s, dir, "", -1, marker.InstanceID, false)
			continue
		}

		d, ok := inst.(*qemu)
		if ok {
			qemuPublishMigrationMarkers(s, dir, d.Project().Name, dbCluster.TypeInstance, d.ID(), !d.pidWait(0))
		}
	}
}

// qemuReadMigrationMarker reads a migration marker.
func qemuReadMigrationMarker(path string) (qemuMigrationMarker, error) {
	marker := qemuMigrationMarker{}

	content, err := os.ReadFile(path)
	if err != nil {
		return marker, err
	}

	err = json.Unmarshal(content, &marker)
	if err != nil {
		return marker, fmt.Errorf("Failed parsing migration marker %q: %w", path, err)
	}

	return marker, nil
}

// qemuMigrationMessage describes an attempt for its warning, its guest writes either lost or still held by the running QEMU.
func qemuMigrationMessage(marker qemuMigrationMarker, lost bool) string {
	disks := strings.Join(marker.Disks, ", ")
	started := marker.Started.Format(time.RFC3339)
	if lost {
		return fmt.Sprintf("Storage live migration attempt %s of instance %q in project %q (UUID %s) was interrupted on member %q before its temporary snapshots were merged back: guest writes to disks %s since %s may be lost or only partly merged. Check those disks, and whether the migration target kept a newer copy, before relying on them", marker.Attempt, marker.Instance, marker.Project, marker.InstanceUUID, marker.Member, disks, started)
	}

	return fmt.Sprintf("Storage live migration attempt %s of instance %q in project %q (UUID %s) was interrupted on member %q and its temporary snapshots could not be merged back after an incusd restart: guest writes to disks %s since %s may still be held only by the running QEMU. Stop the instance to merge them back", marker.Attempt, marker.Instance, marker.Project, marker.InstanceUUID, marker.Member, disks, started)
}

// qemuPublishMigrationMarkers publishes a folder's lost markers, first marking its live ones lost unless a QEMU of the instance is alive.
func qemuPublishMigrationMarkers(s *state.State, dir string, projectName string, entityType int, instanceID int, alive bool) {
	if !alive {
		for _, path := range qemuMigrationMarkers(dir, qemuMigrationMarkerLive) {
			err := os.Rename(path, strings.TrimSuffix(path, qemuMigrationMarkerLive)+qemuMigrationMarkerLost)
			if err != nil {
				logger.Error("Failed marking the guest writes of an interrupted live migration lost", logger.Ctx{"path": path, "err": err})
			}
		}
	}

	for _, path := range qemuMigrationMarkers(dir, qemuMigrationMarkerLost) {
		marker, err := qemuReadMigrationMarker(path)
		if err == nil {
			logger.Error("Live migration interrupted before its temporary snapshots were merged back, guest writes may be lost", logger.Ctx{"project": projectName, "instance": marker.Instance, "attempt": marker.Attempt, "disks": strings.Join(marker.Disks, ", "), "started": marker.Started})
			err = qemuPublishMigrationWarning(s, projectName, entityType, instanceID, qemuMigrationMessage(marker, true))
		}

		if err == nil {
			err = qemuRemoveMigrationMarker(path)
		}

		if err != nil {
			logger.Error("Failed reporting an interrupted live migration, retrying at the next start", logger.Ctx{"path": path, "err": err})
		}
	}
}

// qemuPublishMigrationWarning records an interrupted migration on the instance (entity type -1 once it is gone), an unchanged message leaves the warning as it is.
func qemuPublishMigrationWarning(s *state.State, projectName string, entityType int, instanceID int, message string) error {
	typeCode := warningtype.InstanceLiveMigrationInterrupted
	member := s.ServerName

	return s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		existing, err := dbCluster.GetWarnings(ctx, tx.Tx(), dbCluster.WarningFilter{TypeCode: &typeCode, Node: &member, Project: &projectName, EntityTypeCode: &entityType, EntityID: &instanceID})
		if err != nil {
			return err
		}

		// A retried publication of the same incident keeps its acknowledgement.
		if len(existing) == 1 && existing[0].LastMessage == message {
			return nil
		}

		err = tx.UpsertWarning(ctx, member, projectName, entityType, instanceID, typeCode, message)
		if err != nil {
			return err
		}

		// Another incident must not hide behind an earlier acknowledgement.
		if len(existing) == 1 && existing[0].Status == warningtype.StatusAcknowledged {
			return tx.UpdateWarningStatus(existing[0].UUID, warningtype.StatusNew)
		}

		return nil
	})
}
