package drivers

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	incus "github.com/lxc/incus/v7/client"
	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/project"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/util"
)

// instanceBackupHandOffTimeout bounds each request to the cluster member holding a stored backup's file.
const instanceBackupHandOffTimeout = 30 * time.Second

// backupFileHere returns whether a stored backup's file is on this server, as it is on a standalone one.
func (d *common) backupFileHere(backupName string) bool {
	return !d.state.ServerClustered || util.PathExists(internalUtil.VarPath("backups", "instances", project.Instance(d.project.Name, backupName)))
}

// backupFileHolder finds the other cluster member holding a stored backup's file that is not here, as healing leaves
// an instance's stored backups on its old member. Without a holder, it returns the members that could not be checked.
func (d *common) backupFileHolder(backupName string) (incus.InstanceServer, []string, error) {
	if storagePools.BackupFileHolder == nil {
		return nil, nil, errors.New("Cannot look for the cluster member holding a backup file")
	}

	instanceName, name, _ := api.GetParentAndSnapshotName(backupName)
	probeURL := api.NewURL().Path(version.APIVersion, "instances", instanceName, "backups", name).Project(d.project.Name).String()

	holder, unchecked, err := storagePools.BackupFileHolder(d.state, probeURL)
	if err != nil || holder == nil {
		return nil, unchecked, err
	}

	httpClient, err := holder.GetHTTPClient()
	if err != nil {
		return nil, nil, err
	}

	httpClient.Timeout = instanceBackupHandOffTimeout

	return holder.UseProject(d.project.Name), nil, nil
}

// handOffBackup waits for a backup operation handed over to the cluster member holding the backup's file.
func handOffBackup(op incus.Operation, err error) error {
	if err != nil {
		return err
	}

	err = op.Wait()
	if err != nil {
		return err
	}

	status := op.Get().StatusCode
	if status != api.Success {
		return fmt.Errorf("Backup operation on the cluster member holding its file is %q", status.String())
	}

	return nil
}

// deleteBackups deletes the instance's stored backups, each on the cluster member holding its file.
func (d *common) deleteBackups() error {
	backups, err := d.Backups()
	if err != nil {
		return err
	}

	for _, b := range backups {
		if d.backupFileHere(b.Name()) {
			err = b.Delete()
			if err != nil {
				return err
			}

			continue
		}

		holder, unchecked, errSearch := d.backupFileHolder(b.Name())
		if errSearch != nil && !api.StatusErrorCheck(errSearch, http.StatusConflict) {
			return errSearch
		}

		if holder != nil {
			instanceName, name, _ := api.GetParentAndSnapshotName(b.Name())
			op, err := holder.DeleteInstanceBackup(instanceName, name)
			if !api.StatusErrorCheck(err, http.StatusNotFound) {
				err = handOffBackup(op, err)
				if err != nil {
					return fmt.Errorf("Failed deleting backup %q on the cluster member holding its file: %w", b.Name(), err)
				}

				// The holder deleted the file and the record.
				continue
			}

			// The holder no longer has the backup: only its record may be left.
			err = b.Delete()
			if err != nil && !api.StatusErrorCheck(err, http.StatusNotFound) {
				return err
			}

			continue
		}

		err = b.Delete()
		if err != nil {
			return err
		}

		if errSearch != nil || len(unchecked) > 0 {
			logger.Warn("Deleted backup record whose file may remain on another cluster member", logger.Ctx{"project": d.project.Name, "backup": b.Name(), "members": strings.Join(unchecked, ", "), "err": errSearch})
		}
	}

	return nil
}

// renameBackups renames the instance's stored backups after its new name, each on the cluster member holding its file,
// and adds the undo of each rename to the reverter.
func (d *common) renameBackups(newName string, reverter *revert.Reverter) error {
	backups, err := d.Backups()
	if err != nil {
		return err
	}

	for _, backup := range backups {
		b := backup
		oldBackupName := b.Name()
		instanceName, name, _ := api.GetParentAndSnapshotName(oldBackupName)
		newBackupName := newName + internalInstance.SnapshotDelimiter + name

		if d.backupFileHere(oldBackupName) {
			err = b.Rename(newBackupName)
			if err != nil {
				return fmt.Errorf("Failed renaming backup %q to %q: %w", oldBackupName, newBackupName, err)
			}

			if newBackupName != oldBackupName {
				reverter.Add(func() { _ = b.Rename(oldBackupName) })
			}

			continue
		}

		// A backup keeping its name has nothing to rename.
		if newBackupName == oldBackupName {
			continue
		}

		holder, unchecked, err := d.backupFileHolder(oldBackupName)
		if err == nil && holder == nil {
			if len(unchecked) > 0 {
				err = api.StatusErrorf(http.StatusServiceUnavailable, "Backup file not found on any reachable cluster member (not checked: %s)", strings.Join(unchecked, ", "))
			} else {
				err = api.StatusErrorf(http.StatusNotFound, "Backup file not found on any cluster member")
			}
		}

		if err != nil {
			return fmt.Errorf("Failed renaming backup %q to %q: %w", oldBackupName, newBackupName, err)
		}

		// Undo it even when its answer is lost; the holder refuses the undo of a rename it never made.
		reverter.Add(func() {
			op, err := holder.RenameInstanceBackup(newName, name, api.InstanceBackupPost{Name: oldBackupName})
			_ = handOffBackup(op, err)
		})

		op, err := holder.RenameInstanceBackup(instanceName, name, api.InstanceBackupPost{Name: newBackupName})
		err = handOffBackup(op, err)
		if err != nil {
			return fmt.Errorf("Failed renaming backup %q to %q: %w", oldBackupName, newBackupName, err)
		}
	}

	return nil
}

// renamePath moves an instance path to its new name, replacing any leftover there, and adds the undo to the reverter.
func renamePath(oldPath string, newPath string, reverter *revert.Reverter) error {
	_ = os.RemoveAll(newPath)
	if !util.PathExists(oldPath) {
		return nil
	}

	err := os.Rename(oldPath, newPath)
	if err != nil {
		return err
	}

	reverter.Add(func() { _ = os.Rename(newPath, oldPath) })

	return nil
}

// restoreVolatile returns a function restoring the current values of volatile keys that have changed since.
func (d *common) restoreVolatile(keys ...string) func() {
	prior := make(map[string]string, len(keys))
	for _, key := range keys {
		prior[key] = d.localConfig[key]
	}

	return func() {
		changes := map[string]string{}
		for key, value := range prior {
			if d.localConfig[key] != value {
				changes[key] = value
			}
		}

		if len(changes) > 0 {
			err := d.VolatileSet(changes)
			if err != nil {
				d.logger.Warn("Failed restoring volatile keys", logger.Ctx{"err": err})
			}
		}
	}
}
