package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	localMigration "github.com/lxc/incus/v7/internal/server/migration"
)

// TestMigrationDiskChannels checks that dependent disks with a migration connection each are mirrored while the guest
// runs, settled once it is paused, and merged back exactly where the source copy keeps their writes.
func TestMigrationDiskChannels(t *testing.T) {
	for _, name := range []string{"shared_root", "transferred_root", "one_settle_fails", "shared_settle_fails", "second_mirror_fails", "fallback_transferred_root"} {
		t.Run(name, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model := newBug109Fixture(t)
			connectPeer := issue40Peer(t, d)
			filesystem := issue40NewFilesystem(t)

			ctx, cancel := context.WithTimeout(context.Background(), 3*issue40Timeout)
			defer cancel()

			// A cluster move keeps the root on its shared storage, the other cases transfer it.
			clusterMove := ""
			if name == "shared_root" || name == "shared_settle_fails" {
				clusterMove = "source"
			}

			// Without negotiated disk connections the dependents share the main connection.
			negotiated := name != "fallback_transferred_root"

			root := d.blockNodeName("root")
			devices := []string{"data", "other"}
			conns := map[string]*issue40Filesystem{migrationNBDTarget(root): filesystem}

			// A guest write of its own per disk shows a merge into the wrong source disk.
			writes := map[string]int{"root": 42, "data": 43, "other": 44}
			overlays := map[string]int{ephemeralSnapshotName(root): writes["root"]}
			volumes := &localMigration.VolumeSourceArgs{}
			var diskConns []io.ReadWriteCloser

			model.mu.Lock()
			for _, device := range devices {
				d.expandedDevices[device] = map[string]string{"type": "disk", "pool": "test", "source": device, "path": "/" + device}
				disk := d.blockNodeName(device)
				model.addDisk(disk, "file").written = map[int]bool{}
				model.devices[device] = disk
				overlays[ephemeralSnapshotName(disk)] = writes[device]
				volumes.DependentVolumes = append(volumes.DependentVolumes, localMigration.DependentVolumeArgs{Name: device, DeviceName: device, VolumeSize: 64 * 1024 * 1024})

				if !negotiated {
					conns[migrationNBDTarget(disk)] = filesystem
					continue
				}

				conn := issue40NewFilesystem(t)
				conns[migrationNBDTarget(disk)] = conn
				diskConns = append(diskConns, conn)
			}

			// The mirror of the second disk fails, to settle once the guest is paused or to get in sync before.
			other := ephemeralSnapshotName(d.blockNodeName("other"))
			failSettle := ""
			failMirror := ""
			switch name {
			case "one_settle_fails", "shared_settle_fails":
				failSettle = other
			case "second_mirror_fails":
				failMirror = other
			}

			migrating := false
			readinessPending := false
			readinessFailed := false
			model.beforeReply = func(command bug107Command) bool {
				var replyErr error
				switch command.Execute {
				case "blockdev-add":
					// Waiting on the connection assigned to this disk fails the test when its mirror uses another one.
					conn := conns[command.Arguments.NodeName]
					if conn != nil {
						replyErr = connectPeer()
						if replyErr == nil {
							replyErr = conn.waitReader()
						}

						if replyErr != nil {
							t.Errorf("NBD fixture failed: %v", replyErr)
						}
					}

				case "blockdev-snapshot":
					offset, ok := overlays[command.Arguments.Overlay]
					if ok {
						model.mu.Lock()
						model.nodes[command.Arguments.Overlay].written = map[int]bool{offset: true}
						model.mu.Unlock()
					}

				case "blockdev-mirror":
					if failMirror != "" && command.Arguments.Device == failMirror {
						readinessPending = true
					}

				case "query-block-jobs":
					if readinessPending {
						readinessPending = false
						readinessFailed = true
						replyErr = errors.New("Injected readiness query failure")
					}

				case "migrate":
					migrating = true

				case "block-job-cancel":
					if migrating && failSettle != "" && command.Arguments.Device == failSettle {
						// The refused cancel leaves the mirror running for the rollback to settle.
						model.mu.Lock()
						model.jobs[failSettle] = &bug107Job{status: "ready", ready: true}
						model.mu.Unlock()
						failSettle = ""
						replyErr = errors.New("Injected mirror settle failure")
					}

					if readinessFailed && command.Arguments.Device == failMirror {
						model.mu.Lock()
						model.jobs[failMirror] = &bug107Job{status: "concluded"}
						model.mu.Unlock()
					}

				case "migrate-continue":
					model.mu.Lock()
					if model.status == qemuPostMigrate {
						// Model the inactive source nodes after a completed live hand-over.
						for _, node := range model.nodes {
							node.inactive = true
						}
					}

					model.mu.Unlock()

				case "stop":
					model.mu.Lock()
					model.status = "paused"
					model.mu.Unlock()

				case "cont":
					model.mu.Lock()
					model.status = "running"
					model.mu.Unlock()
				}

				if replyErr != nil {
					err := json.NewEncoder(model.conn).Encode(map[string]any{
						"id":    command.ID,
						"error": map[string]string{"class": "GenericError", "desc": replyErr.Error()},
					})
					if err != nil {
						t.Errorf("Failed writing injected QMP reply: %v", err)
					}

					return false
				}

				return true
			}

			model.mu.Unlock()

			pool := &bug107Pool{check: func() error { return nil }}
			committed := false
			err := bug109Run(t, d, model, func() error {
				return d.migrateSendLive(ctx, pool, clusterMove, "", 64*1024*1024, filesystem, diskConns, bug109Discard{}, nil, volumes, false, &committed)
			})

			commands := issue63Commands(model)
			migrate := issue40Index(commands, "migrate", "", 0)

			// Each overlay holding guest writes that the source copy must keep is merged back exactly once.
			commits := func(device string) int {
				overlay := ephemeralSnapshotName(d.blockNodeName(device))
				count := 0
				for i := issue40Index(commands, "block-commit", overlay, 0); i >= 0; i = issue40Index(commands, "block-commit", overlay, i+1) {
					count++
				}

				return count
			}

			if name == "second_mirror_fails" {
				// Readiness failed before the state transfer, with the first mirror still running.
				require.ErrorContains(t, err, "Injected readiness query failure")
				require.False(t, committed)
				require.Equal(t, -1, migrate)

				data := ephemeralSnapshotName(d.blockNodeName("data"))
				dataMirror := issue40Index(commands, "blockdev-mirror", data, 0)
				otherMirror := issue40Index(commands, "blockdev-mirror", other, 0)
				require.GreaterOrEqual(t, dataMirror, 0)
				require.Greater(t, otherMirror, dataMirror)

				dataCancel := issue40Index(commands, "block-job-cancel", data, 0)
				require.Greater(t, dataCancel, otherMirror)
				require.Greater(t, issue40Index(commands, "block-commit", data, 0), dataCancel)

				otherCancel := issue40Index(commands, "block-job-cancel", other, 0)
				dismiss := issue40Index(commands, "job-dismiss", other, 0)
				require.Greater(t, otherCancel, otherMirror)
				require.Greater(t, dismiss, otherCancel)
				require.Greater(t, issue40Index(commands, "block-commit", other, 0), dismiss)
			} else {
				require.GreaterOrEqual(t, migrate, 0)
				for _, device := range devices {
					overlay := ephemeralSnapshotName(d.blockNodeName(device))
					mirror := issue40Index(commands, "blockdev-mirror", overlay, 0)
					require.GreaterOrEqual(t, mirror, 0, "No mirror for %s", device)
					require.Greater(t, issue40Index(commands, "block-job-cancel", overlay, 0), migrate, "The mirror of %s was settled before the state transfer", device)
					if negotiated {
						// Each dependent mirror starts before the state transfer.
						require.Less(t, mirror, migrate, "The mirror of %s started after the state transfer", device)
					} else {
						// Without its own connection, a dependent follows the root over the main one once the guest is paused.
						require.Greater(t, mirror, migrate, "The mirror of %s started before the state transfer", device)
					}
				}
			}

			switch name {
			case "shared_root":
				require.NoError(t, err)
				require.True(t, committed)
				require.Len(t, bug107Commands(commands, "blockdev-mirror"), len(devices))
				require.Empty(t, bug107Commands(commands, "block-commit"))

			case "transferred_root", "fallback_transferred_root":
				require.NoError(t, err)
				require.False(t, committed)
				rootMirror := issue40Index(commands, "blockdev-mirror", ephemeralSnapshotName(root), 0)
				require.GreaterOrEqual(t, rootMirror, 0)
				require.Less(t, rootMirror, migrate)
				require.Len(t, bug107Commands(commands, "blockdev-mirror"), len(devices)+1)
				for _, device := range append([]string{"root"}, devices...) {
					require.Equal(t, 1, commits(device), "Merges of %s", device)
				}

				if name == "fallback_transferred_root" {
					// Over the shared connection one dependent is finished before the next one starts.
					data := ephemeralSnapshotName(d.blockNodeName("data"))
					require.Greater(t, issue40Index(commands, "blockdev-mirror", other, 0), issue40Index(commands, "block-commit", data, 0))
				}

			case "one_settle_fails":
				require.ErrorContains(t, err, "Injected mirror settle failure")
				require.False(t, committed)
				resume := issue40Index(commands, "cont", "", migrate)
				require.Greater(t, resume, migrate)
				for _, device := range append([]string{"root"}, devices...) {
					require.Equal(t, 1, commits(device), "Merges of %s", device)
				}

				// The settled disk was merged at once, the other one by the rollback after the guest resumed.
				require.Less(t, issue40Index(commands, "block-commit", ephemeralSnapshotName(d.blockNodeName("data")), 0), resume)
				require.Greater(t, issue40Index(commands, "block-commit", other, 0), resume)
				require.Len(t, bug107Commands(commands, "blockdev-mirror"), len(devices)+1)

			case "shared_settle_fails":
				// With a shared root neither finalize merges, so the rollback merges both overlays once, the settled one is not cancelled again.
				require.ErrorContains(t, err, "Injected mirror settle failure")
				require.False(t, committed)
				resume := issue40Index(commands, "cont", "", migrate)
				require.Greater(t, resume, migrate)
				data := ephemeralSnapshotName(d.blockNodeName("data"))
				require.Len(t, slices.DeleteFunc(bug107Commands(commands, "block-job-cancel"), func(command bug107Command) bool { return command.Arguments.Device != data }), 1)
				for _, device := range devices {
					require.Equal(t, 1, commits(device), "Merges of %s", device)
					require.Greater(t, issue40Index(commands, "block-commit", ephemeralSnapshotName(d.blockNodeName(device)), 0), resume)
				}

				require.Len(t, bug107Commands(commands, "blockdev-mirror"), len(devices))

			case "second_mirror_fails":
				for _, device := range append([]string{"root"}, devices...) {
					require.Equal(t, 1, commits(device), "Merges of %s", device)
				}

				require.Len(t, bug107Commands(commands, "blockdev-mirror"), len(devices)+1)
			}

			if name == "one_settle_fails" || name == "shared_settle_fails" {
				// Rollback must settle the refused mirror before merging its overlay.
				first := issue40Index(commands, "block-job-cancel", other, 0)
				retry := issue40Index(commands, "block-job-cancel", other, first+1)
				merge := issue40Index(commands, "block-commit", other, 0)
				require.Greater(t, first, migrate)
				require.Greater(t, retry, first)
				require.Greater(t, merge, retry)
				require.Equal(t, -1, issue40Index(commands, "block-job-cancel", other, retry+1))
			}

			require.NoDirExists(t, issue37Dir(d.Name()))

			checked := devices
			if clusterMove == "" {
				checked = append([]string{"root"}, devices...)
			}

			for _, device := range checked {
				disk := d.blockNodeName(device)
				snapshot := ephemeralSnapshotName(disk)
				model.mu.Lock()
				written := model.nodes[disk].written[writes[device]]
				held, retained := model.nodes[snapshot]
				overlayWritten := retained && held.written[writes[device]]
				top := model.devices[device]
				model.mu.Unlock()

				if committed {
					// The target holds these writes, the source copy is disposed of with the move.
					require.False(t, written, "The source base of %s must remain unchanged", device)
					require.Equal(t, snapshot, top)
					require.True(t, overlayWritten, "The source overlay of %s must retain the guest write", device)
				} else {
					require.True(t, written, "The source base of %s must contain the guest write", device)
					require.Equal(t, disk, top)
					require.False(t, retained, "The merged overlay of %s must be gone", device)
				}
			}
		})
	}
}
