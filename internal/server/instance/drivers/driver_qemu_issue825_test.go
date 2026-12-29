package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	localMigration "github.com/lxc/incus/v7/internal/server/migration"
)

type issue825Finish struct {
	pending      map[string]int
	overlaps     []string
	refuseCancel string
	failCommit   string
}

// observe runs under the model lock after the command has already produced its reply.
func (f *issue825Finish) observe(model *bug107Monitor, command bug107Command) error {
	switch command.Execute {
	case "block-job-cancel", "block-commit", "job-complete", "job-finalize", "job-dismiss", "migrate_cancel", "migrate-continue",
		"blockdev-del", "blockdev-add", "blockdev-mirror", "blockdev-snapshot", "blockdev-reopen", "transaction":
		for id := range f.pending {
			f.overlaps = append(f.overlaps, command.Execute+" while ending "+id)
		}
	}

	args := command.Arguments
	switch command.Execute {
	case "migrate":
		// Defer the disk switch until the commit has been seen running twice.
		model.busyGuest = true
	case "migrate_cancel", "migrate-continue":
		model.busyGuest = false
	case "block-job-cancel":
		if model.migration != "pre-switchover" {
			return nil
		}

		// The model already removed the mirror, even if we refuse this cancel.
		if args.Device == f.refuseCancel {
			f.refuseCancel = ""
			model.jobs[args.Device] = &bug107Job{status: "ready", ready: true}
			return errors.New("Injected mirror settle failure")
		}

		model.jobs[args.Device] = &bug107Job{status: "running"}
		f.pending[args.Device] = 2
	case "job-complete":
		job := model.jobs[args.ID]
		if job.completing {
			job.status = "running"
			job.ready = false
			f.pending[args.ID] = 2
		}

	case "query-block-jobs":
		for id, left := range f.pending {
			// Keep checking for overlap until a query actually reports the end.
			if left == 0 {
				delete(f.pending, id)
				continue
			}

			f.pending[id]--
			if left > 1 {
				continue
			}

			job := model.jobs[id]
			if job == nil || job.kind() == "mirror" {
				delete(model.jobs, id)
				continue
			}

			job.completing = false
			job.status = "concluded"
			if id == f.failCommit {
				job.err = "Injected root commit failure"
			} else {
				model.finish(job)
			}
		}
	}

	return nil
}

// TestIssue825FinishOneDiskAtATime checks the paused finish and which disks are left for rollback.
func TestIssue825FinishOneDiskAtATime(t *testing.T) {
	for _, name := range []string{"transferred_root", "shared_root", "middle_settle_fails", "root_commit_fails"} {
		t.Run(name, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model := newBug109Fixture(t)
			connectPeer := issue40Peer(t, d)
			filesystem := issue40NewFilesystem(t)

			ctx, cancel := context.WithTimeout(context.Background(), 3*issue40Timeout)
			defer cancel()

			root := d.blockNodeName("root")
			rootOverlay := ephemeralSnapshotName(root)
			devices := []string{"data", "other"}
			clusterMove := ""
			finish := issue825Finish{pending: map[string]int{}}
			switch name {
			case "shared_root":
				clusterMove = "source"
			case "middle_settle_fails":
				devices = append(devices, "tail")
				finish.refuseCancel = ephemeralSnapshotName(d.blockNodeName("other"))
			case "root_commit_fails":
				finish.failCommit = rootOverlay
			}

			conns := map[string]*issue40Filesystem{migrationNBDTarget(root): filesystem}
			writes := map[string]int{"root": 42, "data": 43, "other": 44, "tail": 45}
			overlays := map[string]int{rootOverlay: writes["root"]}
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

				conn := issue40NewFilesystem(t)
				conns[migrationNBDTarget(disk)] = conn
				diskConns = append(diskConns, conn)
			}

			const retryWrite = 46
			var rootAtRollback string
			model.beforeReply = func(command bug107Command) bool {
				args := command.Arguments
				model.mu.Lock()
				replyErr := finish.observe(model, command)
				switch command.Execute {
				case "blockdev-snapshot":
					offset, ok := overlays[args.Overlay]
					if ok {
						model.nodes[args.Overlay].written = map[int]bool{offset: true}
					}

				case "migrate_cancel":
					rootAtRollback = model.devices["root"]
					if name == "root_commit_fails" {
						// Only the retry can copy a write made after the first commit failed.
						model.write("root", retryWrite)
					}

				case "migrate-continue":
					if model.status == qemuPostMigrate {
						for _, node := range model.nodes {
							node.inactive = true
						}
					}

				case "stop":
					model.status = "paused"
				case "cont":
					model.status = "running"
				}

				model.mu.Unlock()

				if command.Execute == "blockdev-add" {
					conn := conns[args.NodeName]
					if conn != nil {
						replyErr = connectPeer()
						if replyErr == nil {
							replyErr = conn.waitReader()
						}

						if replyErr != nil {
							t.Errorf("NBD fixture failed: %v", replyErr)
						}
					}
				}

				if replyErr == nil {
					return true
				}

				err := json.NewEncoder(model.conn).Encode(map[string]any{
					"id":    command.ID,
					"error": map[string]string{"class": "GenericError", "desc": replyErr.Error()},
				})
				if err != nil {
					t.Errorf("Failed writing injected QMP reply: %v", err)
				}

				return false
			}

			model.mu.Unlock()

			pool := &bug107Pool{check: func() error { return nil }}
			committed := false
			err := bug109Run(t, d, model, func() error {
				return d.migrateSendLive(ctx, pool, clusterMove, "", 64*1024*1024, filesystem, diskConns, bug109Discard{}, nil, volumes, false, &committed)
			})

			commands := issue63Commands(model)
			migrate := issue40Index(commands, "migrate", "", 0)
			rollback := issue40Index(commands, "migrate_cancel", "", 0)
			handover := issue40Index(commands, "migrate-continue", "", 0)
			require.GreaterOrEqual(t, migrate, 0)

			model.mu.Lock()
			defer model.mu.Unlock()

			require.Empty(t, finish.overlaps)
			require.Empty(t, finish.pending)
			require.Equal(t, name == "shared_root", committed)
			require.NoDirExists(t, issue37Dir(d.Name()))

			switch name {
			case "middle_settle_fails":
				require.ErrorContains(t, err, "Failed transferring snapshot disk")
				require.ErrorContains(t, err, "Injected mirror settle failure")
			case "root_commit_fails":
				require.ErrorContains(t, err, "Failed transferring root snapshot disk")
				require.ErrorContains(t, err, "Injected root commit failure")
				require.Equal(t, rootOverlay, rootAtRollback)
				require.True(t, model.nodes[root].written[retryWrite])
			default:
				require.NoError(t, err)
			}

			if err != nil {
				require.Greater(t, rollback, migrate)
				require.Equal(t, -1, handover)
			} else {
				require.Equal(t, -1, rollback)
				require.Greater(t, handover, migrate)
			}

			checked := devices
			if clusterMove == "" {
				checked = append([]string{"root"}, devices...)
			}

			require.Len(t, bug107Commands(commands, "blockdev-mirror"), len(checked))
			indices := func(command string, node string) []int {
				var result []int
				for i := issue40Index(commands, command, node, 0); i >= 0; i = issue40Index(commands, command, node, i+1) {
					result = append(result, i)
				}

				return result
			}

			last := migrate
			for _, device := range checked {
				disk := d.blockNodeName(device)
				snapshot := ephemeralSnapshotName(disk)
				mirror := issue40Index(commands, "blockdev-mirror", snapshot, 0)
				require.GreaterOrEqual(t, mirror, 0)
				require.Less(t, mirror, migrate)

				cancels := indices("block-job-cancel", snapshot)
				commits := indices("block-commit", snapshot)
				require.NotEmpty(t, cancels, "%s", device)
				require.Greater(t, cancels[0], last, device)

				switch {
				case name == "middle_settle_fails" && device == "other":
					require.Len(t, cancels, 2)
					require.Less(t, cancels[0], rollback)
					require.Greater(t, cancels[1], rollback)
					require.Len(t, commits, 1)
					require.Greater(t, commits[0], cancels[1])
				case name == "root_commit_fails" && device == "root":
					require.Len(t, commits, 2)
					require.Greater(t, commits[0], cancels[0])
					complete := issue40Index(commands, "job-complete", snapshot, 0)
					dismiss := issue40Index(commands, "job-dismiss", snapshot, 0)
					require.Greater(t, complete, commits[0])
					require.Greater(t, dismiss, complete)
					require.Less(t, dismiss, rollback)
					require.Greater(t, commits[1], rollback)
					require.Greater(t, issue40Index(commands, "job-complete", snapshot, complete+1), commits[1])
				case device == "tail" || name == "root_commit_fails":
					// Only rollback should cancel these mirrors.
					require.Len(t, cancels, 1)
					require.Greater(t, cancels[0], rollback, device)
					require.Len(t, commits, 1)
					require.Greater(t, commits[0], cancels[0])
				default:
					require.Len(t, cancels, 1, device)
					last = issue40Index(commands, "blockdev-del", migrationNBDTarget(disk), 0)
					require.Greater(t, last, cancels[0])
					if committed {
						require.Empty(t, commits)
					} else {
						require.Len(t, commits, 1, device)
						require.Greater(t, commits[0], last)
						last = issue40Index(commands, "blockdev-del", snapshot, 0)
						require.Greater(t, last, commits[0])
					}
				}

				written := model.nodes[disk].written[writes[device]]
				held, retained := model.nodes[snapshot]
				if committed {
					require.False(t, written, device)
					require.Equal(t, snapshot, model.devices[device])
					require.True(t, retained && held.written[writes[device]], device)
				} else {
					require.True(t, written, device)
					require.Equal(t, disk, model.devices[device])
					require.False(t, retained, device)
				}
			}

			if handover >= 0 {
				require.Greater(t, handover, last)
			}
		})
	}
}
