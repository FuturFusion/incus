package drivers

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/sys"
)

// issue35Conn is the migration's filesystem connection, recording when the transfer stream was ended.
type issue35Conn struct {
	net.Conn

	closed atomic.Bool
}

// Close records the end of the stream before closing the pipe.
func (c *issue35Conn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

// TestIssue35MigrationSnapshotFinalize checks that the migration mirror is settled while its transport is up and that its error fails the finalize.
func TestIssue35MigrationSnapshotFinalize(t *testing.T) {
	cases := []struct {
		name       string
		finalError bool // The mirror's final step fails although the transport is up.
		failBefore bool // The mirror already failed on its own, so QEMU refuses the cancel.
		wantErr    string
	}{
		{name: "clean"},
		{name: "final_error", finalError: true, wantErr: "Input/output error"},
		{name: "failed_before_cancel", failBefore: true, wantErr: "Input/output error"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, model, chain := newIssue60CommitFixture(t)
			d.state.OS = &sys.OS{}
			root := chain[1].name
			overlay := ephemeralSnapshotName(root)
			target := migrationNBDTarget(root)

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			// As the live migration does, so the snapshot leaves the disk's dirty bitmaps writable.
			repairs, err := d.planBitmapRepairs(monitor, []string{root})
			if err != nil {
				t.Fatal(err)
			}

			_, err = d.createEphemeralSnapshot(root, 64*1024*1024, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}

			err = d.repairPlannedBitmaps(monitor, repairs)
			if err != nil {
				t.Fatal(err)
			}

			source, peer := net.Pipe()
			conn := &issue35Conn{Conn: source}
			t.Cleanup(func() {
				_ = source.Close()
				_ = peer.Close()
			})

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			err = peer.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err != nil {
				t.Fatal(err)
			}

			greetingDone := make(chan error, 1)
			go func() {
				_, err := peer.Write([]byte("NBDMAGIC"))
				greetingDone <- err
			}()

			finalize, err := d.sendMigrationSnapshot(ctx, root, conn, false, true)
			if err != nil {
				t.Fatal(err)
			}

			select {
			case err = <-greetingDone:
				if err != nil {
					t.Fatal(err)
				}

			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			var cancelledOpen, removedClosed atomic.Bool
			model.mu.Lock()
			if model.fail == nil {
				model.fail = map[string]error{}
			}

			if tc.failBefore {
				// QEMU kept the failed mirror (auto-dismiss false), a concluded job refuses the cancel.
				model.jobs[overlay] = &bug107Job{status: "concluded", err: "Input/output error"}
				model.fail["block-job-cancel"] = fmt.Errorf("Job '%s' in state 'concluded' cannot accept command verb 'cancel'", overlay)
			}

			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				defer model.mu.Unlock()

				switch command.Execute {
				case "block-job-cancel":
					if tc.failBefore {
						return true
					}

					cancelledOpen.Store(!conn.closed.Load())

					// The cancelled mirror stays listed until dismissed, its final flush fails once the transport is gone.
					job := &bug107Job{status: "concluded"}
					if conn.closed.Load() || tc.finalError {
						job.err = "Input/output error"
					}

					model.jobs[command.Arguments.Device] = job

				case "blockdev-del":
					if command.Arguments.NodeName == target {
						removedClosed.Store(conn.closed.Load())
					}
				}

				return true
			}

			model.mu.Unlock()

			err = finalize()

			commands := issue63Commands(model)
			model.mu.Lock()
			_, mirrorLeft := model.jobs[overlay]
			model.mu.Unlock()

			dismissed := slices.ContainsFunc(commands, func(c bug107Command) bool {
				return c.Execute == "job-dismiss" && c.Arguments.ID == overlay
			})

			commitAt := slices.IndexFunc(commands, func(c bug107Command) bool { return c.Execute == "block-commit" })
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("Expected the mirror's error %q, got %v", tc.wantErr, err)
				}

				if !dismissed || mirrorLeft {
					t.Errorf("The failed mirror must be dismissed: dismissed %v, still listed %v", dismissed, mirrorLeft)
				}

				if commitAt >= 0 {
					t.Error("The overlay was merged after a failed mirror")
				}

				removedOverlay := slices.ContainsFunc(commands, func(c bug107Command) bool {
					return c.Execute == "blockdev-del" && c.Arguments.NodeName == overlay
				})

				if removedOverlay {
					t.Error("The overlay was removed after a failed mirror")
				}

				if conn.closed.Load() {
					t.Error("The transfer stream was ended after a failed mirror")
				}

				return
			}

			if err != nil {
				t.Fatal(err)
			}

			if !cancelledOpen.Load() {
				t.Error("The mirror was cancelled after its transport was closed")
			}

			if !removedClosed.Load() {
				t.Error("The NBD client was removed before the transfer stream ended")
			}

			dismissAt := slices.IndexFunc(commands, func(c bug107Command) bool {
				return c.Execute == "job-dismiss" && c.Arguments.ID == overlay
			})

			if dismissAt < 0 || commitAt < dismissAt {
				t.Errorf("The mirror must be dismissed before its overlay is merged: dismiss at %d, commit at %d", dismissAt, commitAt)
			}
		})
	}
}
