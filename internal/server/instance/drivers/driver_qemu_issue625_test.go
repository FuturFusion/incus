package drivers

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
)

// issue625Merges are the deletions of the newest and of an older snapshot of the disk of issue596Disk.
var issue625Merges = []struct {
	name        string
	index       int
	backingFile string
	disk        int    // The guest's node afterwards.
	command     string // What QEMU switches on.
}{
	{name: "newest", index: 2, disk: 2, command: "job-complete"},
	{name: "older", index: 1, backingFile: "/dev/vg/snap2", disk: 3, command: "job-finalize"},
}

// TestIssue625SwitchOrder checks that the replaced layer is moved aside with all data copied and before QEMU lets go of it, whatever way the deletion takes.
func TestIssue625SwitchOrder(t *testing.T) {
	for _, tt := range issue625Merges {
		for _, left := range []string{"nothing", "merged"} {
			t.Run(tt.name+"/left-"+left, func(t *testing.T) {
				d, model, nodes := issue596Disk(t)
				child := nodes[tt.index+1]
				commits := 1

				model.mu.Lock()
				model.normalize()
				if left == "merged" {
					// An earlier attempt merged the layers, but Incus saw an error.
					model.finish(&bug107Job{top: child, base: nodes[tt.index]})
					commits = 0
				}

				model.mu.Unlock()

				calls := 0
				err := d.DeleteQcow2Snapshot("root", tt.index, tt.backingFile, func() error {
					calls++

					model.mu.Lock()
					defer model.mu.Unlock()
					require.Contains(t, model.nodes, child, "The layer is closed already")
					require.Len(t, bug107Commands(model.commands, "block-commit"), commits)
					if calls > 1 || left == "merged" {
						return nil
					}

					require.Empty(t, bug107Commands(model.commands, tt.command))
					require.Equal(t, nodes[3], model.devices["dev-root"], "The guest has left the layer already")
					if tt.name == "older" {
						require.Equal(t, child, model.nodes[nodes[3]].backing, "The layer has left the chain already")
					}

					return nil
				})

				require.NoError(t, err)
				require.Positive(t, calls)

				model.mu.Lock()
				defer model.mu.Unlock()
				require.Equal(t, nodes[tt.disk], model.devices["dev-root"])
				require.NotContains(t, model.nodes, child)
				require.Len(t, bug107Commands(model.commands, "block-commit"), commits)
				require.Len(t, bug107Commands(model.commands, tt.command), commits)
				require.Empty(t, model.jobs)
			})
		}
	}
}

// TestIssue625SwitchRefused checks that a layer that can't be moved aside keeps its place, and that a later deletion works.
func TestIssue625SwitchRefused(t *testing.T) {
	refused := errors.New("Rename refused")
	for _, tt := range issue625Merges {
		for _, left := range []string{"nothing", "merged"} {
			t.Run(tt.name+"/left-"+left, func(t *testing.T) {
				d, model, nodes := issue596Disk(t)
				child := nodes[tt.index+1]

				model.mu.Lock()
				model.normalize()
				model.write("dev-root", 1)
				if left == "merged" {
					model.commitWrites(child, nodes[tt.index])
					model.finish(&bug107Job{top: child, base: nodes[tt.index]})
				}

				disk := model.devices["dev-root"]
				model.mu.Unlock()

				err := d.DeleteQcow2Snapshot("root", tt.index, tt.backingFile, func() error { return refused })
				require.ErrorIs(t, err, refused)

				model.mu.Lock()
				require.Equal(t, disk, model.devices["dev-root"])
				require.Contains(t, model.nodes, child)
				require.Empty(t, bug107Commands(model.commands, tt.command))
				require.Empty(t, bug107Commands(model.commands, "blockdev-del"))
				require.Empty(t, model.jobs, "QEMU must not go on waiting for the switch")
				model.mu.Unlock()

				err = d.DeleteQcow2Snapshot("root", tt.index, tt.backingFile, func() error { return nil })
				require.NoError(t, err)

				model.mu.Lock()
				defer model.mu.Unlock()
				require.NotContains(t, model.nodes, child)
				require.True(t, issue608Holds(model, 1), "The guest's write is lost")
			})
		}
	}
}

// TestIssue625NoProofOfCopy checks that a merge that is gone or over before its switch is never taken for done.
func TestIssue625NoProofOfCopy(t *testing.T) {
	for _, tt := range issue625Merges {
		for _, state := range []string{"gone", "concluded", "failed"} {
			t.Run(tt.name+"/"+state, func(t *testing.T) {
				d, model, nodes := issue596Disk(t)

				model.mu.Lock()
				model.beforeReply = func(command bug107Command) bool {
					if command.Execute != "block-commit" {
						return true
					}

					// The merge ends before Incus looks at it for the first time.
					model.mu.Lock()
					defer model.mu.Unlock()
					job := model.jobs[nodes[3]]
					job.ready, job.status = false, "concluded"
					switch state {
					case "gone":
						delete(model.jobs, nodes[3])
					case "failed":
						job.err = "No space left on device"
					}

					return true
				}

				model.mu.Unlock()

				err := d.DeleteQcow2Snapshot("root", tt.index, tt.backingFile, func() error {
					t.Error("The layer was moved aside")
					return nil
				})

				if state == "failed" {
					require.ErrorContains(t, err, "No space left on device")
				} else {
					require.Error(t, err)
				}

				model.mu.Lock()
				defer model.mu.Unlock()
				require.Equal(t, nodes[3], model.devices["dev-root"])
				require.Contains(t, model.nodes, nodes[tt.index+1], "The replaced layer is the only complete copy")
				require.Empty(t, bug107Commands(model.commands, "blockdev-del"))
			})
		}
	}
}

// TestIssue625LeftMerges checks which block jobs a new daemon ends on a running VM.
func TestIssue625LeftMerges(t *testing.T) {
	tests := []struct {
		name      string
		job       *bug107Job
		migration bool // A failed live migration left its temporary snapshot, whose recovery has its own rules.
		ended     bool
	}{
		{name: "copying", job: &bug107Job{top: "top", base: "base", status: "running"}, ended: true},
		{name: "ready", job: &bug107Job{top: "top", base: "base", status: "ready", ready: true}, ended: true},
		{name: "pending", job: &bug107Job{top: "top", base: "base", status: "pending"}, ended: true},
		{name: "concluded", job: &bug107Job{top: "top", base: "base", status: "concluded"}},
		{name: "mirror", job: &bug107Job{status: "ready", ready: true}},
		{name: "backup", job: &bug107Job{top: "top", status: "running", backup: true}},
		{name: "migration-snapshot", job: &bug107Job{top: "top", base: "base", status: "running"}, migration: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newIssue63Fixture(t, tt.migration)
			d.expandedDevices["root"] = deviceConfig.Device{"type": "disk", "path": "/data"}
			recovery := issue503Observe(t, d, model)

			model.mu.Lock()
			model.status = "running"
			model.jobs["other-disk"] = tt.job
			model.mu.Unlock()

			d.RegisterDevices()
			if tt.migration {
				require.NoError(t, recovery.wait(t))
			}

			model.mu.Lock()
			defer model.mu.Unlock()
			cancels := slices.DeleteFunc(bug107Commands(model.commands, "block-job-cancel"), func(command bug107Command) bool { return command.Arguments.Device != "other-disk" })
			if tt.ended {
				require.Len(t, cancels, 1)
				require.NotContains(t, model.jobs, "other-disk")
			} else {
				require.Empty(t, cancels)
				require.Contains(t, model.jobs, "other-disk")
			}
		})
	}
}

// TestIssue625LeftMergeStuck checks that merges QEMU can't end, as their storage doesn't answer, neither hold up the start of the daemon for good nor keep the others waiting.
func TestIssue625LeftMergeStuck(t *testing.T) {
	d, model, _ := issue596Disk(t)
	monitor, err := d.qmpConnect()
	require.NoError(t, err)

	stuck := []string{"stuck-a", "stuck-b"}
	model.mu.Lock()
	for _, id := range append([]string{"healthy"}, stuck...) {
		model.jobs[id] = &bug107Job{top: "top", base: "base", status: "running"}
	}

	model.beforeReply = func(command bug107Command) bool {
		model.mu.Lock()
		defer model.mu.Unlock()

		// The cancellation is accepted, but the job stays busy.
		if command.Execute == "block-job-cancel" && slices.Contains(stuck, command.Arguments.Device) {
			model.jobs[command.Arguments.Device].status, model.jobs[command.Arguments.Device].err = "running", ""
		}

		return true
	}

	model.mu.Unlock()

	begin := time.Now()
	d.endLeftMerges(monitor)
	require.InDelta(t, 10, time.Since(begin).Seconds(), 5)

	model.mu.Lock()
	cancelled := []string{}
	for _, command := range bug107Commands(model.commands, "block-job-cancel") {
		cancelled = append(cancelled, command.Arguments.Device)
	}

	require.ElementsMatch(t, []string{"healthy", "stuck-a", "stuck-b"}, cancelled, "A stuck disk kept another one waiting")
	require.NotContains(t, model.jobs, "healthy")
	for _, id := range stuck {
		model.jobs[id].status = "concluded"
	}

	model.mu.Unlock()

	// The merges are still collected once they end.
	require.Eventually(t, func() bool {
		model.mu.Lock()
		defer model.mu.Unlock()
		return len(model.jobs) == 0
	}, 10*time.Second, 50*time.Millisecond)
}
