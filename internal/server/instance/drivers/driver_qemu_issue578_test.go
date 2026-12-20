package drivers

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIssue578DeleteSnapshotBackingFile checks that deleting a snapshot names the merged layer for the layer above it, as
// QEMU crashes on the name it generates itself once ten older layers are below.
func TestIssue578DeleteSnapshotBackingFile(t *testing.T) {
	const name = "/dev/vg/containers_vm.block-snap12"

	tests := []struct {
		name        string
		index       int    // The position of the deleted snapshot in the chain, oldest first.
		backingFile string // The name the caller gives.
		refused     bool
	}{
		{name: "intermediate", index: 10, backingFile: name},
		{name: "oldest", index: 0, backingFile: name},
		{name: "newest", index: 11},
		{name: "intermediate-without-name", index: 10, refused: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			root := d.blockNodeName("root")

			// The instance was started with five snapshots and took seven more since.
			chain := []string{}
			for i := 4; i >= 0; i-- {
				chain = append(chain, qcow2BackingName(root, i))
			}

			chain = append(chain, root)
			for i := range 7 {
				chain = append(chain, qcow2OverlayName(root, i))
			}

			head := chain[len(chain)-1]

			model.mu.Lock()
			for i, node := range chain {
				layer := model.addDisk(node, "host_device")
				if i > 0 {
					layer.backing = chain[i-1]
				}
			}

			model.devices = map[string]string{"dev-root": head}
			model.normalize()

			// A persistent bitmap on every layer makes the delete repair and carry what it may touch.
			for _, node := range chain {
				issue61Bitmap(model.nodes[node], "b0", 65536, true, true)
			}

			boundary := len(model.commands)
			model.mu.Unlock()

			err := d.DeleteQcow2Snapshot("root", tt.index, tt.backingFile, nil)

			model.mu.Lock()
			defer model.mu.Unlock()
			commands := model.commands[boundary:]

			if tt.refused {
				require.ErrorContains(t, err, "gained a newer layer, retry")
				for _, command := range []string{"block-commit", "transaction", "blockdev-reopen", "blockdev-del", "change-backing-file"} {
					require.Empty(t, bug107Commands(commands, command), command)
				}

				return
			}

			require.NoError(t, err)

			commits := bug107Commands(commands, "block-commit")
			require.Len(t, commits, 1)
			commit := commits[0].Arguments
			require.Equal(t, []string{head, chain[tt.index+1], chain[tt.index]}, []string{commit.Device, commit.Top, commit.Base})

			if tt.backingFile == "" {
				// QEMU refuses even an empty name for the active layer.
				require.Nil(t, commit.BackingFile)
			} else {
				require.NotNil(t, commit.BackingFile, "QEMU would generate the name of the merged layer itself")
				require.Equal(t, tt.backingFile, *commit.BackingFile)

				// The merged layer gets flushed before the caller renames its volume, and its name is recorded already.
				changes := []string{}
				for _, command := range commands {
					if !strings.HasPrefix(command.Execute, "query-") && command.Execute != "ringbuf-read" {
						changes = append(changes, command.Execute)
					}
				}

				require.Equal(t, []string{"blockdev-reopen", "block-commit", "job-dismiss", "blockdev-reopen", "blockdev-del"}, changes)
				for _, reopen := range bug107Commands(commands, "blockdev-reopen") {
					require.Len(t, reopen.Arguments.Options, 1)
					require.Equal(t, commit.Base, reopen.Arguments.Options[0]["node-name"])
				}
			}
		})
	}
}
