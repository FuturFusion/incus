//go:build linux && cgo && !agent

package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue599Commands gives the volumes and images of issue153Commands a size: the qcow2 metadata takes 1 MiB, an extent has 4 MiB.
const issue599Commands = `#!/bin/sh
state="$INCUS_153_DIR"
for last; do :; done
name="${last##*/}"
case "${0##*/} $*" in
	"lvs "*" lv_size "*)
		IFS= read -r value < "$state/size-$name" || exit 1
		printf '%s\n' "$value"
		exit 0
		;;
	"vgs "*)
		printf '4194304\n'
		exit 0
		;;
	"lvresize "*)
		printf 'lvresize %s %s\n' "$2" "$4" >> "$state/trace"
		[ -e "$state/fail-resize" ] || exit 0
		printf 'Insufficient free space: 64 extents needed, but only 0 available\n' >&2
		exit 5
		;;
	"qemu-img info "*" --backing-chain "*)
		separator='['
		while [ -n "$name" ]; do
			IFS= read -r value < "$state/info-$name" || exit 1
			printf '%s%s' "$separator" "$value"
			separator=', '
			name="${value#*\"backing-filename\": \"}"
			name="${name%%\"*}"
			name="${name##*/}"
		done

		printf ']\n'
		exit 0
		;;
	"qemu-img info "*)
		IFS= read -r value < "$state/info-$name" || exit 1
		printf '%s\n' "$value"
		exit 0
		;;
	"qemu-img measure "*)
		printf '{"fully-allocated": %d}\n' "$((last + 1048576))"
		exit 0
		;;
	"qemu-img "*)
		printf 'qemu-img %s %s\n' "$1" "$*" >> "$state/trace"
		exit 0
		;;
esac
` + issue153Commands

// issue599Driver finds the images of a stopped disk by their path, as no fake volume is ever active.
type issue599Driver struct {
	drivers.Driver
}

// VolumeSnapshots returns none, so that no task looks for the devices of the snapshots.
func (d *issue599Driver) VolumeSnapshots(_ drivers.Volume, _ *operations.Operation) ([]string, error) {
	return nil, nil
}

// GetVolumeDiskPath returns the path without resolving it.
func (d *issue599Driver) GetVolumeDiskPath(vol drivers.Volume) (string, error) {
	return d.GetQcow2BackingFilePath(vol)
}

// issue599Trace returns the exclusive locks and the commands that change a volume or an image, in their order.
func issue599Trace(t *testing.T, f *issue256Fixture) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
	require.NoError(t, err)

	trace := []string{}
	for _, line := range strings.Split(string(content), "\n") {
		command, args, _ := strings.Cut(line, " ")
		switch {
		case command == "lvchange" && strings.Contains(args, " -y "):
			trace = append(trace, "lock "+args[strings.LastIndex(args, " ")+1:])
		case command == "qemu-img":
			action, _, _ := strings.Cut(args, " ")
			trace = append(trace, "qemu-img "+action)
		case slices.Contains([]string{"lvresize", "lvrename", "lvremove", "live-commit"}, command):
			trace = append(trace, line)
		}
	}

	return trace
}

// TestQcow2Issue599GrowBeforeCommit checks that a snapshot's volume can hold the newer layer before anything is merged into it.
func TestQcow2Issue599GrowBeforeCommit(t *testing.T) {
	const mib = 1024 * 1024

	// The disk was grown before and after snap1: the virtual sizes are 256, 512 and 768 MiB.
	tests := []struct {
		name     string
		newest   bool // Delete snap1, whose child is the disk, rather than snap0, whose child is snap1.
		noRecord bool // Delete a VM's snapshot that lost its volume record.
		target   int  // Volume sizes in MiB.
		child    int
		noRoom   bool
		want     int
	}{
		{name: "next_snapshot", target: 260, child: 516, want: 513},
		{name: "disk", newest: true, target: 516, child: 772, want: 769},
		{name: "child_in_small_volume", target: 260, child: 260, want: 513},
		{name: "right_size", target: 516, child: 516},
		{name: "larger", target: 772, child: 516},
		{name: "no_room", newest: true, target: 516, child: 772, noRoom: true, want: 769},
		{name: "no_record", newest: true, noRecord: true, target: 516, child: 772, want: 769},
	}

	for _, tt := range tests {
		for _, running := range []bool{false, true} {
			// The layers of a running disk are found by the snapshot's record.
			if running && tt.noRecord {
				continue
			}

			t.Run(fmt.Sprintf("%s/running=%v", tt.name, running), func(t *testing.T) {
				f := issue256NewFixture(t, tt.noRecord)
				f.b.driver = &issue599Driver{Driver: f.b.driver}
				if !running {
					instance.Load = func(s *state.State, args db.InstanceArgs, p api.Project) (instance.Instance, error) {
						return &qcow2StoppedInstance{Instance: f.running}, nil
					}
				}

				snapName := "snap0"
				if tt.newest {
					snapName = "snap1"
					f.selectSnapshot(t, snapName, "")
				}

				for _, command := range []string{"lvs", "vgs", "lvresize", "qemu-img"} {
					err := os.WriteFile(filepath.Join(os.Getenv("PATH"), command), []byte(issue599Commands), 0o700)
					require.NoError(t, err)
				}

				err := os.WriteFile(filepath.Join(os.Getenv("PATH"), "btrfs"), []byte(issue585Btrfs), 0o700)
				require.NoError(t, err)

				write := func(name string, value string) {
					err := os.WriteFile(filepath.Join(f.d.dir, name), []byte(value+"\n"), 0o600)
					require.NoError(t, err)
				}

				backing := ""
				for i, name := range []string{"/snap0", "/snap1", ""} {
					path, err := f.b.driver.GetQcow2BackingFilePath(f.b.GetVolume(f.vol.Type(), f.vol.ContentType(), f.vol.Name()+name, nil))
					require.NoError(t, err)

					// The disk no longer has a bitmap that its newest snapshot still holds, so an offline merge removes it.
					bitmaps := "[]"
					if tt.newest && name == "/snap1" {
						bitmaps = `[{"name": "old"}]`
					}

					write("info-"+filepath.Base(path), fmt.Sprintf(`{"virtual-size": %d, "backing-filename": %q, "format-specific": {"data": {"bitmaps": %s}}}`, (i+1)*256*mib, backing, bitmaps))
					backing = path
				}

				target, child, aside := f.paths[0], f.paths[1], f.paths[2]
				write("size-"+filepath.Base(target), strconv.Itoa(tt.target*mib))
				write("size-"+filepath.Base(child), strconv.Itoa(tt.child*mib))
				if tt.noRoom {
					write("fail-resize", "")
				}

				markers := f.markers(t)
				if tt.noRecord {
					err = VolumeDBDelete(f.b, api.ProjectDefaultName, "vm1/"+snapName, drivers.VolumeTypeVM)
					require.NoError(t, err)

					err = f.b.DeleteInstanceSnapshot(&issue153Instance{name: "vm1/" + snapName}, false, nil)
				} else {
					err = f.b.DeleteCustomVolumeSnapshot(api.ProjectDefaultName, "vol/"+snapName, nil)
				}

				want := []string{}
				if tt.want > 0 {
					want = append(want, fmt.Sprintf("lvresize %db %s", tt.want*mib, target))
				}

				locks := []string{"lock " + target, "lock " + child}
				moveAside := "lvrename " + child + " " + aside
				replace := []string{"lvrename " + target + " " + child, "lvremove -f " + aside}
				switch {
				case tt.noRoom:
					require.ErrorContains(t, err, "Insufficient free space")
					require.Equal(t, markers, f.markers(t))

					_, err = VolumeDBGet(f.b, api.ProjectDefaultName, "vol/"+snapName, drivers.VolumeTypeCustom)
					require.NoError(t, err)
				case running:
					require.NoError(t, err)
					want = slices.Concat(want, locks, []string{moveAside, "live-commit"}, replace)
				default:
					require.NoError(t, err)
					merge := []string{"qemu-img commit"}
					if tt.newest {
						merge = []string{"qemu-img bitmap", "qemu-img commit"}
					}

					want = slices.Concat(want, locks, merge, locks, []string{moveAside}, replace)
				}

				require.Equal(t, want, issue599Trace(t, f))
			})
		}
	}
}
