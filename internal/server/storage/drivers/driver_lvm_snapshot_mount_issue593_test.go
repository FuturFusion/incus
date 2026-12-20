package drivers

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue593FakeLVCreate records its arguments and fails.
const issue593FakeLVCreate = `#!/bin/sh
echo "$*" >> "${INCUS_LVM_TEST_DIR}/lvcreate-calls"
echo "failed to find logical volume: injected lvcreate failure" >&2
exit 5
`

// issue593KernelLVCreate copies the origin's image like LVM does, which freezes a mounted ext4 or XFS filesystem but not btrfs.
const issue593KernelLVCreate = `#!/bin/sh
set -e
if [ -e "${INCUS_LVM_TEST_DIR}/freeze" ]; then
	"${ISSUE593_FSFREEZE}" --freeze "${ISSUE593_ORIGIN_PATH}"
	trap '"${ISSUE593_FSFREEZE}" --unfreeze "${ISSUE593_ORIGIN_PATH}" || exit 1' EXIT
fi

"${ISSUE593_CP}" "${INCUS_LVM_TEST_DIR}/origin.img" "${INCUS_LVM_TEST_DIR}/snapshot.img"
`

// issue593KernelLVChange applies and records permission changes unless told to refuse them, and ignores activations.
const issue593KernelLVChange = `#!/bin/sh
if [ "$1" != "--permission" ]; then
	exit 0
fi

if [ -e "${INCUS_LVM_TEST_DIR}/refuse" ]; then
	exit 5
fi

echo "$*" >> "${INCUS_LVM_TEST_DIR}/lvchange-calls"
mode=--setro
if [ "$2" = "rw" ]; then
	mode=--setrw
fi

exec "${ISSUE593_BLOCKDEV}" "$mode" "${ISSUE593_SNAPSHOT_DEVICE}"
`

// issue593KernelLVDisplay reports the loop device that stands for a logical volume.
const issue593KernelLVDisplay = `#!/bin/sh
for lv in "$@"; do
	:
done

IFS= read -r number < "${INCUS_LVM_TEST_DIR}/device-${lv#vg/}"
echo "  $lv:vg:3:1:1:1:0:-1:0:0:-1:$number"
`

// issue593KernelLVS reports the temporary volume of a thin pool as missing, and an unrelated snapshot of that name otherwise.
const issue593KernelLVS = `#!/bin/sh
if [ ! -e "${INCUS_LVM_TEST_DIR}/thin" ]; then
	exit 0
fi

echo "  Failed to find logical volume" >&2
exit 5
`

// issue593Calls returns the recorded calls of a fake command.
func issue593Calls(t *testing.T, f *fakeLVM, name string) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(f.dir, name+"-calls"))
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(t, err)

	return strings.Split(strings.TrimSpace(string(content)), "\n")
}

// TestIssue593LVMSnapshotMount checks that only thin pools are asked for a snapshot of a snapshot.
func TestIssue593LVMSnapshotMount(t *testing.T) {
	nested := "-n containers_c1-snap0.incustmp -s vg/containers_c1-snap0 --setactivationskip y -prw"
	rows := []struct {
		fs       string
		cluster  bool
		thin     bool
		want     []string
		activate []string
	}{
		{fs: "ext4", activate: []string{"y vg/containers_c1"}},
		{fs: "xfs", activate: []string{"y vg/containers_c1"}},
		{fs: "btrfs", activate: []string{"y vg/containers_c1"}},
		{fs: "ext4", cluster: true, activate: []string{"ey vg/containers_c1"}},
		{fs: "xfs", cluster: true, activate: []string{"ey vg/containers_c1"}},
		{fs: "btrfs", cluster: true, activate: []string{"ey vg/containers_c1"}},
		{fs: "ext4", thin: true, activate: []string{"y vg/containers_c1-snap0"}},
		{fs: "xfs", thin: true, want: []string{nested}},
		{fs: "btrfs", thin: true, want: []string{nested}},
	}

	for _, row := range rows {
		t.Run(fmt.Sprintf("%s-cluster=%t-thin=%t", row.fs, row.cluster, row.thin), func(t *testing.T) {
			t.Setenv("INCUS_DIR", t.TempDir())
			require.NoError(t, os.MkdirAll(GetVolumeMountPath("pool", VolumeTypeContainer, "c1/"), 0o700))
			f := newFakeLVM(t, "-1:-1")
			require.NoError(t, os.WriteFile(filepath.Join(f.dir, "lvcreate"), []byte(issue593FakeLVCreate), 0o700))

			d := newTestLVM(row.cluster, map[string]string{"lvm.use_thinpool": strconv.FormatBool(row.thin)}, logger.Log)
			snapVol, _ := testLVMVolume{volType: VolumeTypeContainer, contentType: ContentTypeFS, name: "c1/snap0", config: map[string]string{"block.filesystem": row.fs}}.newVolume(d)

			// The volume never becomes active, so nothing is mounted.
			err := d.MountVolumeSnapshot(snapVol, nil)
			require.Equal(t, row.want, issue593Calls(t, f, "lvcreate"))
			require.Equal(t, row.activate, f.requests(t))
			if row.want == nil {
				require.ErrorIs(t, err, os.ErrNotExist)
			} else {
				require.ErrorContains(t, err, "injected lvcreate failure")
			}
		})
	}
}

// TestIssue593LVMSnapshotKernel checks snapshots of real filesystems on loop devices, which stand for the logical volumes.
func TestIssue593LVMSnapshotKernel(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting needs root")
	}

	replay := []string{"--permission rw vg/containers_%s-snap0", "--permission r vg/containers_%s-snap0"}
	rows := []struct {
		fs      string
		state   string
		cluster bool
		thin    bool
		want    []string
	}{
		{fs: "ext4", state: "stopped"},
		{fs: "ext4", state: "running"},
		{fs: "ext4", state: "crashed", want: replay},
		{fs: "ext4", state: "crashed", cluster: true, want: replay},
		{fs: "ext4", state: "crashed", thin: true, want: replay},
		{fs: "xfs", state: "stopped"},
		{fs: "xfs", state: "running", want: replay},
		{fs: "xfs", state: "crashed", want: replay},
		{fs: "btrfs", state: "stopped"},
		{fs: "btrfs", state: "running"},
		{fs: "btrfs", state: "crashed", want: replay},
	}

	for _, row := range rows {
		t.Run(fmt.Sprintf("%s-%s-cluster=%t-thin=%t", row.fs, row.state, row.cluster, row.thin), func(t *testing.T) {
			tools := map[string]string{}
			for _, tool := range []string{"blockdev", "cp", "fsfreeze", "losetup", "mkfs." + row.fs} {
				path, err := exec.LookPath(tool)
				if err != nil {
					t.Skipf("No %s", tool)
				}

				tools[tool] = path
			}

			run := func(tool string, args ...string) string {
				output, err := exec.Command(tools[tool], args...).CombinedOutput()
				require.NoError(t, err, string(output))

				return strings.TrimSpace(string(output))
			}

			t.Setenv("INCUS_DIR", t.TempDir())
			f := newFakeLVM(t, "-1:-1")
			for name, script := range map[string]string{"lvchange": issue593KernelLVChange, "lvcreate": issue593KernelLVCreate, "lvdisplay": issue593KernelLVDisplay, "lvs": issue593KernelLVS} {
				require.NoError(t, os.WriteFile(filepath.Join(f.dir, name), []byte(script), 0o700))
			}

			if row.thin {
				f.setFlag(t, "thin")
			}

			d := newTestLVM(row.cluster, map[string]string{"lvm.use_thinpool": strconv.FormatBool(row.thin)}, logger.Log)
			name := fmt.Sprintf("%s%s%t%t", row.fs, row.state, row.cluster, row.thin)
			config := map[string]string{"block.filesystem": row.fs, "block.mount_options": "discard"}
			vol, _ := testLVMVolume{volType: VolumeTypeContainer, contentType: ContentTypeFS, name: name, config: config}.newVolume(d)
			snapVol, err := vol.NewSnapshot("snap0")
			require.NoError(t, err)

			originPath, snapPath := vol.MountPath(), snapVol.MountPath()
			require.NoError(t, os.MkdirAll(originPath, 0o700))
			require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Dir(snapPath)), 0o700))
			t.Cleanup(func() {
				_ = unix.Unmount(snapPath, unix.MNT_DETACH)
				_ = unix.Unmount(originPath, unix.MNT_DETACH)
			})

			// attach returns a loop device for an image and makes it the device of a logical volume.
			attach := func(image string, lv string) string {
				device := run("losetup", "--find", "--show", filepath.Join(f.dir, image))
				t.Cleanup(func() {
					_ = unix.Unmount(snapPath, unix.MNT_DETACH)
					_ = unix.Unmount(originPath, unix.MNT_DETACH)

					// The read-only flag would outlive the loop device.
					assert.NoError(t, exec.Command(tools["blockdev"], "--setrw", device).Run())
					assert.NoError(t, exec.Command(tools["losetup"], "--detach", device).Run())
				})

				number, err := os.ReadFile(filepath.Join("/sys/class/block", filepath.Base(device), "dev"))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(f.dir, "device-"+lv), number, 0o600))

				return device
			}

			mountOrigin := func(device string) {
				require.NoError(t, TryMount(device, originPath, row.fs, 0, ""))
			}

			write := func(file string, sync bool) {
				handle, err := os.Create(filepath.Join(originPath, file))
				require.NoError(t, err)
				_, err = handle.WriteString(file)
				require.NoError(t, err)
				if sync {
					require.NoError(t, handle.Sync())
				}

				require.NoError(t, handle.Close())
			}

			require.NoError(t, os.WriteFile(filepath.Join(f.dir, "origin.img"), nil, 0o600))
			require.NoError(t, os.Truncate(filepath.Join(f.dir, "origin.img"), 320<<20))
			run("mkfs."+row.fs, "-q", filepath.Join(f.dir, "origin.img"))
			origin := attach("origin.img", "containers_"+name)
			mountOrigin(origin)
			write("synced", false)
			require.NoError(t, linux.SyncFS(originPath))

			t.Setenv("ISSUE593_CP", tools["cp"])
			t.Setenv("ISSUE593_FSFREEZE", tools["fsfreeze"])
			t.Setenv("ISSUE593_BLOCKDEV", tools["blockdev"])
			t.Setenv("ISSUE593_ORIGIN_PATH", originPath)

			files := []string{"synced"}
			switch row.state {
			case "stopped":
				require.NoError(t, unix.Unmount(originPath, 0))
			case "running":
				files = append(files, "unsynced")
				write("unsynced", false)
				if row.fs != "btrfs" {
					f.setFlag(t, "freeze")
				}

			case "crashed":
				files = append(files, "fsynced")
				write("fsynced", true)
				run("cp", filepath.Join(f.dir, "origin.img"), filepath.Join(f.dir, "crashed.img"))
				require.NoError(t, unix.Unmount(originPath, 0))

				// Late writes of the unmount must not reach the crashed image, so it gets its own device.
				require.NoError(t, os.Rename(filepath.Join(f.dir, "crashed.img"), filepath.Join(f.dir, "origin.img")))
				origin = attach("origin.img", "containers_"+name)
			}

			require.NoError(t, d.CreateVolumeSnapshot(snapVol, nil))
			t.Setenv("ISSUE593_SNAPSHOT_DEVICE", attach("snapshot.img", "containers_"+name+"-snap0"))
			run("blockdev", "--setro", os.Getenv("ISSUE593_SNAPSHOT_DEVICE"))
			if row.state != "running" {
				mountOrigin(origin)
			}

			write("later", true)

			var want []string
			for _, call := range row.want {
				want = append(want, fmt.Sprintf(call, name))
			}

			// A refused permission change fails the mount.
			if want != nil {
				f.setFlag(t, "refuse")
				require.ErrorContains(t, d.MountVolumeSnapshot(snapVol, nil), "writable")
				require.False(t, linux.IsMountPoint(snapPath))
				require.NoError(t, os.Remove(filepath.Join(f.dir, "refuse")))
			}

			// Only the first mount may need a replay.
			for range 2 {
				require.NoError(t, d.MountVolumeSnapshot(snapVol, nil))
				for _, file := range files {
					content, err := os.ReadFile(filepath.Join(snapPath, file))
					require.NoError(t, err)
					require.Equal(t, file, string(content))
				}

				require.NoFileExists(t, filepath.Join(snapPath, "later"))
				require.ErrorIs(t, os.WriteFile(filepath.Join(snapPath, "synced"), nil, 0o600), unix.EROFS)
				require.Equal(t, "1", run("blockdev", "--getro", os.Getenv("ISSUE593_SNAPSHOT_DEVICE")))
				require.Equal(t, want, issue593Calls(t, f, "lvchange"))

				_, err = d.UnmountVolumeSnapshot(snapVol, nil)
				require.NoError(t, err)
				require.False(t, linux.IsMountPoint(snapPath))
			}
		})
	}
}
