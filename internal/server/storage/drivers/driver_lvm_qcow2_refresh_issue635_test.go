package drivers

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// issue635QemuImg answers "info" from a per-image backing file and records every "rebase", which also changes that file.
// It takes the image as a path or as the file name in --image-opts, and like QEMU it refuses options for a missing backing file.
const issue635QemuImg = `#!/bin/sh
set -eu
state="$INCUS_LVM_QCOW2_COPY_STATE"
last=
for arg in "$@"; do
	last="$arg"
done

opts=
case "$last" in
	driver=qcow2,file.filename=*)
		opts="$last"
		last="${last#driver=qcow2,file.filename=}"
		last="${last%%,*}"
		;;
esac

lv="${last##*/}"
[ -s "$state/lv-$lv" ] || { printf 'Inactive qcow2 layer\n' >&2; exit 1; }
IFS= read -r fail < "$state/fail-info" || true
backing=
if [ -f "$state/backing-$lv" ]; then
	IFS= read -r backing < "$state/backing-$lv" || true
fi

case "$1" in
	info)
		[ "$last" != "$fail" ] || { printf 'Image is corrupt\n' >&2; exit 1; }
		printf '{"virtual-size":1048576,"filename":"%s","format":"qcow2","backing-filename":"%s"}\n' "$last" "$backing"
		;;
	rebase)
		case "$opts" in
			*,backing.*)
				[ -n "$backing" ] || { printf 'A block device must be specified for "file"\n' >&2; exit 1; }
				;;
		esac

		printf '%s\n' "$*" >> "$state/qemu"
		new=
		prev=
		for arg in "$@"; do
			if [ "$prev" = "-b" ]; then
				new="$arg"
			fi

			prev="$arg"
		done

		printf '%s\n' "$new" > "$state/backing-$lv"
		;;
	*) exit 1 ;;
esac
`

// issue635Chain is a fake LVM volume group whose images name the backing files given in the test.
type issue635Chain struct {
	t   *testing.T
	d   *lvm
	dir string
}

// newIssue635Chain creates the fake commands and the logical volumes, all inactive.
func newIssue635Chain(t *testing.T, volType VolumeType, lvs []string) *issue635Chain {
	t.Helper()

	entries, err := os.ReadDir("/sys/dev/block")
	require.NoError(t, err)
	require.NotEmpty(t, entries, "An existing block device number is required for fake active LVs")

	// Virtual devices come and go with other tests, so a disk is taken when there is one.
	devnum := entries[0].Name()
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/sys/dev/block", entry.Name()))
		if err == nil && !strings.Contains(target, "/virtual/") {
			devnum = entry.Name()
			break
		}
	}

	dir := t.TempDir()
	for _, command := range []string{"lvs", "lvdisplay", "lvchange"} {
		err := os.WriteFile(filepath.Join(dir, command), []byte(qcow2CopyCommands), 0o755)
		require.NoError(t, err)
	}

	err = os.WriteFile(filepath.Join(dir, "qemu-img"), []byte(issue635QemuImg), 0o755)
	require.NoError(t, err)

	t.Setenv("INCUS_LVM_QCOW2_COPY_STATE", dir)
	t.Setenv("PATH", dir)

	c := &issue635Chain{t: t, d: newTestLVM(true, nil, logger.Log), dir: dir}
	names := []string{}
	for _, name := range lvs {
		lvName := filepath.Base(c.d.lvmPath("vg", volType, ContentTypeBlock, name))
		names = append(names, lvName)
		err := os.WriteFile(filepath.Join(dir, "lv-"+lvName), nil, 0o644)
		require.NoError(t, err)
	}

	files := map[string]string{
		"devnum":    devnum + "\n",
		"lv-names":  strings.Join(names, "\n") + "\n",
		"events":    "",
		"fail-info": "\n",
	}

	for name, contents := range files {
		err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o644)
		require.NoError(t, err)
	}

	return c
}

// path returns the device path of a logical volume.
func (c *issue635Chain) path(volType VolumeType, name string) string {
	return filepath.Join("/dev", c.d.lvmPath("vg", volType, ContentTypeBlock, name))
}

// setBacking makes the image of a logical volume name the given backing file.
func (c *issue635Chain) setBacking(volType VolumeType, name string, backing string) {
	lvName := filepath.Base(c.d.lvmPath("vg", volType, ContentTypeBlock, name))
	err := os.WriteFile(filepath.Join(c.dir, "backing-"+lvName), []byte(backing+"\n"), 0o644)
	require.NoError(c.t, err)
}

// rebases returns the recorded qemu-img rebase commands.
func (c *issue635Chain) rebases() []string {
	data, err := os.ReadFile(filepath.Join(c.dir, "qemu"))
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(c.t, err)
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// issue635SafeRebase returns the command that keeps the contents of a head whose old backing file a running instance can hold.
func issue635SafeRebase(base string, head string) string {
	return "rebase -b " + base + " -F qcow2 --image-opts driver=qcow2,file.filename=" + head + ",backing.driver=qcow2,backing.force-share=on"
}

// TestLVMQcow2RefreshKeepsOwnSnapshots checks where the head of a refreshed volume goes when the target's snapshots are its own.
func TestLVMQcow2RefreshKeepsOwnSnapshots(t *testing.T) {
	cases := []struct {
		name    string
		volType VolumeType
		lvs     []string
		backing map[string]string // Backing file of each image after the copy, by volume name; "src@x" is the source's snapshot x, "dst@x" the target's.
		keepOwn bool
		base    string // The target's snapshot the head was on before the copy.
		want    []string
	}{
		{
			name:    "source_without_snapshots",
			volType: VolumeTypeCustom,
			lvs:     []string{"src", "dst/night1", "dst"},
			keepOwn: true,
			base:    "night1",
			want:    []string{"rebase -b {dst@night1} -F qcow2 --image-opts driver=qcow2,file.filename={dst}"},
		},
		{
			name:    "source_snapshot_unknown_to_target",
			volType: VolumeTypeCustom,
			lvs:     []string{"src/a0", "src", "dst/night1", "dst"},
			backing: map[string]string{"src": "src@a0", "dst": "src@a0"},
			keepOwn: true,
			base:    "night1",
			want:    []string{"rebase -b {dst@night1} -F qcow2 --image-opts driver=qcow2,file.filename={dst},backing.driver=qcow2,backing.force-share=on"},
		},
		{
			name:    "own_snapshot_of_the_same_name",
			volType: VolumeTypeCustom,
			lvs:     []string{"src/snap0", "src", "dst/snap0", "dst"},
			backing: map[string]string{"src": "src@snap0", "dst": "src@snap0"},
			keepOwn: true,
			base:    "snap0",
			want:    []string{"rebase -b {dst@snap0} -F qcow2 --image-opts driver=qcow2,file.filename={dst},backing.driver=qcow2,backing.force-share=on"},
		},
		{
			name:    "own_snapshot_of_the_same_name_below_the_base",
			volType: VolumeTypeCustom,
			lvs:     []string{"src/snap0", "src", "dst/snap0", "dst/night2", "dst"},
			backing: map[string]string{"src": "src@snap0", "dst@night2": "dst@snap0", "dst": "src@snap0"},
			keepOwn: true,
			base:    "night2",
			want:    []string{"rebase -b {dst@night2} -F qcow2 --image-opts driver=qcow2,file.filename={dst},backing.driver=qcow2,backing.force-share=on"},
		},
		{
			name:    "vm_source_without_snapshots",
			volType: VolumeTypeVM,
			lvs:     []string{"src", "dst/night1", "dst"},
			keepOwn: true,
			base:    "night1",
			want:    []string{"rebase -b {dst@night1} -F qcow2 --image-opts driver=qcow2,file.filename={dst}"},
		},
		{
			name:    "head_on_no_snapshot_before",
			volType: VolumeTypeCustom,
			lvs:     []string{"src/snap0", "src", "dst/snap0", "dst"},
			backing: map[string]string{"src": "src@snap0", "dst": "src@snap0"},
			keepOwn: true,
			want:    []string{"rebase -b  --image-opts driver=qcow2,file.filename={dst},backing.driver=qcow2,backing.force-share=on"},
		},
		{
			name:    "head_on_no_snapshot_before_and_after",
			volType: VolumeTypeCustom,
			lvs:     []string{"src", "dst/snap0", "dst"},
			keepOwn: true,
		},
		{
			name:    "copy",
			volType: VolumeTypeCustom,
			lvs:     []string{"src/snap0", "src", "dst/snap0", "dst"},
			backing: map[string]string{"src": "src@snap0", "dst": "src@snap0"},
			want:    []string{"rebase -u -b {dst@snap0} -F qcow2 {dst}"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newIssue635Chain(t, tc.volType, tc.lvs)
			resolve := func(ref string) string {
				name := strings.ReplaceAll(ref, "@", "/")
				return c.path(tc.volType, name)
			}

			for image, base := range tc.backing {
				c.setBacking(tc.volType, strings.ReplaceAll(image, "@", "/"), resolve(base))
			}

			base := ""
			if tc.base != "" {
				base = resolve("dst@" + tc.base)
			}

			vol := NewVolume(c.d, c.d.name, tc.volType, ContentTypeBlock, "dst", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
			srcVol := NewVolume(c.d, c.d.name, tc.volType, ContentTypeBlock, "src", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
			err := c.d.qcow2FixCopiedChain(vol, srcVol, tc.keepOwn, base, nil)
			require.NoError(t, err)

			want := []string{}
			for _, line := range tc.want {
				want = append(want, regexp.MustCompile(`{[^}]*}`).ReplaceAllStringFunc(line, func(ref string) string {
					return resolve(strings.Trim(ref, "{}"))
				}))
			}

			got := c.rebases()
			if len(want) == 0 {
				require.Empty(t, got)
				return
			}

			require.Equal(t, want, got)
		})
	}
}

// TestLVMQcow2RefreshBase checks which of the target's snapshots its head goes back on.
func TestLVMQcow2RefreshBase(t *testing.T) {
	p := func(c *issue635Chain, name string) string {
		return c.path(VolumeTypeCustom, name)
	}

	cases := []struct {
		name       string
		lvs        []string
		backing    map[string]string // Backing file of each image before the copy, by volume name.
		unreadable bool              // An interrupted copy left a head qemu-img can't open.
		onlyTip    bool              // The refresh is from one of the volume's own snapshots.
		want       string
	}{
		{name: "no_snapshot", lvs: []string{"dst"}},
		{name: "on_its_snapshot", lvs: []string{"dst/snap0", "dst/night2", "dst"}, backing: map[string]string{"dst/night2": "dst/snap0", "dst": "dst/night2"}, want: "dst/night2"},
		{name: "on_an_older_snapshot", lvs: []string{"dst/snap0", "dst/night2", "dst"}, backing: map[string]string{"dst/snap0": "dst/night2", "dst": "dst/snap0"}, want: "dst/snap0"},
		{name: "interrupted_refresh", lvs: []string{"src/snap0", "dst/snap0", "dst/night2", "dst"}, backing: map[string]string{"dst/night2": "dst/snap0", "dst": "src/snap0"}, want: "dst/night2"},
		{name: "older_build", lvs: []string{"dst/night1", "dst"}, want: "dst/night1"},
		{name: "old_name", lvs: []string{"dst/night1", "dst"}, backing: map[string]string{"dst": "old/night1"}, want: "dst/night1"},
		{name: "two_histories", lvs: []string{"dst/night1", "dst/snap0", "dst/night2", "dst"}, backing: map[string]string{"dst/night2": "dst/snap0"}},
		{name: "unreadable_head", lvs: []string{"dst/snap0", "dst/night2", "dst"}, backing: map[string]string{"dst/night2": "dst/snap0"}, unreadable: true, want: "dst/night2"},
		{name: "own_source_on_its_snapshot", lvs: []string{"dst/snap0", "dst/snap1", "dst"}, backing: map[string]string{"dst/snap1": "dst/snap0", "dst": "dst/snap1"}, onlyTip: true, want: "dst/snap1"},
		{name: "own_source_interrupted", lvs: []string{"dst/snap0", "dst/snap1", "dst"}, backing: map[string]string{"dst/snap1": "dst/snap0", "dst": "dst/snap0"}, onlyTip: true, want: "dst/snap1"},
		{name: "own_source_two_histories", lvs: []string{"dst/night1", "dst/snap0", "dst/snap1", "dst"}, backing: map[string]string{"dst/snap1": "dst/snap0", "dst": "dst/snap0"}, onlyTip: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newIssue635Chain(t, VolumeTypeCustom, tc.lvs)
			for image, base := range tc.backing {
				c.setBacking(VolumeTypeCustom, image, p(c, base))
			}

			if tc.unreadable {
				err := os.WriteFile(filepath.Join(c.dir, "fail-info"), []byte(p(c, "dst")+"\n"), 0o644)
				require.NoError(t, err)
			}

			vol := NewVolume(c.d, c.d.name, VolumeTypeCustom, ContentTypeBlock, "dst", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
			base, err := c.d.qcow2RefreshBase(vol, tc.onlyTip, nil)
			require.NoError(t, err)
			if tc.want == "" {
				require.Empty(t, base)
				return
			}

			require.Equal(t, p(c, tc.want), base)
		})
	}
}

// TestLVMQcow2RefreshOrder checks that a refresh finds the head's snapshot before the copy replaces its header, and only without reconciled snapshots.
func TestLVMQcow2RefreshOrder(t *testing.T) {
	for _, reconciled := range []bool{false, true} {
		t.Run(fmt.Sprintf("reconciled_%t", reconciled), func(t *testing.T) {
			// Two separate histories: only the head's own header tells that it sits on night1.
			c := newIssue635Chain(t, VolumeTypeCustom, []string{"src/night1", "src", "dst/night1", "dst/snap0", "dst/night2", "dst"})
			srcNight1 := c.path(VolumeTypeCustom, "src/night1")
			c.setBacking(VolumeTypeCustom, "src", srcNight1)
			c.setBacking(VolumeTypeCustom, "dst/night2", c.path(VolumeTypeCustom, "dst/snap0"))
			c.setBacking(VolumeTypeCustom, "dst", c.path(VolumeTypeCustom, "dst/night1"))

			vol := NewVolume(c.d, c.d.name, VolumeTypeCustom, ContentTypeBlock, "dst", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
			vol.SetSnapshotsReconciled(reconciled)
			srcVol := NewVolume(c.d, c.d.name, VolumeTypeCustom, ContentTypeBlock, "src", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
			err := c.d.qcow2Refresh(vol, srcVol, func() error {
				// The copy gives the head the source's header.
				c.setBacking(VolumeTypeCustom, "dst", srcNight1)
				return nil
			}, nil)
			require.NoError(t, err)

			head := c.path(VolumeTypeCustom, "dst")
			want := issue635SafeRebase(c.path(VolumeTypeCustom, "dst/night1"), head)
			if reconciled {
				want = "rebase -u -b " + c.path(VolumeTypeCustom, "dst/night1") + " -F qcow2 " + head
			}

			require.Equal(t, []string{want}, c.rebases())
		})
	}
}

// TestLVMQcow2RefreshOwnSnapshot checks a retried refresh of a volume from its own snapshot, whose header names an older one.
func TestLVMQcow2RefreshOwnSnapshot(t *testing.T) {
	c := newIssue635Chain(t, VolumeTypeCustom, []string{"dst/snap0", "dst/snap1", "dst"})
	snap0 := c.path(VolumeTypeCustom, "dst/snap0")
	snap1 := c.path(VolumeTypeCustom, "dst/snap1")
	c.setBacking(VolumeTypeCustom, "dst/snap1", snap0)

	// An interrupted attempt already gave the head the header of snap1.
	c.setBacking(VolumeTypeCustom, "dst", snap0)

	vol := NewVolume(c.d, c.d.name, VolumeTypeCustom, ContentTypeBlock, "dst", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
	srcVol := NewVolume(c.d, c.d.name, VolumeTypeCustom, ContentTypeBlock, "dst/snap1", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
	err := c.d.qcow2Refresh(vol, srcVol, func() error { return nil }, nil)
	require.NoError(t, err)
	require.Equal(t, []string{issue635SafeRebase(snap1, c.path(VolumeTypeCustom, "dst"))}, c.rebases())
}

// TestLVMQcow2RefreshForeignSource checks that a copied head naming no snapshot of its source is refused, not merged.
func TestLVMQcow2RefreshForeignSource(t *testing.T) {
	c := newIssue635Chain(t, VolumeTypeCustom, []string{"other/snap0", "src/snap0", "src", "dst/night1", "dst"})
	vol := NewVolume(c.d, c.d.name, VolumeTypeCustom, ContentTypeBlock, "dst", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)
	srcVol := NewVolume(c.d, c.d.name, VolumeTypeCustom, ContentTypeBlock, "src", map[string]string{"block.type": BlockVolumeTypeQcow2}, c.d.config)

	// Another volume's snapshot, and a namesake of the source's snapshot in another volume group.
	for _, backing := range []string{c.path(VolumeTypeCustom, "other/snap0"), "/dev/other/" + filepath.Base(c.path(VolumeTypeCustom, "src/snap0"))} {
		c.setBacking(VolumeTypeCustom, "dst", backing)
		for _, base := range []string{"", c.path(VolumeTypeCustom, "dst/night1")} {
			err := c.d.qcow2FixCopiedChain(vol, srcVol, true, base, nil)
			require.EqualError(t, err, `Unexpected backing file "`+backing+`" for volume "dst"`)
		}
	}

	require.Empty(t, c.rebases())
}

// TestQcow2RebaseSafeKeepsContents checks that a safe rebase keeps an image's contents, zeros included, on a backing file with other data.
func TestQcow2RebaseSafeKeepsContents(t *testing.T) {
	for _, tool := range []string{"qemu-img", "qemu-io"} {
		_, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s is needed", tool)
		}
	}

	run := func(args ...string) {
		t.Helper()

		out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
		require.NoErrorf(t, err, "%s: %s", strings.Join(args, " "), out)
		require.NotContains(t, string(out), "Pattern verification failed", strings.Join(args, " "))
	}

	dir := t.TempDir()
	oldBase := filepath.Join(dir, "old")
	newBase := filepath.Join(dir, "new")
	head := filepath.Join(dir, "head")
	before := filepath.Join(dir, "before.raw")
	run("qemu-img", "create", "-q", "-f", "qcow2", oldBase, "4M")
	run("qemu-io", "-f", "qcow2", "-c", "write -P 1 0 2M", oldBase)
	run("qemu-img", "create", "-q", "-f", "qcow2", newBase, "4M")
	run("qemu-io", "-f", "qcow2", "-c", "write -P 50 0 4M", newBase)
	run("qemu-img", "create", "-q", "-f", "qcow2", "-b", oldBase, "-F", "qcow2", head, "4M")

	// Written zeros at 1M, zeros the old backing doesn't hold at 2M, the head's own data at 3M.
	run("qemu-io", "-f", "qcow2", "-c", "write -z 1M 1M", "-c", "write -P 2 3M 1M", head)
	run("qemu-img", "convert", "-f", "qcow2", "-O", "raw", head, before)

	err := Qcow2RebaseSafe(head, newBase)
	require.NoError(t, err)

	info, err := Qcow2Info(head)
	require.NoError(t, err)
	require.Equal(t, newBase, info.BackingFilename)

	run("qemu-img", "compare", "-f", "qcow2", "-F", "raw", head, before)
	run("qemu-io", "-r", "-f", "qcow2", "-c", "read -P 1 0 1M", "-c", "read -P 0 1M 2M", "-c", "read -P 2 3M 1M", head)
}

// TestQcow2RebaseSafeWhileSourceRuns checks that a copied head leaves the backing chain of a running source for one of its own snapshots.
func TestQcow2RebaseSafeWhileSourceRuns(t *testing.T) {
	for _, tool := range []string{"qemu-img", "qemu-io", "qemu-storage-daemon"} {
		_, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("%s is needed", tool)
		}
	}

	// A comma in the path checks that the image path is passed as one option value.
	dir := filepath.Join(t.TempDir(), "pool,a")
	err := os.Mkdir(dir, 0o700)
	require.NoError(t, err)

	path := func(name string) string { return filepath.Join(dir, name) }
	qemuImg(t, "create", "-q", "-f", "qcow2", path("snap"), "4M")
	issue651QemuIO(t, "-f", "qcow2", "-c", "write -P 1 0 1M", path("snap"))
	qemuImg(t, "create", "-q", "-f", "qcow2", "-b", path("snap"), "-F", "qcow2", path("src"))
	issue651QemuIO(t, "-f", "qcow2", "-c", "write -P 2 1M 1M", path("src"))
	qemuImg(t, "create", "-q", "-f", "qcow2", path("own"), "4M")
	issue651QemuIO(t, "-f", "qcow2", "-c", "write -P 50 0 4M", path("own"))
	content, err := os.ReadFile(path("src"))
	require.NoError(t, err)

	err = os.WriteFile(path("dst"), content, 0o600)
	require.NoError(t, err)

	// The running source opens both layers writable, as the qemu driver does.
	layer := `{"driver":"qcow2","node-name":"%s","read-only":false,"file":{"driver":"file","filename":%q}%s}`
	daemon := exec.Command("qemu-storage-daemon", "--pidfile", path("pid"), "--blockdev", fmt.Sprintf(layer, "snap", path("snap"), ""), "--blockdev", fmt.Sprintf(layer, "src", path("src"), `,"backing":"snap"`))
	err = daemon.Start()
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = daemon.Process.Kill()
		_ = daemon.Wait()
	})

	// The daemon writes its pidfile once it holds the layers, a look at their locks before that could keep it from getting them.
	require.Eventually(t, func() bool {
		_, err := os.Stat(path("pid"))
		return err == nil
	}, 10*time.Second, 20*time.Millisecond, "The running source didn't start")

	out, err := exec.Command("qemu-img", "info", path("snap")).CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(out), "lock")

	err = Qcow2RebaseSafe(path("dst"), path("own"))
	require.NoError(t, err)

	info, err := Qcow2Info(path("dst"))
	require.NoError(t, err)
	require.Equal(t, path("own"), info.BackingFilename)

	read := issue651QemuIO(t, "-r", "-f", "qcow2", "-c", "read -P 1 0 1M", "-c", "read -P 2 1M 1M", "-c", "read -P 0 2M 2M", path("dst"))
	require.NotContains(t, read, "Pattern verification failed")
}
