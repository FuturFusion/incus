package drivers

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/logger"
)

// TestIssue712ConfigSnapshotDeactivationWaitsForConfigLock checks that the last unmount of a qcow2 snapshot's config can't deactivate the VM's config LV while a mount of that LV holds the VM config's mount lock.
func TestIssue712ConfigSnapshotDeactivationWaitsForConfigLock(t *testing.T) {
	devNum := testBlockDevices(t)[0].number
	t.Setenv("INCUS_DIR", t.TempDir())
	f := newFakeLVM(t, devNum)
	f.setFlag(t, "active")

	d := newTestLVM(true, nil, logger.Log)
	qcow2 := map[string]string{"block.type": BlockVolumeTypeQcow2}
	config := NewVolume(d, d.name, VolumeTypeVM, ContentTypeFS, "vm", qcow2, d.config)
	snapConfig := NewVolume(d, d.name, VolumeTypeVM, ContentTypeFS, "vm/snap0", qcow2, d.config)

	done := make(chan error, 1)
	func() {
		unlock, err := config.MountLock()
		require.NoError(t, err)
		defer unlock()

		go func() {
			_, err := d.deactivateVolume(snapConfig)
			done <- err
		}()

		select {
		case err := <-done:
			t.Fatalf("The VM's config LV was deactivated while its mount lock was held (err: %v)", err)
		case <-time.After(200 * time.Millisecond):
		}

		require.Empty(t, f.requests(t))
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("The deactivation didn't go on once the mount lock was released")
	}

	require.Equal(t, lvmRequests(d.lvmPath("vg", VolumeTypeVM, ContentTypeFS, "vm"), "n"), f.requests(t))
}

// TestIssue712FixCopiedChainKeepsMountedSourceSnapshot checks that the end of a copy leaves active a source snapshot that it activated and another copy mounted meanwhile, and still releases the copy's own layers.
func TestIssue712FixCopiedChainKeepsMountedSourceSnapshot(t *testing.T) {
	devNum := testBlockDevices(t)[0].number
	dir := t.TempDir()
	for _, command := range []string{"lvs", "lvdisplay", "lvchange", "qemu-img"} {
		err := os.WriteFile(filepath.Join(dir, command), []byte(qcow2CopyCommands), 0o755)
		require.NoError(t, err)
	}

	t.Setenv("INCUS_LVM_QCOW2_COPY_STATE", dir)
	t.Setenv("PATH", dir)

	d := newTestLVM(true, nil, logger.Log)
	newBlock := func(name string) Volume {
		return NewVolume(d, d.name, VolumeTypeVM, ContentTypeBlock, name, map[string]string{"block.type": BlockVolumeTypeQcow2}, d.config)
	}

	lvPath := func(v Volume) string {
		return d.lvmPath("vg", v.volType, v.contentType, v.name)
	}

	src := newBlock("src")
	srcSnap := newBlock("src/s0")
	dst := newBlock("copy")
	dstSnap := newBlock("copy/s0")
	files := map[string]string{
		"devnum":    devNum + "\n",
		"events":    "",
		"fail-info": "\n",
	}

	var lvNames []string
	for _, v := range []Volume{src, srcSnap, dst, dstSnap} {
		name := filepath.Base(lvPath(v))
		lvNames = append(lvNames, name)
		files["lv-"+name] = ""
	}

	files["lv-names"] = strings.Join(lvNames, "\n") + "\n"
	files["lv-"+filepath.Base(lvPath(dstSnap))] = "sy\n"
	for name, data := range files {
		err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o644)
		require.NoError(t, err)
	}

	done := make(chan error, 1)
	func() {
		unlock, err := srcSnap.MountLock()
		require.NoError(t, err)
		defer unlock()

		go func() {
			done <- d.qcow2FixCopiedChain(dst, src, false, "", nil)
		}()

		// The first image inspection follows the source snapshot activations.
		require.Eventually(t, func() bool {
			events, err := os.ReadFile(filepath.Join(dir, "events"))
			return err == nil && strings.Contains(string(events), "info ")
		}, 5*time.Second, 10*time.Millisecond)

		srcSnap.MountRefCountIncrement()
	}()

	defer srcSnap.MountRefCountDecrement()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Copied chain cleanup did not finish")
	}

	events, err := os.ReadFile(filepath.Join(dir, "events"))
	require.NoError(t, err)
	require.Contains(t, string(events), "change sy "+lvPath(srcSnap)+"\n")
	require.NotContains(t, string(events), "change n "+lvPath(srcSnap)+"\n")
	require.Contains(t, string(events), "change n "+lvPath(dstSnap)+"\n")
	require.Contains(t, string(events), "change n "+lvPath(dst)+"\n")

	_, err = d.lvmDevPath(lvPath(srcSnap))
	require.NoError(t, err)
}
