package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/units"
)

// issue559Device follows aliases when comparing the fixture's file systems.
func issue559Device(t *testing.T, path string) uint64 {
	t.Helper()

	var stat unix.Stat_t
	err := unix.Stat(path, &stat)
	require.NoError(t, err)
	return uint64(stat.Dev)
}

// issue559Available leaves room for ordinary free-space noise in the budget assertions.
func issue559Available(t *testing.T, path string) int64 {
	t.Helper()

	available := issue477Available(t, path)
	if available < 1024*1024*1024 {
		t.Fatalf("The issue 559 tests need at least 1 GiB available, got %d bytes in %q", available, path)
	}

	return available
}

// issue559Layout models a full bitmap file system and larger backups storage without allocating guest data.
func issue559Layout(t *testing.T) (string, int64) {
	t.Helper()

	root := filepath.Join(t.TempDir(), "target")
	err := os.Mkdir(root, 0o700)
	require.NoError(t, err)
	root, err = filepath.EvalSymlinks(root)
	require.NoError(t, err)

	bitmaps := internalUtil.VarPath("virtual-machines-bitmaps")
	err = os.RemoveAll(bitmaps)
	require.NoError(t, err)
	issue477Proc(t, bitmaps)
	err = os.Symlink(root, internalUtil.VarPath("backups"))
	require.NoError(t, err)
	if issue559Device(t, root) == issue559Device(t, bitmaps) {
		t.Fatal("The backups and bitmap fixture paths must be on different devices")
	}

	return root, issue559Available(t, root)
}

// issue559Log records the fake image tool's real file creations.
func issue559Log(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "qemu-img.log")
	t.Setenv("INCUS_TEST_QEMU_IMG_LOG", path)
	return path
}

// issue559ReadLog also permits assertions about failures before the first image command.
func issue559ReadLog(t *testing.T, path string) []string {
	t.Helper()

	content, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(t, err)
	return strings.Split(string(content), "\x00")
}

// issue559Created extracts the paths passed to qemu-img create.
func issue559Created(args []string) []string {
	var paths []string
	for i, arg := range args {
		if arg == "create" && i+3 < len(args) {
			paths = append(paths, args[i+3])
		}
	}

	return paths
}

// issue559Images requires one private directory for every disk and its removal after setup or migration.
func issue559Images(t *testing.T, args []string, root string, kind string, d *qemu, disks []string) {
	t.Helper()

	paths := issue559Created(args)
	require.Len(t, paths, len(disks))
	dir := filepath.Dir(paths[0])
	require.Equal(t, root, filepath.Dir(dir))
	require.True(t, strings.HasPrefix(filepath.Base(dir), "incus_"+kind+"_snapshots_"))

	names := make([]string, 0, len(paths))
	for _, path := range paths {
		require.Equal(t, dir, filepath.Dir(path))
		names = append(names, filepath.Base(path))
	}

	want := make([]string, 0, len(disks))
	for _, disk := range disks {
		want = append(want, ephemeralSnapshotName(d.blockNodeName(disk))+".qcow2")
	}

	slices.Sort(names)
	slices.Sort(want)
	require.Equal(t, want, names)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 0)
}

// issue559Swap preserves the original directory or alias while exposing zero available space at its path.
func issue559Swap(path string) (func() error, error) {
	saved := path + ".issue559"
	err := os.Rename(path, saved)
	if err != nil {
		return nil, err
	}

	err = os.Symlink("/proc/self", path)
	if err != nil {
		return nil, errors.Join(err, os.Rename(saved, path))
	}

	return sync.OnceValue(func() error {
		err := os.Remove(path)
		if err != nil {
			return err
		}

		return os.Rename(saved, path)
	}), nil
}

// issue559Send keeps its hook through setup and supplies a fresh NBD session for each transferred disk.
func issue559Send(t *testing.T, mode string) (issue460Run, string, int) {
	t.Helper()

	bug107FakeQemuImg(t)
	logPath := issue559Log(t)
	d, model := newBug109Fixture(t)
	root, _ := issue559Layout(t)
	rootNode := d.blockNodeName("root")
	volumes := &localMigration.VolumeSourceArgs{}

	targets := map[string]bool{}

	var source io.ReadWriteCloser
	var connectPeer func() error

	if mode == "hos-complete" {
		peer := issue40Peer(t, d)
		filesystem := issue40NewFilesystem(t)
		source = filesystem
		connectPeer = func() error {
			err := peer()
			if err != nil {
				return err
			}

			return filesystem.waitReader()
		}

		targets[migrationNBDTarget(rootNode)] = true
		d.expandedDevices["data"] = map[string]string{"type": "disk", "pool": "test", "source": "data", "path": "/data"}

		data := d.blockNodeName("data")
		model.mu.Lock()
		model.addDisk(data, "file").written = map[int]bool{}

		model.devices["data"] = data
		model.mu.Unlock()
		targets[migrationNBDTarget(data)] = true
		volumes.DependentVolumes = slices.Grow(volumes.DependentVolumes, 1)[:1]
		volumes.DependentVolumes[0].DeviceName = "data"
		volumes.DependentVolumes[0].Name = "data"
		volumes.DependentVolumes[0].VolumeSize = 64 * 1024 * 1024
	} else {
		var target net.Conn
		source, target = net.Pipe()
		t.Cleanup(func() {
			_ = source.Close()
			_ = target.Close()
		})

		err := target.SetWriteDeadline(time.Now().Add(20 * time.Second))
		require.NoError(t, err)
		go func() { _, _ = target.Write([]byte("NBDMAGIC")) }()
	}

	boundary := -1
	restore := func() error { return nil }

	t.Cleanup(func() {
		model.mu.Lock()
		defer model.mu.Unlock()

		require.NoError(t, restore())
	})

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		if command.Execute == "blockdev-add" && targets[command.Arguments.NodeName] {
			err := connectPeer()
			if err != nil {
				t.Errorf("NBD peer failed: %v", err)
			}
		}

		if mode == "hos-complete" {
			return true
		}

		if command.Execute == "stop" {
			model.mu.Lock()
			err := restore()
			model.mu.Unlock()
			if err != nil {
				t.Errorf("Restoring the selected root before cleanup failed: %v", err)
			}

			return true
		}

		if command.Execute != "blockdev-snapshot" || command.Arguments.Overlay != ephemeralSnapshotName(rootNode) {
			return true
		}

		path := root
		if mode == "hos-alias-moved" {
			path = internalUtil.VarPath("backups")
		}

		undo, err := issue559Swap(path)
		if err != nil {
			t.Error(err)
			return true
		}

		model.mu.Lock()
		restore = undo
		boundary = len(model.commands)
		encoder := json.NewEncoder(model.conn)
		model.mu.Unlock()
		err = encoder.Encode(issue460Threshold)
		if err != nil {
			t.Error(err)
		}

		return true
	}

	model.mu.Unlock()

	pool := &bug107Pool{check: func() error {
		if mode == "hos-complete" {
			return nil
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			model.mu.Lock()
			stopped := len(bug107Commands(model.commands, "stop")) > 0
			rearmed := boundary >= 0 && len(bug107Commands(model.commands[boundary:], "block-set-write-threshold")) > 0
			model.mu.Unlock()
			if stopped {
				return errors.New("Storage transfer connection closed")
			}

			if mode == "hos-alias-moved" && rearmed {
				return nil
			}

			time.Sleep(10 * time.Millisecond)
		}

		return errors.New("The snapshot watch did not reach the expected phase")
	}}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	committed := false
	run := issue460Run{d: d, model: model}

	run.err = bug109Run(t, d, model, func() error {
		return d.migrateSendLive(ctx, pool, "", "", 64*1024*1024, source, nil, bug109Discard{}, nil, volumes, false, &committed)
	})

	model.mu.Lock()
	model.beforeReply = nil
	for _, command := range model.commands {
		run.commands = append(run.commands, command.Execute)
	}

	after := boundary
	model.mu.Unlock()
	run.qemuImg = issue559ReadLog(t, logPath)
	return run, root, after
}

func TestIssue559Migration(t *testing.T) {
	for _, mode := range []string{"hos-complete", "hos-target-low", "hos-alias-moved"} {
		t.Run(mode, func(t *testing.T) {
			run, root, boundary := issue559Send(t, mode)
			disks := []string{"root"}

			if mode == "hos-target-low" {
				if run.err == nil {
					t.Fatal("Expected a zero-headroom abort")
				}

				want := fmt.Sprintf("Live migration aborted: free space in %q on this member fell below what other writers and merging the snapshots back need (%s free,", root, units.GetByteSizeString(0, 2))
				require.Contains(t, run.err.Error(), want)
				issue460Recovered(t, run)
			} else {
				require.NoError(t, run.err)
				require.True(t, slices.Contains(run.commands, "migrate-continue"))
				if mode == "hos-complete" {
					disks = append(disks, "data")
				} else {
					require.True(t, boundary >= 0)
					require.True(t, issue460Index(run.commands, "block-set-write-threshold", boundary) >= 0)
				}
			}

			issue559Images(t, run.qemuImg, root, "migration", run.d, disks)
		})
	}

	t.Run("hos-budget", func(t *testing.T) {
		var root string
		var available int64
		grown := map[string]uint64{}

		run := issue460Send(t, issue460Options{
			rootSize: 15_000_000_000_000,
			events:   []map[string]any{issue460Threshold},
			grown:    grown,
			setup: func(d *qemu, _ *bug107Monitor) {
				root, available = issue559Layout(t)
				grown[ephemeralSnapshotFileName(d.blockNodeName("root"))] = uint64(available)
			},
		})

		if !errors.Is(run.err, errOverlayBudgetExceeded) {
			t.Fatalf("Expected exhaustion of the selected storage's budget, got %v", run.err)
		}

		allowed := issue547Allowed(t, run.err)
		require.True(t, allowed >= 0.4*float64(available) && allowed <= 0.5*float64(available))
		require.Contains(t, run.err.Error(), "free space in "+root+" or retry")
		issue460Recovered(t, run)
		issue559Images(t, run.qemuImg, root, "migration", run.d, []string{"root"})
	})
}

// issue559Rearm requires a completed headroom check after the export's private directory has disappeared.
func issue559Rearm(t *testing.T, d *qemu, model *bug107Monitor, all bool) {
	t.Helper()

	boundary := issue160Boundary(model)
	issue477Event(t, d, model, issue460Threshold)
	issue477Wait(t, 2*time.Second, func() bool {
		return len(issue160Commands(model, boundary, "block-set-write-threshold")) >= len(issue469Disks(all))
	})

	for _, name := range []string{"block-job-cancel", "stop", "cont", "block-commit"} {
		require.Len(t, issue160Commands(model, boundary, name), 0)
	}
}

func TestIssue559NBD(t *testing.T) {
	for _, all := range []bool{false, true} {
		name := "hos-single"
		if all {
			name = "hos-all"
		}

		t.Run(name, func(t *testing.T) {
			bug107FakeQemuImg(t)
			d, model := issue477Fixture(t)
			root, _ := issue559Layout(t)
			logPath := issue559Log(t)
			_, _ = issue477Export(t, d, model, all)
			issue559Images(t, issue559ReadLog(t, logPath), root, "nbd", d, issue469Disks(all))
			issue559Rearm(t, d, model, all)

			restore, err := issue559Swap(internalUtil.VarPath("backups"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, restore()) })

			issue559Rearm(t, d, model, all)
		})
	}

	t.Run("hos-target-low", func(t *testing.T) {
		bug107FakeQemuImg(t)
		d, model := issue477Fixture(t)
		root, _ := issue559Layout(t)
		logPath := issue559Log(t)
		_, _ = issue477Export(t, d, model, true)
		issue559Images(t, issue559ReadLog(t, logPath), root, "nbd", d, issue469Disks(true))

		restore, err := issue559Swap(root)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, restore()) })

		boundary := issue160Boundary(model)
		issue477Event(t, d, model, issue460Threshold)
		issue477Broken(t, d, model, true, boundary, 2*time.Second)
	})
}

// issue559Smaller finds a second writable file system without filling either file system.
func issue559Smaller(t *testing.T, local string) string {
	t.Helper()

	available := issue559Available(t, local)
	for _, base := range []string{"/run", "/dev/shm", "/var/tmp"} {
		path, err := os.MkdirTemp(base, "incus-issue559-")
		if err != nil {
			continue
		}

		t.Cleanup(func() { _ = os.RemoveAll(path) })

		if issue559Device(t, path) == issue559Device(t, local) {
			continue
		}

		free := issue477Available(t, path)
		if free > 0 && free < available/2 {
			return path
		}
	}

	t.Skip("No positive smaller writable file system; the positive-space-only selector mutant remains untested")
	return ""
}

func TestIssue559LegacyPlacement(t *testing.T) {
	for _, name := range []string{"same-device", "backups-smaller", "backups-dangling", "backups-positive-smaller"} {
		t.Run(name, func(t *testing.T) {
			var metadata string
			run := issue460Send(t, issue460Options{setup: func(d *qemu, _ *bug107Monitor) {
				metadata = d.localImageMetadataDir()
				err := os.RemoveAll(internalUtil.VarPath("virtual-machines-bitmaps"))
				require.NoError(t, err)
				issue559Available(t, internalUtil.VarPath())
				backups := internalUtil.VarPath("backups")
				switch name {
				case "same-device":
					target := t.TempDir()
					require.Equal(t, issue559Device(t, internalUtil.VarPath()), issue559Device(t, target))
					err = os.Symlink(target, backups)

				case "backups-smaller":
					issue477Proc(t, backups)
					require.True(t, issue559Device(t, backups) != issue559Device(t, internalUtil.VarPath()))

				case "backups-dangling":
					err = os.Symlink(filepath.Join(t.TempDir(), "missing"), backups)

				case "backups-positive-smaller":
					err = os.Symlink(issue559Smaller(t, internalUtil.VarPath()), backups)
				}

				require.NoError(t, err)
			}})

			require.NoError(t, run.err)
			want := filepath.Join(metadata, "migration", ephemeralSnapshotName(run.d.blockNodeName("root"))+".qcow2")
			require.Equal(t, []string{want}, issue559Created(run.qemuImg))
			_, err := os.Stat(metadata)
			require.True(t, os.IsNotExist(err))
		})
	}
}

func TestIssue559PlainBackups(t *testing.T) {
	run := issue460Send(t, issue460Options{setup: func(_ *qemu, _ *bug107Monitor) {
		bitmaps := internalUtil.VarPath("virtual-machines-bitmaps")
		err := os.RemoveAll(bitmaps)
		require.NoError(t, err)
		issue477Proc(t, bitmaps)

		backups := internalUtil.VarPath("backups")
		err = os.Mkdir(backups, 0o700)
		require.NoError(t, err)
		require.NotEqual(t, issue559Device(t, bitmaps), issue559Device(t, backups))
		issue559Available(t, backups)
	}})

	require.Error(t, run.err)
	require.Contains(t, run.err.Error(), "Failed creating migration snapshot directory:")
	require.Contains(t, run.err.Error(), run.d.localImageMetadataDir())
	require.Empty(t, issue559Created(run.qemuImg))
}

func TestIssue559AdoptionHOSLayout(t *testing.T) {
	d, model, recovery := issue503Fixture(t)
	issue559Layout(t)
	d.RegisterDevices()
	err := recovery.wait(t)
	require.NoError(t, err)
	issue503Merged(t, d, model, "running")
}
