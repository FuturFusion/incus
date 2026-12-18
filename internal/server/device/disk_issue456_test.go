package device

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/server/cgroup"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/shared/api"
)

// issue456Instance adds project and volatile configuration to the existing container fake.
type issue456Instance struct {
	*issue448Instance
	project     api.Project
	localConfig map[string]string
}

// Project returns the configured project.
func (i *issue456Instance) Project() api.Project {
	return i.project
}

// LocalConfig returns the per-instance volatile configuration.
func (i *issue456Instance) LocalConfig() map[string]string {
	return i.localConfig
}

// issue456NewDisk reuses the existing disk constructor with the extended instance.
func issue456NewDisk(inst *issue456Instance, name string, config deviceConfig.Device, recorder *issue448Logger) *disk {
	dev := issue448NewDisk(inst.issue448Instance, name, config, recorder)
	dev.inst = inst
	return dev
}

// issue456Fixture checks topology without calling the limit computation under test.
func issue456Fixture(t *testing.T) (*issue456Instance, string) {
	t.Helper()

	cgroup.Init()
	if !cgroup.Supports(cgroup.IO) {
		t.Skip("The IO cgroup controller is missing")
	}

	base, _ := issue448Fixture(t, false)
	cacheDir, err := os.UserCacheDir()
	if err != nil {
		t.Skipf("User cache directory is unavailable: %v", err)
	}

	err = os.MkdirAll(cacheDir, 0o700)
	if err != nil {
		t.Skipf("Cannot create cache directory: %v", err)
	}

	rootPath, err := os.MkdirTemp(cacheDir, "incus-issue456-")
	if err != nil {
		t.Skipf("Cannot create a cache temporary directory: %v", err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(rootPath) })
	base.rootfsPath = rootPath
	probe := issue448NewDisk(base, "root", base.devices["root"], &issue448Logger{})
	_, err = probe.getParentBlocks(base.devicesPath)
	if err == nil || err.Error() != `Invalid block device "tmpfs"` {
		t.Skipf("Staging directory does not provide the tmpfs failure: %v", err)
	}

	blocks, err := probe.getParentBlocks(rootPath)
	if err != nil || len(blocks) != 1 {
		t.Skipf("Cache directory does not resolve to one block: %v %v", blocks, err)
	}

	sysPath, err := filepath.EvalSymlinks(filepath.Join("/sys/dev/block", blocks[0]))
	if err != nil {
		t.Skipf("Cannot locate the cache block in sysfs: %v", err)
	}

	_, err = os.Stat(filepath.Join(sysPath, "partition"))
	if err == nil {
		sysPath = filepath.Dir(sysPath)
	} else if !os.IsNotExist(err) {
		t.Skipf("Cannot inspect the cache block partition status: %v", err)
	}

	raw, err := os.ReadFile(filepath.Join(sysPath, "dev"))
	if err != nil {
		t.Skipf("Cannot read the cache block identifier: %v", err)
	}

	inst := &issue456Instance{
		issue448Instance: base,
		project:          base.Project(),
		localConfig:      map[string]string{},
	}

	return inst, strings.TrimSpace(string(raw))
}

// issue456Loops discovers whole loop devices independently of the resolver under test.
func issue456Loops(t *testing.T, rootBlock string, count int) ([]string, []string) {
	t.Helper()

	var paths []string
	var blocks []string
	for index := 0; index < 8; index++ {
		name := fmt.Sprintf("loop%d", index)
		path := filepath.Join("/dev", name)
		stat := unix.Stat_t{}
		err := unix.Stat(path, &stat)
		if err != nil || stat.Mode&unix.S_IFMT != unix.S_IFBLK {
			continue
		}

		sysPath := filepath.Join("/sys/class/block", name)
		_, err = os.Stat(filepath.Join(sysPath, "partition"))
		if !os.IsNotExist(err) {
			continue
		}

		raw, err := os.ReadFile(filepath.Join(sysPath, "dev"))
		if err != nil {
			continue
		}

		block := fmt.Sprintf("%d:%d", unix.Major(uint64(stat.Rdev)), unix.Minor(uint64(stat.Rdev)))
		if strings.TrimSpace(string(raw)) != block || block == rootBlock {
			continue
		}

		paths = append(paths, path)
		blocks = append(blocks, block)
		if len(paths) == count {
			return paths, blocks
		}
	}

	t.Skipf("Need %d loop block nodes with matching sysfs entries, no partition and a block distinct from %s; found %d", count, rootBlock, len(paths))
	return nil, nil
}

// issue456Host creates a host directory and returns its disk configuration.
func issue456Host(t *testing.T, inst *issue456Instance, name string, limits map[string]string) deviceConfig.Device {
	t.Helper()

	config := issue438Disk(name, limits)
	config["source"] = filepath.Join(inst.rootfsPath, "sources", name)
	require.NoError(t, os.MkdirAll(config["source"], 0o700))
	return config
}

// issue456Stage creates only the placeholder left after the staging mount is detached.
func issue456Stage(t *testing.T, inst *issue456Instance, name string) {
	t.Helper()

	dev := issue456NewDisk(inst, name, inst.devices[name], &issue448Logger{})
	info, err := os.Stat(dev.config["source"])
	if err == nil && info.Mode().IsRegular() {
		require.NoError(t, os.WriteFile(dev.getDevicePath(name, dev.config), nil, 0o600))
		return
	}

	issue448Placeholder(t, dev)
}

// issue456Generate runs the existing limit computation and records its rules.
func issue456Generate(t *testing.T, inst *issue456Instance, name string) {
	t.Helper()

	runConf := deviceConfig.RunConfig{}
	dev := issue456NewDisk(inst, name, inst.devices[name], &issue448Logger{})
	require.NoError(t, dev.generateLimits(&runConf, diskLimitClear{}))
	require.NoError(t, inst.DeviceEventHandler(&runConf))
}

// TestIssue456ParentBlocksMountBoundary excludes siblings whose names share a mount prefix.
func TestIssue456ParentBlocksMountBoundary(t *testing.T) {
	raw, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Skipf("Cannot read mount topology: %v", err)
	}

	mounts := map[string][]string{}
	for _, line := range strings.Split(string(raw), "\n") {
		rows := strings.Fields(line)
		if len(rows) < 10 || strings.Contains(rows[4], "\\") {
			continue
		}

		_, exists := mounts[rows[4]]
		if exists {
			continue
		}

		mounts[rows[4]] = rows
	}

	// A nonzero root major avoids filesystem probing for nonexistent paths.
	root, ok := mounts["/"]
	if !ok || strings.HasPrefix(root[2], "0:") {
		t.Skip("Need a root mount with a nonzero block-device major number")
	}

	dev := &disk{}
	for mountPoint, rows := range mounts {
		if mountPoint == "/" || filepath.Dir(mountPoint) != "/" || rows[len(rows)-3] != "tmpfs" || !strings.HasPrefix(rows[2], "0:") {
			continue
		}

		// The tmpfs source must not name a local device that the resolver can use.
		_, err = os.Lstat(rows[len(rows)-2])
		if !os.IsNotExist(err) {
			continue
		}

		sibling := mountPoint + "-issue456-sibling"
		_, mounted := mounts[sibling]
		_, err = os.Lstat(sibling)
		if mounted || !os.IsNotExist(err) {
			continue
		}

		shadowed := false
		for other := range mounts {
			if len(other) > len(mountPoint) && strings.HasPrefix(sibling, other) {
				shadowed = true
				break
			}
		}

		if shadowed {
			continue
		}

		want, err := dev.getParentBlocks("/")
		require.NoError(t, err)
		require.Equal(t, []string{root[2]}, want)

		// On the tip and round 0, the tmpfs mount incorrectly wins this sibling lookup.
		got, err := dev.getParentBlocks(sibling)
		require.NoError(t, err, "Sibling %q must resolve through / instead of %q", sibling, mountPoint)
		require.Equal(t, want, got)
		return
	}

	t.Skip("Need a tmpfs mount under / with an absent, unmounted sibling and no longer matching mount prefix")
}

// TestIssue456ParentBlocksEscapedMountPoint checks exact and descendant paths beneath an escaped mount point.
func TestIssue456ParentBlocksEscapedMountPoint(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting the tmpfs fixture requires root")
	}

	cacheDir, err := os.UserCacheDir()
	if err != nil {
		t.Skipf("User cache directory is unavailable: %v", err)
	}

	dir, err := os.MkdirTemp(cacheDir, "incus-issue456-escaped-")
	if err != nil {
		t.Skipf("Cannot create a cache temporary directory: %v", err)
	}

	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })

	stat := unix.Stat_t{}
	require.NoError(t, unix.Stat(dir, &stat))
	if unix.Major(uint64(stat.Dev)) == 0 {
		t.Skip("Need a cache temporary directory on a nonzero-major block device")
	}

	block := fmt.Sprintf("%d:%d", unix.Major(uint64(stat.Dev)), unix.Minor(uint64(stat.Dev)))
	_, err = os.Stat(filepath.Join("/sys/dev/block", block))
	if err != nil {
		t.Skipf("Cache block %s is not visible in sysfs: %v", block, err)
	}

	dev := &disk{}
	blocks, err := dev.getParentBlocks(dir)
	require.NoError(t, err)
	require.Equal(t, []string{block}, blocks)

	mountPath := filepath.Join(dir, "disk with space")
	require.NoError(t, os.Mkdir(mountPath, 0o700))
	err = unix.Mount("tmpfs", mountPath, "tmpfs", 0, "size=1M")
	if os.IsPermission(err) {
		t.Skipf("Cannot mount the tmpfs fixture: %v", err)
	}

	require.NoError(t, err)
	// Register after directory cleanup so the mount is detached before RemoveAll.
	t.Cleanup(func() { require.NoError(t, unix.Unmount(mountPath, unix.MNT_DETACH)) })

	childPath := filepath.Join(mountPath, "archive")
	require.NoError(t, os.Mkdir(childPath, 0o700))

	// Without decoding, both lookups incorrectly return the enclosing block.
	for _, path := range []string{mountPath, childPath} {
		_, err = dev.getParentBlocks(path)
		require.EqualError(t, err, `Invalid block device "tmpfs"`, "Path %q", path)
	}
}

// TestIssue456DiskLimitAnchors checks persistent sources behind detached placeholders.
func TestIssue456DiskLimitAnchors(t *testing.T) {
	tests := []string{
		// On the tip, the host directory's limited placeholder resolves to tmpfs.
		"host_directory",
		// On the tip, the host file's limited placeholder resolves to tmpfs.
		"host_file",
		// On the tip, the pool volume's limited placeholder resolves to tmpfs.
		"pool_volume",
		// On the tip, the project volume's limited placeholder resolves to tmpfs.
		"project_volume",
		// On the tip, the default-project volume's limited placeholder resolves to tmpfs.
		"default_project_volume",
		// On the tip, the sub-path disk's limited placeholder resolves to tmpfs.
		"volume_subpath",
		// On the tip, the block disk's limited placeholder resolves to tmpfs.
		"block_node",
		// On the tip, both RBD disks are resolved through their limited tmpfs placeholders.
		"rbd_by_name",
	}

	for _, name := range tests {
		t.Run(name, func(t *testing.T) {
			inst, rootBlock := issue456Fixture(t)
			config := issue438Disk("data", map[string]string{"limits.read": "10MB"})
			want := map[string]diskBlockLimit{rootBlock: {readBps: 10000000}}

			switch name {
			case "host_directory", "host_file":
				config = issue456Host(t, inst, "data", map[string]string{"limits.read": "10MB"})
				if name == "host_file" {
					require.NoError(t, os.Remove(config["source"]))
					require.NoError(t, os.WriteFile(config["source"], nil, 0o600))
				}

			case "pool_volume", "project_volume", "default_project_volume", "volume_subpath":
				storageProject := "default"
				if name == "project_volume" || name == "default_project_volume" {
					inst.project.Name = "tenant"
					inst.project.Config = map[string]string{"features.storage.volumes": "false"}
					if name == "project_volume" {
						inst.project.Config["features.storage.volumes"] = "true"
						storageProject = "tenant"
					}
				}

				incusDir := filepath.Join(inst.rootfsPath, "incus")
				t.Setenv("INCUS_DIR", incusDir)
				volumePath := filepath.Join(incusDir, "storage-pools", "pool", "custom", storageProject+"_volume")
				require.NoError(t, os.MkdirAll(volumePath, 0o700))
				config["pool"] = "pool"
				config["source"] = "volume"
				if name == "volume_subpath" {
					config["source"] = "volume/sub"
					err := os.Symlink(inst.devicesPath, filepath.Join(volumePath, "sub"))
					if err != nil {
						t.Skipf("Cannot create the volume sub-path symlink: %v", err)
					}
				}

			case "block_node":
				paths, blocks := issue456Loops(t, rootBlock, 1)
				config["source"] = paths[0]
				want = map[string]diskBlockLimit{rootBlock: {}, blocks[0]: {readBps: 10000000}}

			case "rbd_by_name":
				paths, blocks := issue456Loops(t, rootBlock, 2)
				config["source"] = "ceph:pool/first"
				inst.localConfig["volatile.data.ceph_rbd"] = paths[0]
				other := issue438Disk("other", map[string]string{"limits.read": "30MB"})
				other["source"] = "ceph:pool/second"
				inst.devices["other"] = other
				inst.localConfig["volatile.other.ceph_rbd"] = paths[1]
				issue456Stage(t, inst, "other")
				want = map[string]diskBlockLimit{
					rootBlock: {},
					blocks[0]: {readBps: 10000000},
					blocks[1]: {readBps: 30000000},
				}
			}

			inst.devices["data"] = config
			issue456Stage(t, inst, "data")
			dev := issue456NewDisk(inst, "root", inst.devices["root"], &issue448Logger{})
			got, err := dev.getDiskLimits()
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

// TestIssue456DiskLimitHooks checks the computation used by cold-start and hot-plug hooks.
func TestIssue456DiskLimitHooks(t *testing.T) {
	tests := []struct {
		name       string
		secondRead string
		running    bool
		want       string
	}{
		// On the tip, the later hook fails on the earlier limited disk's placeholder.
		{name: "cold_unlimited_second", want: "10000000"},
		// On the tip, the two limited placeholders prevent aggregation.
		{name: "cold_both_limited", secondRead: "30MB", want: "20000000"},
		// On the tip, the hot-plug hook fails on the already attached limited disk.
		{name: "hotplug_unlimited_second", running: true, want: "10000000"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue456Fixture(t)
			inst.running = tt.running
			inst.devices["d1"] = issue456Host(t, inst, "d1", map[string]string{"limits.read": "10MB"})
			inst.devices["d2"] = issue456Host(t, inst, "d2", map[string]string{"limits.read": tt.secondRead})
			issue456Stage(t, inst, "d1")
			issue456Stage(t, inst, "d2")

			issue456Generate(t, inst, "d2")
			require.Equal(t, map[string]map[string]string{block: {"rbps": tt.want}}, inst.last)
		})
	}
}

// TestIssue456DiskUpdateLimits checks live changes through the existing Update method.
func TestIssue456DiskUpdateLimits(t *testing.T) {
	tests := []struct {
		name   string
		before string
		after  string
		want   string
	}{
		// On the tip, setting a limit makes the disk's own tmpfs placeholder fatal.
		{name: "set", after: "10MB", want: "10000000"},
		// On the tip, changing a limit still resolves the disk's tmpfs placeholder.
		{name: "change", before: "10MB", after: "20MB", want: "20000000"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue456Fixture(t)
			inst.devices["data"] = issue456Host(t, inst, "data", map[string]string{"limits.read": tt.before})
			issue456Stage(t, inst, "data")
			if tt.before == "" {
				inst.devices["other"] = issue456Host(t, inst, "other", nil)
				issue456Stage(t, inst, "other")
			} else {
				inst.ioMax[block] = map[string]string{"rbps": "10000000"}
			}

			old := inst.devices.Clone()
			inst.devices["data"]["limits.read"] = tt.after
			dev := issue456NewDisk(inst, "data", inst.devices["data"], &issue448Logger{})
			require.NoError(t, dev.Update(old, true))
			require.Equal(t, map[string]map[string]string{block: {"rbps": tt.want}}, inst.last)
			require.Equal(t, map[string]string{"rbps": tt.want}, inst.throttled(block))
		})
	}
}

// TestIssue456DiskLimitRemovalOtherBlock checks resets for a retained disk on another block.
func TestIssue456DiskLimitRemovalOtherBlock(t *testing.T) {
	inst, rootBlock := issue456Fixture(t)
	paths, blocks := issue456Loops(t, rootBlock, 1)
	config := issue438Disk("data", map[string]string{"limits.read": "10MB"})
	config["source"] = paths[0]
	inst.devices["data"] = config
	issue456Stage(t, inst, "data")
	inst.ioMax[blocks[0]] = map[string]string{"rbps": "10000000"}
	old := inst.devices.Clone()
	delete(config, "limits.read")

	// On the tip, the now-unlimited placeholder is skipped and its block gets no reset.
	dev := issue456NewDisk(inst, "data", config, &issue448Logger{})
	require.NoError(t, dev.Update(old, true))
	require.Equal(t, map[string]string{"rbps": "max"}, inst.last[blocks[0]])
	require.Empty(t, inst.throttled(blocks[0]))
}

// TestIssue456DiskStopLimits checks successful removal recomputation and pending replacements.
func TestIssue456DiskStopLimits(t *testing.T) {
	tests := []string{
		// On the tip, the remaining limited placeholder prevents recomputation.
		"remaining_limited",
		// On the tip, the missing required addition prevents the reset.
		"required_added_disk_missing",
		// On the tip, the replacement's missing staging path prevents the reset.
		"replacement_changed_path",
	}

	for _, name := range tests {
		t.Run(name, func(t *testing.T) {
			inst, block := issue456Fixture(t)
			recorder := &issue448Logger{}
			dev := issue456NewDisk(inst, "data", issue438Disk("data", map[string]string{"limits.read": "10MB"}), recorder)
			issue448Placeholder(t, dev)
			inst.ioMax[block] = map[string]string{"rbps": "10000000"}
			want := map[string]string{"rbps": "max"}
			remaining := map[string]string{}

			switch name {
			case "remaining_limited":
				inst.devices["other"] = issue456Host(t, inst, "other", map[string]string{"limits.write": "20MB"})
				issue456Stage(t, inst, "other")
				inst.ioMax[block]["wbps"] = "20000000"
				want["wbps"] = "20000000"
				remaining["wbps"] = "20000000"

			case "required_added_disk_missing":
				inst.devices["added"] = issue456Host(t, inst, "added", nil)

			case "replacement_changed_path":
				replacement := issue456Host(t, inst, "data", nil)
				replacement["path"] = "/mnt/other"
				replacement["required"] = "true"
				inst.devices["data"] = replacement
			}

			runConf := issue448Stop(t, inst.issue448Instance, dev)
			require.NotNil(t, runConf)
			require.Empty(t, recorder.messages)
			require.Empty(t, recorder.contexts)
			require.NoError(t, inst.DeviceEventHandler(runConf))
			require.Equal(t, map[string]map[string]string{block: want}, inst.last)
			require.Equal(t, remaining, inst.throttled(block))
		})
	}
}

// TestIssue456UnstagedDisks checks disks that do not create staging paths.
func TestIssue456UnstagedDisks(t *testing.T) {
	tests := []struct {
		name     string
		source   string
		receiver string
		detached bool
	}{
		// On the tip, the tmpfs disk's own hook fails on its missing staging path.
		{name: "tmpfs_own_hook", source: "tmpfs:", receiver: "data"},
		// On the tip, the root hook fails on the tmpfs disk's missing staging path.
		{name: "tmpfs_root_hook", source: "tmpfs:", receiver: "root"},
		// On the tip, the overlay disk's own hook fails on its missing staging path.
		{name: "overlay_own_hook", source: "tmpfs-overlay:", receiver: "data"},
		// On the tip, the root hook fails on the overlay disk's missing staging path.
		{name: "overlay_root_hook", source: "tmpfs-overlay:", receiver: "root"},
		// On the tip, the deliberately detached required disk still causes a missing-path error.
		{name: "detached_disk", receiver: "root", detached: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue456Fixture(t)
			inst.devices["root"]["limits.read"] = "10MB"
			config := issue438Disk("data", nil)
			config["source"] = tt.source
			if tt.detached {
				config = issue456Host(t, inst, "data", nil)
				config["attached"] = "false"
			}

			inst.devices["data"] = config
			issue456Generate(t, inst, tt.receiver)
			require.Equal(t, map[string]map[string]string{block: {"rbps": "10000000"}}, inst.last)
		})
	}
}

// TestIssue456PendingDisk checks the aggregate before and after a second addition stages.
func TestIssue456PendingDisk(t *testing.T) {
	inst, block := issue456Fixture(t)
	inst.devices["root"]["limits.read"] = "10MB"
	inst.devices["d1"] = issue456Host(t, inst, "d1", nil)
	inst.devices["d2"] = issue456Host(t, inst, "d2", map[string]string{"limits.read": "30MB"})
	issue456Stage(t, inst, "d1")

	// On the tip, d1's hook fails on required pending d2's missing staging path.
	issue456Generate(t, inst, "d1")
	require.Equal(t, map[string]map[string]string{block: {"rbps": "10000000"}}, inst.last)

	issue456Stage(t, inst, "d2")
	issue456Generate(t, inst, "d2")
	require.Equal(t, map[string]map[string]string{block: {"rbps": "20000000"}}, inst.last)
}

// TestIssue456DiskLimitControls checks root behavior and computations without data limits.
func TestIssue456DiskLimitControls(t *testing.T) {
	tests := []struct {
		name     string
		rootRead string
		want     map[string]string
	}{
		{name: "root_only", rootRead: "30MB", want: map[string]string{"rbps": "30000000"}},
		{name: "no_limits"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue456Fixture(t)
			inst.devices["root"]["limits.read"] = tt.rootRead
			inst.devices["data"] = issue456Host(t, inst, "data", nil)
			issue456Stage(t, inst, "data")
			issue456Generate(t, inst, "root")
			if tt.want == nil {
				require.Empty(t, inst.last)
			} else {
				require.Equal(t, map[string]map[string]string{block: tt.want}, inst.last)
			}
		})
	}

	t.Run("missing_required_root", func(t *testing.T) {
		inst, _ := issue456Fixture(t)
		inst.rootfsPath = filepath.Join(inst.rootfsPath, "missing")
		dev := issue456NewDisk(inst, "root", inst.devices["root"], &issue448Logger{})
		_, err := dev.getDiskLimits()
		require.EqualError(t, err, fmt.Sprintf("Block device path doesn't exist %q", inst.rootfsPath))
	})
}

// TestIssue456DiskLimitFallback checks unavailable anchors and propagation of discovery errors.
func TestIssue456DiskLimitFallback(t *testing.T) {
	tests := []struct {
		name           string
		source         string
		limited        bool
		blockStaging   bool
		existingSource bool
		wantError      bool
	}{
		{name: "missing_limited", source: "/dev/null/data", limited: true, wantError: true},
		{name: "missing_unlimited", source: "/dev/null/data"},
		{name: "missing_rbd_mapping", source: "ceph:pool/missing", limited: true, wantError: true},
		{name: "missing_anchor_block_staging", source: "/dev/null/data", limited: true, blockStaging: true},
		// On the tip, block-backed staging hides the unresolvable existing tmpfs source.
		{name: "existing_unresolvable_source", limited: true, blockStaging: true, existingSource: true, wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			inst, block := issue456Fixture(t)
			config := issue438Disk("data", nil)
			config["source"] = tt.source
			if tt.limited {
				config["limits.read"] = "10MB"
			}

			if tt.existingSource {
				config["source"] = inst.devicesPath
			}

			if tt.blockStaging {
				inst.devicesPath = filepath.Join(inst.rootfsPath, "staging")
				require.NoError(t, os.MkdirAll(inst.devicesPath, 0o700))
			}

			inst.devices["data"] = config
			issue456Stage(t, inst, "data")
			dev := issue456NewDisk(inst, "root", inst.devices["root"], &issue448Logger{})
			got, err := dev.getDiskLimits()
			if tt.wantError {
				require.EqualError(t, err, `Invalid block device "tmpfs"`)
				return
			}

			require.NoError(t, err)
			want := diskBlockLimit{}
			if tt.limited {
				want.readBps = 10000000
			}

			require.Equal(t, map[string]diskBlockLimit{block: want}, got)
		})
	}
}
