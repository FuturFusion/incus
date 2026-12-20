//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// issue600QemuImg is a qemu-img that keeps the backing file of each layer, records each change of one and refuses the change named in fail-rebase.
const issue600QemuImg = `#!/bin/sh
for arg in "$@"; do
	[ "$previous" != "-b" ] || backing="$arg"
	previous="$arg"
done

cd "$INCUS_153_DIR" || exit 1
IFS= read -r layer < "lv-${arg##*/}"
[ -n "$layer" ] || exit 1
case "$1" in
	info)
		[ ! -e "backing-$layer" ] || IFS= read -r backing < "backing-$layer"
		printf '{"virtual-size": 67108864, "format": "qcow2", "backing-filename": "%s"}\n' "$backing"
		;;
	rebase)
		printf 'rebase %s %s\n' "${arg##*/}" "$backing" >> trace
		if [ -e fail-rebase ]; then
			while IFS= read -r refused; do
				[ "$refused" != "${arg##*/} $backing" ] || exit 1
			done < fail-rebase
		fi

		printf '%s\n' "$backing" > "backing-$layer"
		;;
	create)
		printf '%s\n' "$backing" > backing-new
		printf 'new\n' > "lv-${arg##*/}"
		;;
	*) exit 1 ;;
esac
`

// issue600Lvs is an lvs that also lists the logical volumes of the volume group.
const issue600Lvs = `#!/bin/sh
for last; do :; done
cd "$INCUS_153_DIR" || exit 1
case "$last" in
	vg)
		for file in lv-*; do
			IFS= read -r layer < "$file"
			[ -z "$layer" ] || printf '  %s\n' "${file#lv-}"
		done
		;;
	*)
		[ -s "lv-${last#*/}" ] || exit 5
		printf '%s\n' "${last#*/}"
		;;
esac
`

// issue600Driver counts mounts as the LVM driver does, so that a rename doesn't mount a volume that wasn't.
type issue600Driver struct {
	drivers.Driver
}

// UnmountVolume drops a reference and refuses a volume still in use, as LVM does.
func (d *issue600Driver) UnmountVolume(vol drivers.Volume, keepBlockDev bool, op *operations.Operation) (bool, error) {
	if !vol.MountInUse() {
		return false, nil
	}

	if vol.MountRefCountDecrement() > 0 {
		return false, drivers.ErrInUse
	}

	return false, nil
}

// issue600Log keeps the warnings.
type issue600Log struct {
	logger.Logger
	warnings []string
}

// Warn records a warning with its context.
func (l *issue600Log) Warn(msg string, args ...logger.Ctx) {
	l.warnings = append(l.warnings, fmt.Sprint(msg, args))
}

// issue600Fixture is a stopped VM or a custom volume whose qcow2 layers link to each other by the paths of their logical volumes.
type issue600Fixture struct {
	*issue585Fixture
	log         *issue600Log
	projectName string
	name        string
	snapshots   []string
}

// issue600NewFixture returns the root disk of the VM "vm1" or the custom volume "vol" with the snapshots snap0, snap1 and the extra ones, each on top of the one before.
func issue600NewFixture(t *testing.T, vm bool, extraSnapshots ...string) *issue600Fixture {
	t.Helper()

	f := &issue600Fixture{issue585Fixture: issue585NewFixture(t, vm, extraSnapshots...), projectName: api.ProjectDefaultName, name: "vol"}
	f.stopped = true
	f.b.driver = &issue600Driver{Driver: f.b.driver}
	f.snapshots = slices.Concat([]string{"snap0", "snap1"}, extraSnapshots)
	require.NoError(t, f.setNodes(nil))

	var err error
	f.b.state.Authorizer, err = auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)

	for name, script := range map[string]string{"qemu-img": issue600QemuImg, "lvs": issue600Lvs} {
		err := os.WriteFile(filepath.Join(os.Getenv("PATH"), name), []byte(script), 0o700)
		require.NoError(t, err)
	}

	if vm {
		f.name = "vm1"
		f.writeMarker(t, "virtual-machines_vm1", "config")
		require.NoError(t, os.MkdirAll(f.vol.MountPath(), 0o700))
	}

	f.log = &issue600Log{Logger: logger.Log}
	previousLog := logger.Log
	logger.Log = f.log
	t.Cleanup(func() { logger.Log = previousLog })

	f.linkInOrder(t)

	return f
}

// addVolume adds another custom volume and makes it the fixture's disk.
func (f *issue600Fixture) addVolume(t *testing.T, projectName string, name string, snapshots []string) {
	t.Helper()

	config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
	err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		volID, err := tx.CreateStoragePoolVolume(ctx, projectName, name, "", db.StoragePoolVolumeTypeCustom, f.b.id, config, db.StoragePoolVolumeContentTypeBlock, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
		if err != nil {
			return err
		}

		for i, snapName := range snapshots {
			_, err = tx.CreateStorageVolumeSnapshot(ctx, projectName, name+"/"+snapName, "", db.StoragePoolVolumeTypeCustom, f.b.id, config, time.Unix(int64(1700000000+i), 0).UTC(), time.Time{})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	f.projectName, f.name, f.snapshots = projectName, name, snapshots
	f.vol = f.b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, ProjectVolume(projectName, name, drivers.VolumeTypeCustom), config)
	for _, snapName := range snapshots {
		f.writeMarker(t, f.path(name, snapName), snapName)
	}

	f.writeMarker(t, f.path(name, ""), "head")
}

// path returns the path of the volume, or of one of its snapshots, under a volume name.
func (f *issue600Fixture) path(name string, snapName string) string {
	prefix, suffix := "custom_"+linux.PathNameEncode(f.projectName)+"_", ""
	if f.vm {
		prefix = "virtual-machines_"
	}

	if snapName != "" {
		suffix = "-" + linux.PathNameEncode(snapName)
	}

	return "/dev/vg/" + prefix + linux.PathNameEncode(name) + suffix + ".block"
}

// paths returns the links as paths under a volume name.
func (f *issue600Fixture) paths(name string, links map[string]string) map[string]string {
	paths := map[string]string{}
	for layer, below := range links {
		paths[layer] = below
		if below != "" && !strings.HasPrefix(below, "/") {
			paths[layer] = f.path(name, below)
		}
	}

	return paths
}

// link writes the backing file of each layer, the head is the layer "head".
func (f *issue600Fixture) link(t *testing.T, paths map[string]string) {
	t.Helper()

	for layer, path := range paths {
		err := os.WriteFile(filepath.Join(f.d.dir, "backing-"+layer), []byte(path+"\n"), 0o600)
		require.NoError(t, err)
	}
}

// linkInOrder links each layer to the snapshot before it and returns the links.
func (f *issue600Fixture) linkInOrder(t *testing.T) map[string]string {
	t.Helper()

	links := map[string]string{}
	below := ""
	for _, layer := range slices.Concat(f.snapshots, []string{"head"}) {
		links[layer] = below
		below = layer
	}

	f.link(t, f.paths(f.name, links))

	return links
}

// rename renames the disk.
func (f *issue600Fixture) rename(newName string) error {
	if f.vm {
		return f.b.RenameInstance(&issue585Instance{issue153Instance: &issue153Instance{name: f.name}, f: f.issue585Fixture}, newName, nil)
	}

	return f.b.RenameCustomVolume(f.projectName, f.name, newName, nil)
}

// requireDisk checks the disk's records, its logical volumes and the link of each layer under a volume name.
func (f *issue600Fixture) requireDisk(t *testing.T, name string, snapshots []string, links map[string]string) {
	t.Helper()

	volType := f.vol.Type()
	_, err := VolumeDBGet(f.b, f.projectName, name, volType)
	require.NoError(t, err)

	snaps, err := VolumeDBSnapshotsGet(f.b, f.projectName, name, volType)
	require.NoError(t, err)

	records := []string{}
	for _, snap := range snaps {
		records = append(records, strings.TrimPrefix(snap.Name, name+"/"))
	}

	require.Equal(t, snapshots, records, "Snapshot records")

	found := map[string]string{}
	for _, snapName := range slices.Concat(snapshots, []string{""}) {
		info, err := drivers.Qcow2Info(f.path(name, snapName))
		require.NoError(t, err, "No volume %q", f.path(name, snapName))

		layer := snapName
		if layer == "" {
			layer = "head"
		}

		found[layer] = info.BackingFilename
	}

	require.Equal(t, f.paths(name, links), found, "Links")
}

// rebases returns the changes of backing files so far, as logical volume and path.
func (f *issue600Fixture) rebases(t *testing.T) []string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
	if !errors.Is(err, os.ErrNotExist) {
		require.NoError(t, err)
	}

	changes := []string{}
	for _, line := range strings.Split(string(data), "\n") {
		change, ok := strings.CutPrefix(line, "rebase ")
		if ok {
			changes = append(changes, change)
		}
	}

	return changes
}

// steps returns the changes of backing files among the locks of the disk's own volume.
func (f *issue600Fixture) steps(t *testing.T) []string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(f.d.dir, "trace"))
	require.NoError(t, err)

	names := map[string]string{"rebase": "rebase", "lvchange ey": "lock", "lvchange sy": "share"}
	head := strings.TrimPrefix(f.path(f.name, ""), "/dev/")
	steps := []string{}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[0] == "lvchange" && fields[len(fields)-1] != head {
			continue
		}

		step := fields[0]
		if step == "lvchange" {
			step += " " + fields[2]
		}

		if names[step] != "" {
			steps = append(steps, names[step])
		}
	}

	return steps
}

// change returns the change of a layer's backing file as the fake qemu-img names it.
func (f *issue600Fixture) change(layer string, path string) string {
	if layer == "head" {
		layer = ""
	}

	return filepath.Base(f.path(f.name, layer)) + " " + path
}

// refuse makes the fake qemu-img refuse changes of backing files.
func (f *issue600Fixture) refuse(t *testing.T, changes ...string) {
	t.Helper()

	err := os.WriteFile(filepath.Join(f.d.dir, "fail-rebase"), []byte(strings.Join(changes, "\n")+"\n"), 0o600)
	require.NoError(t, err)
}

// refuseVolume makes LVM refuse to rename the disk's own volume, after its snapshots, until the returned function runs.
func (f *issue600Fixture) refuseVolume(t *testing.T) func() {
	t.Helper()

	t.Setenv("INCUS_153_SNAPSHOT", strings.TrimPrefix(f.path(f.name, ""), "/dev/"))
	flag := filepath.Join(f.d.dir, "fail-replace")
	require.NoError(t, os.WriteFile(flag, nil, 0o600))

	return func() { require.NoError(t, os.Remove(flag)) }
}

// TestIssue600RenameCustom checks that each layer of a renamed custom volume names the one below it by its new path.
func TestIssue600RenameCustom(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		f := issue600NewFixture(t, false)
		links := f.linkInOrder(t)
		require.NoError(t, f.rename("new-vol"))
		f.requireDisk(t, "new-vol", f.snapshots, links)

		require.Equal(t, []string{"lock", "rebase", "rebase", "share"}, f.steps(t))
	})

	t.Run("project", func(t *testing.T) {
		f := issue600NewFixture(t, false)
		err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: "p-1"})
			return err
		})
		require.NoError(t, err)

		f.addVolume(t, "p-1", "my_da-ta", f.snapshots)
		links := f.linkInOrder(t)
		require.NoError(t, f.rename("new"))
		f.requireDisk(t, "new", f.snapshots, links)
	})
}

// TestIssue600RenameLinks checks that a rename keeps links that differ from the order of the snapshots.
func TestIssue600RenameLinks(t *testing.T) {
	tests := []struct {
		name  string
		extra []string
		links map[string]string
	}{
		// A refresh without snapshots leaves the disk alone beside the snapshots that the target keeps.
		{name: "head_alone", links: map[string]string{"snap0": "", "snap1": "snap0", "head": ""}},
		{name: "snapshot_alone", extra: []string{"snap2"}, links: map[string]string{"snap0": "", "snap1": "", "snap2": "snap1", "head": "snap2"}},

		// A refresh adds an older snapshot that the target lacked.
		{name: "older_on_top", links: map[string]string{"snap0": "snap1", "snap1": "", "head": "snap0"}},
		{name: "skipped", extra: []string{"snap2"}, links: map[string]string{"snap0": "", "snap1": "snap0", "snap2": "snap0", "head": "snap2"}},

		// The name of a snapshot ends like the name of another one.
		{name: "longer_name", extra: []string{"a-snap1"}, links: map[string]string{"snap0": "", "snap1": "a-snap1", "a-snap1": "snap0", "head": "snap1"}},
		{name: "longer_name_below_head", extra: []string{"a-snap1", "1"}, links: map[string]string{"snap0": "", "snap1": "", "1": "snap1", "a-snap1": "1", "head": "a-snap1"}},
		{name: "shorter_name_later", extra: []string{"a-9", "9"}, links: map[string]string{"snap0": "", "snap1": "", "a-9": "snap1", "9": "a-9", "head": "9"}},
		{name: "double_hyphen", extra: []string{"a--snap1", "a-snap1"}, links: map[string]string{"snap0": "", "snap1": "a--snap1", "a--snap1": "a-snap1", "a-snap1": "", "head": "snap1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			issue585Disks(t, func(t *testing.T, vm bool) {
				f := issue600NewFixture(t, vm, tt.extra...)
				f.link(t, f.paths(f.name, tt.links))
				require.NoError(t, f.rename("b-snap1"))
				f.requireDisk(t, "b-snap1", f.snapshots, tt.links)
			})
		})
	}
}

// TestIssue600RenameRepairs checks that a rename repairs links that name no layer of the disk.
func TestIssue600RenameRepairs(t *testing.T) {
	t.Run("former_volume_name", func(t *testing.T) {
		f := issue600NewFixture(t, false, "a-snap1")
		links := map[string]string{"snap0": "snap1", "snap1": "a-snap1", "a-snap1": "", "head": "snap0"}
		f.link(t, f.paths("for-mer", links))
		require.NoError(t, f.rename("new"))
		f.requireDisk(t, "new", f.snapshots, links)
	})

	// Back under its first name the links of the disk are right as they are.
	t.Run("first_volume_name", func(t *testing.T) {
		f := issue600NewFixture(t, false)
		links := map[string]string{"snap0": "", "snap1": "snap0", "head": "snap1"}
		f.link(t, f.paths("first", links))
		require.NoError(t, f.rename("first"))
		f.requireDisk(t, "first", f.snapshots, links)
		require.Empty(t, f.rebases(t))
	})

	// A snapshot renamed since has no name in common with the link, only the order of the snapshots is left.
	t.Run("former_snapshot_name", func(t *testing.T) {
		f := issue600NewFixture(t, false)
		f.link(t, map[string]string{"snap0": "", "snap1": f.path("former", "snap0"), "head": f.path("former", "other")})
		require.NoError(t, f.rename("new"))
		f.requireDisk(t, "new", f.snapshots, map[string]string{"snap0": "", "snap1": "snap0", "head": "snap1"})
	})

	// There is no snapshot that an unknown link of the oldest layer could stand for.
	t.Run("oldest_layer", func(t *testing.T) {
		f := issue600NewFixture(t, false)
		links := map[string]string{"snap0": "/dev/unknown", "snap1": "snap0", "head": "snap1"}
		f.link(t, f.paths(f.name, links))
		require.NoError(t, f.rename("new"))
		f.requireDisk(t, "new", f.snapshots, links)
	})

	// A failed deletion of an earlier release leaves a path that only QEMU knew.
	t.Run("fdset", func(t *testing.T) {
		f := issue600NewFixture(t, true)
		f.link(t, map[string]string{"snap0": "", "snap1": "", "head": "/dev/fdset/1"})
		require.NoError(t, f.rename("vm2"))
		f.requireDisk(t, "vm2", f.snapshots, map[string]string{"snap0": "", "snap1": "", "head": "snap1"})
	})
}

// TestIssue600RenameFails checks that a failed rename leaves every layer as it was, and names the volume when it can't.
func TestIssue600RenameFails(t *testing.T) {
	// The order of the snapshots would not restore these links.
	links := map[string]string{"snap0": "snap1", "snap1": "", "snap2": "snap0", "head": "snap2"}

	t.Run("storage", func(t *testing.T) {
		issue585Disks(t, func(t *testing.T, vm bool) {
			f := issue600NewFixture(t, vm, "snap2")
			f.link(t, f.paths(f.name, links))
			f.refuseVolume(t)

			require.ErrorContains(t, f.rename("new"), "injected replacement refusal")
			changes := f.rebases(t)
			require.Len(t, changes, 6)
			require.ElementsMatch(t, []string{
				f.change("snap0", f.path("new", "snap1")),
				f.change("snap2", f.path("new", "snap0")),
				f.change("head", f.path("new", "snap2")),
			}, changes[:3])

			require.ElementsMatch(t, []string{
				f.change("snap0", f.path(f.name, "snap1")),
				f.change("snap2", f.path(f.name, "snap0")),
				f.change("head", f.path(f.name, "snap2")),
			}, changes[3:])

			// Both ways under the lock, which a VM's disk keeps.
			want := []string{"lock", "rebase", "rebase", "rebase", "share", "lock", "rebase", "rebase", "rebase", "share"}
			if vm {
				want = []string{"lock", "rebase", "rebase", "rebase", "lock", "rebase", "rebase", "rebase"}
			}

			require.Equal(t, want, f.steps(t))

			f.requireDisk(t, f.name, f.snapshots, links)
			require.Empty(t, f.log.warnings)
		})
	})

	t.Run("third_layer", func(t *testing.T) {
		issue585Disks(t, func(t *testing.T, vm bool) {
			f := issue600NewFixture(t, vm, "snap2")
			f.link(t, f.paths(f.name, links))
			f.refuse(t, f.change("snap2", f.path("new", "snap0")))

			require.Error(t, f.rename("new"))
			f.requireDisk(t, f.name, f.snapshots, links)
			require.Empty(t, f.log.warnings)

			// Nothing is in the way of another attempt.
			f.refuse(t)
			require.NoError(t, f.rename("new"))
			f.requireDisk(t, "new", f.snapshots, links)
		})
	})

	// An undo that fails for one layer restores the others, and the next rename repairs that one.
	t.Run("undo", func(t *testing.T) {
		for _, layer := range []string{"snap0", "snap2", "head"} {
			t.Run(layer, func(t *testing.T) {
				issue585Disks(t, func(t *testing.T, vm bool) {
					f := issue600NewFixture(t, vm, "snap2")
					f.link(t, f.paths(f.name, links))
					f.refuse(t, f.change(layer, f.path(f.name, links[layer])))
					accept := f.refuseVolume(t)

					require.ErrorContains(t, f.rename("new"), "injected replacement refusal")
					left := f.paths(f.name, links)
					left[layer] = f.path("new", links[layer])
					f.requireDisk(t, f.name, f.snapshots, left)
					require.Len(t, f.log.warnings, 1)
					require.Contains(t, f.log.warnings[0], "volume:"+f.vol.Name()+"]")

					accept()
					f.refuse(t)
					require.NoError(t, f.rename("next"))
					f.requireDisk(t, "next", f.snapshots, links)
				})
			})
		}
	})

	t.Run("undo_of_third_layer", func(t *testing.T) {
		issue585Disks(t, func(t *testing.T, vm bool) {
			f := issue600NewFixture(t, vm, "snap2")
			f.link(t, f.paths(f.name, links))
			f.refuse(t, f.change("snap2", f.path("new", "snap0")), f.change("snap0", f.path(f.name, "snap1")))

			require.Error(t, f.rename("new"))
			require.Len(t, f.log.warnings, 1)
			require.Contains(t, f.log.warnings[0], "volume:"+f.vol.Name()+"]")
		})
	})
}

// TestIssue600RenameRefused checks that a volume in use is refused before any of its layers changes.
func TestIssue600RenameRefused(t *testing.T) {
	t.Run("other_member", func(t *testing.T) {
		issue585Disks(t, func(t *testing.T, vm bool) {
			f := issue600NewFixture(t, vm)
			links := f.linkInOrder(t)
			t.Setenv("INCUS_153_HEAD", strings.TrimPrefix(f.path(f.name, ""), "/dev/"))
			err := os.WriteFile(filepath.Join(f.d.dir, "fail-lock-head"), nil, 0o600)
			require.NoError(t, err)

			require.ErrorContains(t, f.rename("new"), "head-lock")
			require.Empty(t, f.rebases(t))
			f.requireDisk(t, f.name, f.snapshots, links)
			require.Empty(t, f.log.warnings)
		})
	})

	t.Run("this_member", func(t *testing.T) {
		f := issue600NewFixture(t, false)
		links := f.linkInOrder(t)
		vol := f.vol
		vol.MountRefCountIncrement()
		t.Cleanup(func() { vol.MountRefCountDecrement() })

		err := f.rename("new")
		require.EqualError(t, err, `Volume "vol" in project "default" is in use`)
		require.True(t, api.StatusErrorCheck(err, http.StatusConflict))
		require.True(t, vol.MountInUse(), "The reference of the other user is gone")
		require.Empty(t, f.rebases(t))
		f.requireDisk(t, f.name, f.snapshots, links)

		// Without snapshots no layer changes, so the decision stays with the driver.
		f.addVolume(t, api.ProjectDefaultName, "vol2", nil)
		f.vol.MountRefCountIncrement()
		require.NoError(t, f.rename("new"))
	})
}

// renameName returns the backend function that renames the disk.
func (f *issue600Fixture) renameName() string {
	if f.vm {
		return "RenameInstance"
	}

	return "RenameCustomVolume"
}

// TestIssue600RenameWaits checks that a rename waits for other changes of the volume's layers and then covers the layers of that moment.
func TestIssue600RenameWaits(t *testing.T) {
	t.Run("creation", func(t *testing.T) {
		issue585Disks(t, func(t *testing.T, vm bool) {
			f := issue600NewFixture(t, vm)

			// The creation has moved the head aside and not linked the new one yet.
			var rename *issue585Run
			waited := false
			f.onSwap = func() {
				rename = issue585Go(t, f.renameName(), func() error { return f.rename("new") })
				waited = rename.waits(t, nil)
			}

			require.NoError(t, f.create("snap2"))
			renameErr := rename.wait(t)
			require.True(t, waited, "The rename didn't wait")
			require.NoError(t, renameErr)
			f.requireDisk(t, "new", []string{"snap0", "snap1", "snap2"}, map[string]string{"snap0": "", "snap1": "snap0", "snap2": "snap1", "head": "snap2"})
		})
	})

	t.Run("deletion", func(t *testing.T) {
		issue585Disks(t, func(t *testing.T, vm bool) {
			f := issue600NewFixture(t, vm)
			unlock, err := f.b.lockVolumeSnapshots(f.vol.Type(), f.vol.Name())
			require.NoError(t, err)
			t.Cleanup(unlock)

			rename := issue585Go(t, f.renameName(), func() error { return f.rename("new") })
			waited := rename.waits(t, nil)

			// A deletion ends: the head took over the layer of the newest snapshot.
			require.NoError(t, VolumeDBDelete(f.b, f.projectName, f.name+"/snap1", f.vol.Type()))
			f.writeMarker(t, f.path(f.name, "snap1"), "")
			f.link(t, map[string]string{"head": f.path(f.name, "snap0")})
			unlock()

			renameErr := rename.wait(t)
			require.True(t, waited, "The rename didn't wait")
			require.NoError(t, renameErr)
			f.requireDisk(t, "new", []string{"snap0"}, map[string]string{"snap0": "", "head": "snap0"})
		})
	})
}
