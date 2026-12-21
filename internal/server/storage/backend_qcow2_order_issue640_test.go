//go:build linux && cgo && !agent

package storage

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// issue640QemuImg answers "info" (also with --backing-chain) from the JSON fixtures, and records each "rebase" in the
// trace and in the image's fixture; an image with a ".fail" file refuses its rebase.
const issue640QemuImg = `#!/bin/sh
for last; do :; done
image=${last##*/}
case "$1" in
info)
	chain=
	for arg; do
		[ "$arg" = "--backing-chain" ] && chain=1
	done

	if [ -z "$chain" ]; then
		IFS= read -r info < "$QCOW2_TEST_DIR/$image.info" || exit 1
		printf '%s\n' "$info"
		exit 0
	fi

	out=
	n=0
	while :; do
		IFS= read -r info < "$QCOW2_TEST_DIR/$image.info" || exit 1
		out="$out${out:+,}$info"
		backing=${info#*\"backing-filename\":\"}
		backing=${backing%%\"*}
		[ -n "$backing" ] || break
		image=${backing##*/}
		n=$((n + 1))
		[ "$n" -lt 20 ] || exit 1
	done

	printf '[%s]\n' "$out"
	;;
rebase)
	prev=
	new=
	opts=
	mode=keep
	for arg; do
		[ "$prev" = "-b" ] && new=$arg
		[ "$prev" = "--image-opts" ] && opts=$arg
		[ "$arg" = "-u" ] && mode=unsafe
		prev=$arg
	done

	if [ -n "$opts" ]; then
		image=${opts#*file.filename=}
		image=${image%%,*}
		image=${image##*/}
	fi

	echo "rebase-$mode $image ${new##*/}" >> "$QCOW2_TEST_DIR/trace"
	if [ -e "$QCOW2_TEST_DIR/$image.fail" ]; then
		echo "injected failure" >&2
		exit 1
	fi

	printf '{"backing-filename":"%s"}\n' "$new" > "$QCOW2_TEST_DIR/$image.info"
	;;
*)
	echo "unexpected qemu-img $1" >&2
	exit 1
	;;
esac
`

// issue640Driver lists snapshots per volume, and leaves the chain of a refreshed volume as the test says the lvm driver leaves it.
type issue640Driver struct {
	*qcow2ChainDriver

	snapshots map[string][]string // Snapshot names on storage, by volume name.
	refreshed map[string]string   // Backing image of each image of "vol" after the refresh, "" for none.
	listed    []drivers.Volume    // Volumes that ListVolumes returns.
}

// VolumeSnapshots returns the snapshots of the given volume.
func (d *issue640Driver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	return d.snapshots[vol.Name()], nil
}

// ListVolumes returns the configured volumes.
func (d *issue640Driver) ListVolumes() ([]drivers.Volume, error) {
	return d.listed, nil
}

// RefreshVolume creates the images of the copied snapshots and sets the backing files of all images of the volume.
func (d *issue640Driver) RefreshVolume(vol drivers.Volume, srcVol drivers.Volume, srcSnapshots []drivers.Volume, allowInconsistent bool, op *operations.Operation) error {
	for _, srcSnap := range srcSnapshots {
		_, snapName, _ := api.GetParentAndSnapshotName(srcSnap.Name())
		err := os.WriteFile(filepath.Join(d.dir, "default_vol@"+snapName), nil, 0o600)
		if err != nil {
			return err
		}

		d.snapshots[vol.Name()] = append(d.snapshots[vol.Name()], snapName)
	}

	for image, base := range d.refreshed {
		issue640SetBacking(d.dir, image, base)
	}

	return nil
}

// issue640SetBacking writes the backing file of an image, as the fake qemu-img reports it.
func issue640SetBacking(dir string, image string, base string) {
	if base != "" {
		base = filepath.Join(dir, base)
	}

	data, err := json.Marshal(map[string]string{"backing-filename": base})
	if err != nil {
		panic(err)
	}

	err = os.WriteFile(filepath.Join(dir, image)+".info", append(data, '\n'), 0o600)
	if err != nil {
		panic(err)
	}
}

// issue640Backing returns the backing image of each image of "vol".
func issue640Backing(t *testing.T, dir string, snapshots []string) map[string]string {
	t.Helper()

	backing := map[string]string{}
	for _, image := range append([]string{"default_vol"}, snapshots...) {
		if image != "default_vol" {
			image = "default_vol@" + image
		}

		content, err := os.ReadFile(filepath.Join(dir, image) + ".info")
		require.NoError(t, err)
		info := map[string]string{}
		require.NoError(t, json.Unmarshal(content, &info))
		backing[image] = filepath.Base(info["backing-filename"])
		if info["backing-filename"] == "" {
			backing[image] = ""
		}
	}

	return backing
}

// issue640Trace returns the lock, release and rebase lines of the trace.
func issue640Trace(t *testing.T, dir string) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join(dir, "trace"))
	if os.IsNotExist(err) {
		return nil
	}

	require.NoError(t, err)
	lines := []string{}
	for _, line := range strings.Split(strings.TrimSpace(string(content)), "\n") {
		if strings.HasPrefix(line, "lock ") || strings.HasPrefix(line, "release ") || strings.HasPrefix(line, "rebase") {
			lines = append(lines, strings.TrimSpace(line))
		}
	}

	return lines
}

// TestQcow2Issue640RefreshOrder checks that a refresh leaves each layer on the layer of the snapshot recorded before it, keeping the data of every layer.
func TestQcow2Issue640RefreshOrder(t *testing.T) {
	ordered := map[string]string{"default_vol": "default_vol@s2", "default_vol@s2": "default_vol@s1", "default_vol@s1": "default_vol@s0", "default_vol@s0": ""}
	tests := []struct {
		name      string
		target    []string                 // Snapshots of the copy before the refresh, an hour apart.
		source    map[string]time.Duration // Snapshots of the source, by age.
		refreshed map[string]string        // Backing image of each image after the copy of the data.
		fail      string                   // Image whose rebase fails.
		keep      bool                     // The layers must keep the backing files the copy left.
		want      []string
	}{
		{
			name:      "same_pool_beside_the_chain",
			target:    []string{"s0", "s2"},
			source:    map[string]time.Duration{"s0": time.Hour, "s1": 90 * time.Minute, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s2", "default_vol@s2": "default_vol@s0", "default_vol@s1": "default_vol@s0", "default_vol@s0": ""},
			want:      []string{"lock default_vol/s2", "rebase-keep default_vol@s2 default_vol@s1", "release default_vol/s2"},
		},
		{
			name:      "same_pool_oldest_apart",
			target:    []string{"s1", "s2"},
			source:    map[string]time.Duration{"s0": 30 * time.Minute, "s1": time.Hour, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s2", "default_vol@s2": "default_vol@s1", "default_vol@s1": "", "default_vol@s0": ""},
			want:      []string{"lock default_vol/s1", "rebase-keep default_vol@s1 default_vol@s0", "release default_vol/s1"},
		},
		{
			name:      "received_on_top",
			target:    []string{"s0", "s2"},
			source:    map[string]time.Duration{"s0": time.Hour, "s1": 90 * time.Minute, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s1", "default_vol@s1": "default_vol@s2", "default_vol@s2": "default_vol@s0", "default_vol@s0": ""},
			want:      []string{"lock default_vol/s1", "rebase-keep default_vol@s1 default_vol@s0", "release default_vol/s1", "lock default_vol/s2", "rebase-keep default_vol@s2 default_vol@s1", "release default_vol/s2", "lock default_vol", "rebase-keep default_vol default_vol@s2", "release default_vol"},
		},
		{
			name:      "received_oldest_on_top",
			target:    []string{"s1", "s2"},
			source:    map[string]time.Duration{"s0": 30 * time.Minute, "s1": time.Hour, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s0", "default_vol@s0": "default_vol@s2", "default_vol@s2": "default_vol@s1", "default_vol@s1": ""},
			want:      []string{"lock default_vol/s0", "rebase-keep default_vol@s0", "release default_vol/s0", "lock default_vol/s1", "rebase-keep default_vol@s1 default_vol@s0", "release default_vol/s1", "lock default_vol", "rebase-keep default_vol default_vol@s2", "release default_vol"},
		},
		{
			name:      "already_ordered",
			target:    []string{"s0", "s2"},
			source:    map[string]time.Duration{"s0": time.Hour, "s1": 90 * time.Minute, "s2": 2 * time.Hour},
			refreshed: ordered,
		},
		{
			name:      "foreign_backing",
			target:    []string{"s0", "s2"},
			source:    map[string]time.Duration{"s0": time.Hour, "s1": 90 * time.Minute, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s2", "default_vol@s2": "default_other", "default_other": "", "default_vol@s1": "default_vol@s0", "default_vol@s0": ""},
			keep:      true,
		},
		{
			name:      "foreign_below",
			target:    []string{"s0", "s2"},
			source:    map[string]time.Duration{"s0": time.Hour, "s1": 90 * time.Minute, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s1", "default_vol@s1": "default_vol@s2", "default_vol@s2": "default_other", "default_other": "", "default_vol@s0": ""},
			keep:      true,
		},
		{
			name:      "second_move_fails",
			target:    []string{"s0", "s2"},
			source:    map[string]time.Duration{"s0": time.Hour, "s1": 90 * time.Minute, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s1", "default_vol@s1": "default_vol@s2", "default_vol@s2": "default_vol@s0", "default_vol@s0": ""},
			fail:      "default_vol@s2",
			keep:      true,
			want:      []string{"lock default_vol/s1", "rebase-keep default_vol@s1 default_vol@s0", "release default_vol/s1", "lock default_vol/s2", "rebase-keep default_vol@s2 default_vol@s1", "release default_vol/s2", "lock default_vol/s1", "rebase-keep default_vol@s1 default_vol@s2", "release default_vol/s1"},
		},
		{
			name:      "rebase_fails",
			target:    []string{"s0", "s2"},
			source:    map[string]time.Duration{"s0": time.Hour, "s1": 90 * time.Minute, "s2": 2 * time.Hour},
			refreshed: map[string]string{"default_vol": "default_vol@s2", "default_vol@s2": "default_vol@s0", "default_vol@s1": "default_vol@s0", "default_vol@s0": ""},
			fail:      "default_vol@s2",
			keep:      true,
			want:      []string{"lock default_vol/s2", "rebase-keep default_vol@s2 default_vol@s1", "release default_vol/s2"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newQcow2Fixture(t, tt.target, nil)
			err := os.WriteFile(filepath.Join(os.Getenv("PATH"), "qemu-img"), []byte(issue640QemuImg), 0o700)
			require.NoError(t, err)

			// The source "src" in the same pool, with its snapshots at the given ages.
			created := time.Unix(1700000000, 0).UTC()
			srcSnapshots := []string{}
			err = f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2}
				volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "src", "", db.StoragePoolVolumeTypeCustom, f.b.id, config, db.StoragePoolVolumeContentTypeBlock, created)
				if err != nil {
					return err
				}

				for name, age := range tt.source {
					_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, "src/"+name, "", db.StoragePoolVolumeTypeCustom, f.b.id, config, created.Add(age), time.Time{})
					if err != nil {
						return err
					}

					srcSnapshots = append(srcSnapshots, name)
				}

				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
				return err
			})
			require.NoError(t, err)

			slices.Sort(srcSnapshots)
			d := &issue640Driver{qcow2ChainDriver: f.d, snapshots: map[string][]string{"default_vol": slices.Clone(tt.target), "default_src": srcSnapshots}, refreshed: tt.refreshed}
			f.b.driver = d
			images := []string{"default_src"}
			for _, name := range srcSnapshots {
				images = append(images, "default_src@"+name)
			}

			for _, image := range images {
				require.NoError(t, os.WriteFile(filepath.Join(f.d.dir, image), nil, 0o600))
				issue640SetBacking(f.d.dir, image, "")
			}

			if tt.fail != "" {
				require.NoError(t, os.WriteFile(filepath.Join(f.d.dir, tt.fail+".fail"), nil, 0o600))
			}

			err = f.b.RefreshCustomVolume(api.ProjectDefaultName, "", "vol", "", nil, "qcow2pool", "src", true, false, nil)
			require.NoError(t, err)

			// The records keep the dates of the source.
			records, err := VolumeDBSnapshotsGet(f.b, api.ProjectDefaultName, "vol", drivers.VolumeTypeCustom)
			require.NoError(t, err)
			dates := map[string]time.Duration{}
			for _, record := range records {
				dates[strings.TrimPrefix(record.Name, "vol/")] = record.CreationDate.Sub(created)
			}

			require.Equal(t, tt.source, dates)
			require.Equal(t, tt.want, issue640Trace(t, f.d.dir))
			if tt.keep {
				left := map[string]string{}
				for image, base := range tt.refreshed {
					if strings.HasPrefix(image, "default_vol") {
						left[image] = base
					}
				}

				require.Equal(t, left, issue640Backing(t, f.d.dir, []string{"s0", "s1", "s2"}))
				return
			}

			require.Equal(t, ordered, issue640Backing(t, f.d.dir, []string{"s0", "s1", "s2"}))
		})
	}
}

// TestQcow2Issue639RecoverOrder checks that the recovery of a qcow2 custom volume lists its snapshots in the order of its layers.
func TestQcow2Issue639RecoverOrder(t *testing.T) {
	tests := []struct {
		name      string
		snapshots []string          // As the pool lists them.
		backing   map[string]string // Backing image of each image of "rq".
		want      []string
	}{
		{
			name:      "chain",
			snapshots: []string{"a3", "m2", "z1"},
			backing:   map[string]string{"default_rq": "default_rq@a3", "default_rq@a3": "default_rq@m2", "default_rq@m2": "default_rq@z1", "default_rq@z1": ""},
			want:      []string{"z1", "m2", "a3"},
		},
		{
			name:      "beside_the_chain",
			snapshots: []string{"a3", "b9", "m2", "z1"},
			backing:   map[string]string{"default_rq": "default_rq@a3", "default_rq@a3": "default_rq@m2", "default_rq@m2": "default_rq@z1", "default_rq@b9": "default_rq@z1", "default_rq@z1": ""},
			want:      []string{"z1", "b9", "m2", "a3"},
		},
		{
			name:      "apart_from_the_chain",
			snapshots: []string{"a3", "b9", "c8", "m2", "z1"},
			backing:   map[string]string{"default_rq": "default_rq@a3", "default_rq@a3": "default_rq@m2", "default_rq@m2": "default_rq@z1", "default_rq@c8": "default_rq@b9", "default_rq@b9": "", "default_rq@z1": ""},
			want:      []string{"b9", "c8", "z1", "m2", "a3"},
		},
		{
			name:      "unknown_base",
			snapshots: []string{"a3", "b9", "m2", "z1"},
			backing:   map[string]string{"default_rq": "default_rq@a3", "default_rq@a3": "default_rq@m2", "default_rq@m2": "default_rq@z1", "default_rq@b9": "default_rq@gone", "default_rq@z1": ""},
			want:      []string{"z1", "m2", "a3", "b9"},
		},
		{
			name:      "unknown_base_with_child",
			snapshots: []string{"a3", "m2", "z1"},
			backing:   map[string]string{"default_rq": "default_rq@z1", "default_rq@a3": "default_rq@m2", "default_rq@m2": "default_rq@gone", "default_rq@z1": ""},
			want:      []string{"z1", "m2", "a3"},
		},
		{
			name:      "unreadable_chain",
			snapshots: []string{"a3", "m2", "z1"},
			backing:   map[string]string{"default_rq@a3": "default_rq@m2", "default_rq@m2": "default_rq@z1", "default_rq@z1": ""},
			want:      []string{"a3", "m2", "z1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newQcow2Fixture(t, nil, nil)
			err := os.WriteFile(filepath.Join(os.Getenv("PATH"), "qemu-img"), []byte(issue640QemuImg), 0o700)
			require.NoError(t, err)

			d := &issue640Driver{qcow2ChainDriver: f.d, snapshots: map[string][]string{"default_rq": tt.snapshots}}
			f.b.driver = d
			d.listed = []drivers.Volume{f.b.GetVolume(drivers.VolumeTypeCustom, drivers.ContentTypeBlock, "default_rq", map[string]string{"block.type": drivers.BlockVolumeTypeQcow2})}
			images := []string{"default_rq"}
			for _, name := range tt.snapshots {
				images = append(images, "default_rq@"+name)
			}

			for _, image := range images {
				require.NoError(t, os.WriteFile(filepath.Join(f.d.dir, image), nil, 0o600))
				base, ok := tt.backing[image]
				if ok {
					issue640SetBacking(f.d.dir, image, base)
				}
			}

			vols, err := f.b.ListUnknownVolumes(nil)
			require.NoError(t, err)
			require.Len(t, vols[api.ProjectDefaultName], 1)
			got := []string{}
			for _, snap := range vols[api.ProjectDefaultName][0].VolumeSnapshots {
				got = append(got, snap.Name)
			}

			require.Equal(t, tt.want, got)

			// The records the import creates keep that order.
			incusDir := t.TempDir()
			t.Setenv("INCUS_DIR", incusDir)
			for _, sub := range []string{"custom", "custom-snapshots"} {
				require.NoError(t, os.MkdirAll(filepath.Join(incusDir, "storage-pools", "qcow2pool", sub), 0o711))
			}

			_, err = f.b.ImportCustomVolume(api.ProjectDefaultName, vols[api.ProjectDefaultName][0], nil)
			require.NoError(t, err)
			records, err := VolumeDBSnapshotsGet(f.b, api.ProjectDefaultName, "rq", drivers.VolumeTypeCustom)
			require.NoError(t, err)
			got = []string{}
			for _, record := range records {
				got = append(got, strings.TrimPrefix(record.Name, "rq/"))
			}

			require.Equal(t, tt.want, got)
		})
	}
}
