package drivers

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
)

var errCopyStarted = errors.New("Copy started")

// copyGuardDriver records whether a generic copy started changing the target.
type copyGuardDriver struct {
	Driver

	calls int
}

// Config returns an empty pool config.
func (d *copyGuardDriver) Config() map[string]string {
	return map[string]string{}
}

// CreateVolume records the call and stops the copy.
func (d *copyGuardDriver) CreateVolume(vol Volume, filler *VolumeFiller, op *operations.Operation) error {
	d.calls++

	return errCopyStarted
}

// MountVolume records the call and stops the copy.
func (d *copyGuardDriver) MountVolume(vol Volume, op *operations.Operation) error {
	d.calls++

	return errCopyStarted
}

// TestGenericVFSCopyVolumeBlockFormat checks that a byte copy between block volumes of a different block.type is
// refused before the target is touched.
func TestGenericVFSCopyVolumeBlockFormat(t *testing.T) {
	raw := map[string]string{"block.type": "raw"}
	qcow2 := map[string]string{"block.type": "qcow2"}

	tests := []struct {
		name        string
		target      map[string]string
		source      map[string]string
		snapshot    map[string]string
		wantRefused bool
	}{
		{name: "qcow2_to_raw", target: raw, source: qcow2, wantRefused: true},
		{name: "raw_to_qcow2", target: qcow2, source: raw, wantRefused: true},
		{name: "keyless_to_qcow2", target: qcow2, source: map[string]string{}, wantRefused: true},
		{name: "qcow2_snapshot_to_raw", target: raw, source: raw, snapshot: qcow2, wantRefused: true},
		{name: "raw_snapshot_to_qcow2", target: qcow2, source: qcow2, snapshot: raw, wantRefused: true},
		{name: "keyless_snapshot_to_qcow2", target: qcow2, source: qcow2, snapshot: map[string]string{}},
		{name: "keyless_snapshot_to_raw", target: raw, source: qcow2, snapshot: map[string]string{}, wantRefused: true},
		{name: "raw_with_keyless_snapshot", target: raw, source: raw, snapshot: map[string]string{}},
		{name: "raw_to_raw", target: raw, source: raw},
		{name: "qcow2_to_qcow2", target: qcow2, source: qcow2},
		{name: "keyless_to_raw", target: raw, source: map[string]string{}},
	}

	for _, tc := range tests {
		for _, refresh := range []bool{false, true} {
			name := tc.name + "_copy"
			if refresh {
				name = tc.name + "_refresh"
			}

			t.Run(name, func(t *testing.T) {
				d := &copyGuardDriver{}
				vol := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeBlock, "target", tc.target, nil)
				srcVol := NewVolume(d, "pool", VolumeTypeCustom, ContentTypeBlock, "source", tc.source, nil)

				var srcSnapshots []Volume
				if tc.snapshot != nil {
					srcSnapshots = append(srcSnapshots, NewVolume(d, "pool", VolumeTypeCustom, ContentTypeBlock, "source/snap0", tc.snapshot, nil))
				}

				err := genericVFSCopyVolume(d, nil, vol, srcVol, srcSnapshots, refresh, false, nil)

				if tc.wantRefused {
					require.ErrorContains(t, err, "different block.type")
					require.Zero(t, d.calls)
					return
				}

				require.ErrorIs(t, err, errCopyStarted)
				require.Equal(t, 1, d.calls)
			})
		}
	}
}
