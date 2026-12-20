//go:build linux && cgo && !agent

package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
)

// TestQcow2Issue336RootError checks that a qcow2 VM root is resized offline only when its VM is cleanly stopped.
func TestQcow2Issue336RootError(t *testing.T) {
	errorVM := `Cannot resize the qcow2 disk of instance "vm1" in status "ERROR"`

	tests := []struct {
		name      string
		running   bool
		state     string
		size      string
		wantErr   string
		wantTrace []string
	}{
		{name: "error_grow", state: "ERROR", size: "6GiB", wantErr: errorVM},
		{name: "error_shrink", state: "ERROR", size: "4095MiB", wantErr: errorVM},
		{name: "running_grow", running: true, state: "RUNNING", size: "6GiB"},
		{name: "ready_grow", running: true, state: "READY", size: "6GiB"},
		{name: "frozen_grow", running: true, state: "FROZEN", size: "6GiB"},
		{name: "stopped_equal", size: "4GiB", wantTrace: []string{"mount vm1"}},
		{name: "stopped_smaller", size: "4095MiB", wantErr: "Qcow2 volume cannot be shrunk: Cannot be shrunk", wantTrace: []string{"mount vm1"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newQcow2Fixture(t, nil, nil)
			d := &issue53Driver{qcow2ChainDriver: f.d}
			f.b.driver = d
			t.Setenv("PATH", issue53QemuImg(t, false))
			d.setImage(t, "vm1", 4*issue53GiB)

			config := map[string]string{"block.type": drivers.BlockVolumeTypeQcow2, "size": "4GiB"}
			err := f.b.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vm1", "", db.StoragePoolVolumeTypeVM, f.b.id, config, db.StoragePoolVolumeContentTypeBlock, time.Unix(1700000000, 0).UTC())
				return err
			})
			require.NoError(t, err)

			err = f.b.SetInstanceQuota(&issue53Instance{running: tc.running, state: tc.state}, tc.size, "", nil)
			if tc.wantErr != "" {
				assert.EqualError(t, err, tc.wantErr)
			} else {
				assert.NoError(t, err)
			}

			// A refusal, not drivers.ErrInUse, which disk.Update would defer to the next start.
			assert.False(t, errors.Is(err, drivers.ErrInUse))
			assert.Equal(t, tc.wantTrace, d.readTrace(t))
			assert.Equal(t, 4*issue53GiB, d.imageSize(t, "vm1"))
		})
	}
}
