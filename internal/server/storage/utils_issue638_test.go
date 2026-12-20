//go:build linux && cgo && !agent

package storage

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/storage/drivers"
)

// issue638Driver lists and checks snapshot volumes as told and records the checks.
type issue638Driver struct {
	drivers.Driver

	listed    []string
	listErr   error
	present   map[string]bool
	checkErr  error
	listCalls int
	checked   []string
}

// VolumeSnapshots returns the configured listing.
func (d *issue638Driver) VolumeSnapshots(vol drivers.Volume, op *operations.Operation) ([]string, error) {
	d.listCalls++
	return d.listed, d.listErr
}

// HasVolume returns the configured presence of the named snapshot volume.
func (d *issue638Driver) HasVolume(vol drivers.Volume) (bool, error) {
	d.checked = append(d.checked, vol.Name())
	if d.checkErr != nil {
		return false, d.checkErr
	}

	return d.present[vol.Name()], nil
}

// issue638Pool is a pool whose driver is an issue638Driver.
type issue638Pool struct {
	Pool

	driver *issue638Driver
}

// Driver returns the stand-in driver.
func (p *issue638Pool) Driver() drivers.Driver {
	return p.driver
}

// Name returns the pool name.
func (p *issue638Pool) Name() string {
	return "pool1"
}

// TestIssue638MarkMissingSnapshots checks which target snapshots are marked as missing on storage.
func TestIssue638MarkMissingSnapshots(t *testing.T) {
	failure := errors.New("Issue 638 storage failure")
	both := []string{"s1", "s2"}

	rows := []struct {
		name      string
		source    []string
		target    []string
		driver    issue638Driver
		missing   []string
		listCalls int
		checked   []string
	}{
		{name: "all-listed", source: both, target: both, driver: issue638Driver{listed: both}, listCalls: 1},
		{name: "unlisted-absent", source: both, target: both, driver: issue638Driver{listed: []string{"s1"}}, missing: []string{"s2"}, listCalls: 1, checked: []string{"c1/s2"}},
		{name: "unlisted-present", source: both, target: both, driver: issue638Driver{listed: []string{"s1"}, present: map[string]bool{"c1/s2": true}}, listCalls: 1, checked: []string{"c1/s2"}},
		{name: "listing-fails", source: both, target: both, driver: issue638Driver{listed: []string{"s1"}, listErr: failure, present: map[string]bool{"c1/s1": true}}, missing: []string{"s2"}, listCalls: 1, checked: []string{"c1/s1", "c1/s2"}},
		{name: "listing-unsupported", source: []string{"s1"}, target: []string{"s1"}, driver: issue638Driver{listErr: drivers.ErrNotSupported}, missing: []string{"s1"}, listCalls: 1, checked: []string{"c1/s1"}},
		{name: "check-fails", source: []string{"s1"}, target: []string{"s1"}, driver: issue638Driver{checkErr: failure}, listCalls: 1, checked: []string{"c1/s1"}},
		{name: "check-unsupported", source: []string{"s1"}, target: []string{"s1"}, driver: issue638Driver{listErr: drivers.ErrNotSupported, checkErr: drivers.ErrNotSupported}, listCalls: 1, checked: []string{"c1/s1"}},
		{name: "target-only-not-checked", source: []string{"s1"}, target: both, driver: issue638Driver{listed: []string{"s1"}}, listCalls: 1},
		{name: "no-overlap-no-listing", source: []string{"s3"}, target: both, driver: issue638Driver{listErr: failure, checkErr: failure}},
		{name: "no-target", source: both, driver: issue638Driver{listErr: failure, checkErr: failure}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			driver := row.driver
			pool := &issue638Pool{driver: &driver}
			vol := drivers.NewVolume(&driver, "pool1", drivers.VolumeTypeContainer, drivers.ContentTypeFS, "c1", nil, nil)

			source := make([]ComparableSnapshot, 0, len(row.source))
			for _, name := range row.source {
				source = append(source, ComparableSnapshot{Name: name})
			}

			target := make([]ComparableSnapshot, 0, len(row.target))
			for _, name := range row.target {
				target = append(target, ComparableSnapshot{Name: name})
			}

			MarkMissingSnapshots(pool, vol, source, target, nil)

			var missing []string
			for _, snap := range target {
				if snap.Missing {
					missing = append(missing, snap.Name)
				}
			}

			require.Equal(t, row.missing, missing)
			require.Equal(t, row.listCalls, driver.listCalls, "Listings")
			require.Equal(t, row.checked, driver.checked, "Single checks")
		})
	}
}

// TestIssue638CompareMissingSnapshots checks that a target snapshot missing on storage is replaced by the source's.
func TestIssue638CompareMissingSnapshots(t *testing.T) {
	t1 := time.Unix(1700000000, 0)
	t2 := t1.Add(time.Hour)
	t3 := t2.Add(time.Hour)

	rows := []struct {
		name         string
		source       []ComparableSnapshot
		target       []ComparableSnapshot
		excludeOlder bool
		sync         []int
		del          []int
	}{
		{
			name:   "intact",
			source: []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "s2", CreationDate: t2}},
			target: []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "s2", CreationDate: t2}},
		},
		{
			name:   "missing",
			source: []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "s2", CreationDate: t2}},
			target: []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "s2", CreationDate: t2, Missing: true}},
			sync:   []int{1},
			del:    []int{1},
		},
		{
			name:         "missing-older-with-exclude-older",
			source:       []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "s2", CreationDate: t2}},
			target:       []ComparableSnapshot{{Name: "s1", CreationDate: t1, Missing: true}, {Name: "s2", CreationDate: t2}},
			excludeOlder: true,
			sync:         []int{0},
			del:          []int{0},
		},
		{
			name:         "missing-is-no-cut-off",
			source:       []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "x", CreationDate: t2}, {Name: "s3", CreationDate: t3}},
			target:       []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "s3", CreationDate: t3, Missing: true}},
			excludeOlder: true,
			sync:         []int{1, 2},
			del:          []int{1},
		},
		{
			name:   "missing-not-on-source",
			source: []ComparableSnapshot{{Name: "s1", CreationDate: t1}},
			target: []ComparableSnapshot{{Name: "s1", CreationDate: t1}, {Name: "t", CreationDate: t2, Missing: true}},
			del:    []int{1},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			sync, del := CompareSnapshots(row.source, row.target, row.excludeOlder)
			require.Equal(t, row.sync, sync, "Snapshots to sync")
			require.Equal(t, row.del, del, "Snapshots to delete")
		})
	}
}
