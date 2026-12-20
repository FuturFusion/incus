package drivers

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

var (
	errIssue580Resize = errors.New("Resize failed")
	errIssue580Back   = errors.New("Resize back failed")
)

// issue580WarnLogger counts warnings.
type issue580WarnLogger struct {
	logger.Logger

	warnings *int
}

// AddContext returns a logger that keeps counting.
func (l *issue580WarnLogger) AddContext(ctx logger.Ctx) logger.Logger {
	return &issue580WarnLogger{Logger: l.Logger.AddContext(ctx), warnings: l.warnings}
}

// Warn counts the warning.
func (l *issue580WarnLogger) Warn(msg string, args ...logger.Ctx) {
	*l.warnings++
	l.Logger.Warn(msg, args...)
}

// issue580Pool records the quota requests and answers them in order.
type issue580Pool struct {
	storagePools.Pool

	results []error
	quotas  [][2]string
}

// SetInstanceQuota returns the next result.
func (p *issue580Pool) SetInstanceQuota(inst instance.Instance, size string, vmStateSize string, op *operations.Operation) error {
	p.quotas = append(p.quotas, [2]string{size, vmStateSize})
	if len(p.quotas) > len(p.results) {
		return nil
	}

	return p.results[len(p.quotas)-1]
}

// TestIssue580SizeRestoredRoot checks which sizes are asked for and which ones the restored configuration keeps.
func TestIssue580SizeRestoredRoot(t *testing.T) {
	refused := storageDrivers.ErrCannotBeShrunk

	// Each root disk is a size and a state size.
	rows := []struct {
		name      string
		container bool
		diskOnly  bool
		profile   bool // The snapshot's root disk comes from a profile.
		current   [2]string
		source    [2]string
		results   []error
		skipped   bool // The content may not fit, so nothing is asked for.
		want      [][2]string
		wantRoot  [2]string
		wantErrs  []error
	}{
		{name: "full", current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, want: [][2]string{{"10GiB", ""}}, wantRoot: [2]string{"10GiB", ""}},
		{name: "full-kept", current: [2]string{"14GiB", "2GiB"}, source: [2]string{"10GiB", "1GiB"}, results: []error{refused}, want: [][2]string{{"10GiB", "1GiB"}, {"14GiB", "2GiB"}}, wantRoot: [2]string{"14GiB", "2GiB"}},
		{name: "full-kept-state-unset", current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", "1GiB"}, results: []error{errIssue580Resize}, want: [][2]string{{"10GiB", "1GiB"}, {"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "full-kept-state-only", current: [2]string{"10GiB", "2GiB"}, source: [2]string{"10GiB", "1GiB"}, results: []error{refused}, want: [][2]string{{"10GiB", "1GiB"}, {"10GiB", "2GiB"}}, wantRoot: [2]string{"10GiB", "2GiB"}},
		{name: "full-kept-profile", profile: true, current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, results: []error{refused}, want: [][2]string{{"10GiB", ""}, {"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "full-kept-container", container: true, current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, results: []error{refused}, want: [][2]string{{"10GiB", ""}, {"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "full-kept-unset", source: [2]string{"10GiB", "1GiB"}, results: []error{refused}, want: [][2]string{{"10GiB", "1GiB"}, {"", ""}}, wantRoot: [2]string{"", ""}},
		{name: "full-both-fail", current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, results: []error{errIssue580Resize, errIssue580Back}, want: [][2]string{{"10GiB", ""}, {"14GiB", ""}}, wantRoot: [2]string{"10GiB", ""}, wantErrs: []error{errIssue580Resize, errIssue580Back}},
		{name: "full-back-refused", current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, results: []error{errIssue580Resize, refused}, want: [][2]string{{"10GiB", ""}, {"14GiB", ""}}, wantRoot: [2]string{"10GiB", ""}, wantErrs: []error{errIssue580Resize, refused}},
		{name: "full-no-size", current: [2]string{"14GiB", ""}, wantRoot: [2]string{"", ""}},
		{name: "disk-only", diskOnly: true, current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, want: [][2]string{{"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "disk-only-source-unset", diskOnly: true, current: [2]string{"14GiB", ""}, want: [][2]string{{"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "disk-only-failed", diskOnly: true, current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, results: []error{errIssue580Resize}, want: [][2]string{{"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "disk-only-no-size", diskOnly: true, source: [2]string{"10GiB", ""}, wantRoot: [2]string{"", ""}},
		{name: "disk-only-state-only", diskOnly: true, current: [2]string{"", "2GiB"}, want: [][2]string{{"", "2GiB"}}, wantRoot: [2]string{"", "2GiB"}},
		{name: "disk-only-container", container: true, diskOnly: true, current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, want: [][2]string{{"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "disk-only-container-failed", container: true, diskOnly: true, current: [2]string{"14GiB", ""}, source: [2]string{"10GiB", ""}, results: []error{errIssue580Resize}, want: [][2]string{{"14GiB", ""}}, wantRoot: [2]string{"14GiB", ""}},
		{name: "disk-only-container-equal", container: true, diskOnly: true, current: [2]string{"10GiB", ""}, source: [2]string{"10240MiB", ""}, want: [][2]string{{"10GiB", ""}}, wantRoot: [2]string{"10GiB", ""}},
		{name: "disk-only-container-larger", container: true, diskOnly: true, current: [2]string{"10GiB", ""}, source: [2]string{"14GiB", ""}, skipped: true, wantRoot: [2]string{"10GiB", ""}},
		{name: "disk-only-container-source-unset", container: true, diskOnly: true, current: [2]string{"10GiB", ""}, skipped: true, wantRoot: [2]string{"10GiB", ""}},
		{name: "disk-only-container-no-size", container: true, diskOnly: true, source: [2]string{"10GiB", ""}, wantRoot: [2]string{"", ""}},
		{name: "disk-only-container-state-only", container: true, diskOnly: true, current: [2]string{"", "2GiB"}, source: [2]string{"", "2GiB"}, wantRoot: [2]string{"", "2GiB"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dbType := instancetype.VM
			if row.container {
				dbType = instancetype.Container
			}

			current := deviceConfig.Devices{"root": issue580Root(row.current[0], row.current[1]), "eth0": {"type": "none"}}
			source := deviceConfig.Devices{"root": issue580Root(row.source[0], row.source[1]), "eth1": {"type": "none"}}
			source["root"]["boot.priority"] = "5"

			warnings := 0
			d := &common{dbType: dbType, localDevices: current.Clone(), expandedDevices: current.Clone(), logger: &issue580WarnLogger{Logger: logger.Log, warnings: &warnings}}
			snapshot := &common{dbType: dbType, localDevices: source.Clone(), expandedDevices: source.Clone(), logger: logger.Log}
			if row.profile {
				snapshot.profiles = []api.Profile{{Name: "default", ProfilePut: api.ProfilePut{Devices: deviceConfig.Devices{"root": source["root"]}.CloneNative()}}}
				delete(snapshot.localDevices, "root")
			}

			args := db.InstanceArgs{Devices: snapshot.localDevices, Profiles: snapshot.profiles}
			wantDevices := source.Clone()
			if row.diskOnly {
				args = db.InstanceArgs{Devices: d.localDevices, Profiles: d.profiles}
				wantDevices = current.Clone()
			}

			wantLocal := snapshot.localDevices.Clone()
			pool := &issue580Pool{results: row.results}
			err := d.sizeRestoredRoot(&qemu{common: *d}, pool, &qemu{common: *snapshot}, &args)

			require.Equal(t, row.want, pool.quotas)
			require.Equal(t, row.skipped || len(row.results) > 0, warnings == 1)

			root := issue580Root(row.wantRoot[0], row.wantRoot[1])
			priority, ok := wantDevices["root"]["boot.priority"]
			if ok {
				root["boot.priority"] = priority
			}

			wantDevices["root"] = root
			require.Equal(t, wantDevices, db.ExpandInstanceDevices(args.Devices, args.Profiles))
			require.Equal(t, current, d.localDevices)
			require.Equal(t, current, d.expandedDevices)
			require.Equal(t, wantLocal, snapshot.localDevices)
			require.Equal(t, source, snapshot.expandedDevices)

			if row.profile {
				require.Equal(t, root, args.Devices["root"])
				require.Equal(t, map[string]string(source["root"]), args.Profiles[0].Devices["root"])
			}

			if row.wantErrs == nil {
				require.NoError(t, err)
			}

			for _, wantErr := range row.wantErrs {
				require.ErrorIs(t, err, wantErr)
			}
		})
	}
}
