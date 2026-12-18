package drivers

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/shared/api"
)

const issue395SentinelName = "issue395-checkpoint"

// issue395RestoreFixture holds a stopped instance and its restore observations.
type issue395RestoreFixture struct {
	inst         instance.Instance
	c            *common
	source       instance.Instance
	callsPath    string
	sentinelPath string
	eventMu      sync.Mutex
	captured     []api.Event
}

// issue395NewRestoreFixture prepares the shared restore fixture and fake container checkpoint.
func issue395NewRestoreFixture(t *testing.T, driver string, name string, marked bool, sourceStateful bool, failMigrate bool) *issue395RestoreFixture {
	t.Helper()

	if driver == "lxc" && os.Geteuid() != 0 {
		t.Skip("Container restore tests require root")
	}

	config := issue363RuntimeConfig("old", "g-old")
	config["volatile.last_state.power"] = instance.PowerStateStopped
	config["volatile.last_state.ready"] = "false"
	sourceConfig := issue363RuntimeConfig("snapshot", "g-new")
	if driver == "lxc" {
		config["security.privileged"] = "true"
		config["migration.stateful"] = "true"
		sourceConfig["security.privileged"] = "true"
		sourceConfig["migration.stateful"] = "true"
	}

	inst, c, _ := issue363Instance(t, driver, name, false, false, config)
	fixture := &issue395RestoreFixture{
		inst:   inst,
		c:      c,
		source: issue363Source(t, inst, c, sourceConfig, sourceStateful),
	}

	c.state.Events = events.NewServer(false, false, func(event api.Event) {
		fixture.eventMu.Lock()
		defer fixture.eventMu.Unlock()

		fixture.captured = append(fixture.captured, event)
	})

	if marked {
		err := c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateInstanceStatefulFlag(ctx, c.id, true)
		})
		require.NoError(t, err)

		c.stateful = true
	}

	if driver != "lxc" {
		return fixture
	}

	d, ok := inst.(*lxc)
	require.True(t, ok)

	err := c.state.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		config, err := clusterConfig.Load(ctx, tx)
		if err != nil {
			return err
		}

		c.state.GlobalConfig = config
		return nil
	})
	require.NoError(t, err)

	require.NoError(t, os.MkdirAll(d.RootfsPath(), 0o755))
	require.NoError(t, os.MkdirAll(c.StatePath(), 0o700))
	fixture.sentinelPath = filepath.Join(c.StatePath(), issue395SentinelName)
	require.NoError(t, os.WriteFile(fixture.sentinelPath, []byte("checkpoint\n"), 0o600))

	bin := t.TempDir()
	fixture.callsPath = filepath.Join(bin, "forkmigrate.log")
	require.NoError(t, os.WriteFile(fixture.callsPath, nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "criu"), []byte("#!/bin/sh\nexit 0\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("ISSUE395_FORKMIGRATE_LOG", fixture.callsPath)

	status := "0"
	if failMigrate {
		status = "1"
	}

	t.Setenv("ISSUE395_FORKMIGRATE_STATUS", status)

	script := "#!/bin/sh\n" +
		"printf '%s\\n' \"$@\" >> \"$ISSUE395_FORKMIGRATE_LOG\" || exit 1\n" +
		"if [ \"$#\" -ne 6 ] || [ \"$1\" != forkmigrate ] || [ ! -f \"$5/" + issue395SentinelName + "\" ]; then\n" +
		"\texit 1\n" +
		"fi\n" +
		"exit \"$ISSUE395_FORKMIGRATE_STATUS\"\n"
	fake := filepath.Join(bin, "incusd-fake")
	require.NoError(t, os.WriteFile(fake, []byte(script), 0o755))
	c.state.OS.ExecPath = fake

	return fixture
}

// issue395AssertMigrateCalls checks the number and arguments of fake checkpoint restores.
func issue395AssertMigrateCalls(t *testing.T, fixture *issue395RestoreFixture, count int) {
	t.Helper()

	data, err := os.ReadFile(fixture.callsPath)
	require.NoError(t, err)
	if count == 0 {
		require.Empty(t, string(data))
		return
	}

	require.Equal(t, 1, count)
	args := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	require.Len(t, args, 6)
	require.Equal(t, "forkmigrate", args[0])
	require.Equal(t, fixture.inst.Name(), args[1])
	require.Equal(t, fixture.c.state.OS.LxcPath, args[2])
	require.NotEmpty(t, args[3])
	require.Equal(t, fixture.c.StatePath(), args[4])
	require.Equal(t, "false", args[5])
}

// issue395AssertRestoredEvents counts all restored events before checking snapshot metadata.
func issue395AssertRestoredEvents(t *testing.T, fixture *issue395RestoreFixture, count int) {
	t.Helper()

	fixture.eventMu.Lock()
	captured := append([]api.Event(nil), fixture.captured...)
	fixture.eventMu.Unlock()

	var restored []api.EventLifecycle
	for _, event := range captured {
		if event.Type != "lifecycle" {
			continue
		}

		var lifecycle api.EventLifecycle
		err := json.Unmarshal(event.Metadata, &lifecycle)
		require.NoError(t, err)
		if lifecycle.Action == "instance-restored" {
			restored = append(restored, lifecycle)
		}
	}

	require.Len(t, restored, count)
	if count == 0 {
		return
	}

	require.Equal(t, fixture.source.Name(), restored[0].Context["snapshot"])
}

// TestIssue395RestoreStatefulFlag checks persisted and in-memory markers after successful restores.
func TestIssue395RestoreStatefulFlag(t *testing.T) {
	tests := []struct {
		name           string
		driver         string
		marked         bool
		sourceStateful bool
		stateful       bool
		diskOnly       bool
	}{
		{name: "01-qemu-full", driver: "qemu", marked: true},
		{name: "02-qemu-disk-only", driver: "qemu", marked: true, diskOnly: true},
		{name: "03-lxc-full", driver: "lxc", marked: true},
		{name: "04-lxc-disk-only", driver: "lxc", marked: true, diskOnly: true},
		{name: "05-qemu-stateful-source", driver: "qemu", marked: true, sourceStateful: true},
		{name: "06-lxc-stateful-source", driver: "lxc", marked: true, sourceStateful: true},
		{name: "07-lxc-stateful-full", driver: "lxc", marked: true, sourceStateful: true, stateful: true},
		{name: "08-lxc-stateful-disk-only", driver: "lxc", marked: true, sourceStateful: true, stateful: true, diskOnly: true},
		{name: "09-lxc-stateful-unmarked", driver: "lxc", sourceStateful: true, stateful: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := issue395NewRestoreFixture(t, tt.driver, "issue395-"+tt.name, tt.marked, tt.sourceStateful, false)
			err := issue363Restore(t, fixture.inst, nil, fixture.source, tt.stateful, tt.diskOnly)
			require.NoError(t, err)

			if tt.driver == "lxc" {
				if tt.stateful {
					issue395AssertMigrateCalls(t, fixture, 1)
					_, err := os.Stat(fixture.c.StatePath())
					require.ErrorIs(t, err, os.ErrNotExist)
				} else {
					issue395AssertMigrateCalls(t, fixture, 0)
				}
			}

			stored := issue363ReadStoredInstance(t, fixture.c)
			require.False(t, stored.record.Stateful)
			require.False(t, fixture.inst.IsStateful())
		})
	}
}

// TestIssue385RestoreLifecycle checks successful restore events and failure suppression.
func TestIssue385RestoreLifecycle(t *testing.T) {
	tests := []struct {
		name           string
		marked         bool
		sourceStateful bool
		stateful       bool
		diskOnly       bool
		failMigrate    bool
		wantError      string
		wantCalls      int
		wantEvents     int
	}{
		{name: "10-stateless-control", wantEvents: 1},
		{name: "11-stateful-full", sourceStateful: true, stateful: true, wantCalls: 1, wantEvents: 1},
		{name: "12-stateful-disk-only", sourceStateful: true, stateful: true, diskOnly: true, wantCalls: 1, wantEvents: 1},
		{name: "13-reject-stateless-source", marked: true, stateful: true, wantError: issue363StateError},
		{name: "14-migration-failure", sourceStateful: true, stateful: true, failMigrate: true, wantError: "Failed taking stateful checkpoint", wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fixture := issue395NewRestoreFixture(t, "lxc", "issue385-"+tt.name, tt.marked, tt.sourceStateful, tt.failMigrate)
			err := issue363Restore(t, fixture.inst, nil, fixture.source, tt.stateful, tt.diskOnly)
			if tt.wantError != "" {
				require.Error(t, err)
				require.ErrorContains(t, err, tt.wantError)
			} else {
				require.NoError(t, err)
			}

			issue395AssertMigrateCalls(t, fixture, tt.wantCalls)
			issue395AssertRestoredEvents(t, fixture, tt.wantEvents)

			if tt.wantError == issue363StateError {
				stored := issue363ReadStoredInstance(t, fixture.c)
				require.True(t, stored.record.Stateful)
				require.True(t, fixture.inst.IsStateful())

				data, err := os.ReadFile(fixture.sentinelPath)
				require.NoError(t, err)
				require.Equal(t, "checkpoint\n", string(data))
			}
		})
	}
}
