//go:build !windows

package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

// issue490Instance returns an instance of the given type and status on the given member, none on a standalone server.
func issue490Instance(instType api.InstanceType, status api.StatusCode, location string) api.Instance {
	return api.Instance{Type: string(instType), Status: status.String(), StatusCode: status, Location: location, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}}
}

// issue490Run runs the command under the fixtures' deadline and returns what it wrote to stderr and its error.
func issue490Run(t *testing.T, run func() error) (string, error) {
	t.Helper()

	var err error
	stderr := bug109Stderr(t, func() {
		result := make(chan error, 1)
		go func() {
			result <- run()
		}()

		select {
		case err = <-result:
		case <-time.After(backupMoveTimeout):
			require.FailNow(t, "The command did not finish before the test deadline")
		}
	})

	return stderr, err
}

// TestIssue490MoveLocalCopyGuard checks that a move by copy refuses a running source when the copy stays on its server, which drops the running state.
func TestIssue490MoveLocalCopyGuard(t *testing.T) {
	base := []string{"container_backup", "container_push", "container_push_target", "container_incremental_copy", "dependent", "custom_volume_backup"}
	with := func(extensions ...string) []string {
		return append(append([]string{}, base...), extensions...)
	}

	liveVM := func(status api.StatusCode) api.Instance {
		inst := issue490Instance(api.InstanceTypeVM, status, "m1")
		inst.Config["migration.stateful"] = "true"
		return inst
	}

	ephemeral := issue490Instance(api.InstanceTypeContainer, api.Running, "m1")
	ephemeral.Ephemeral = true

	create := "POST /1.0/instances"
	migrate := "POST /1.0/instances/c1"
	stopSource := "PUT /1.0/instances/c1/state"
	startTarget := "PUT /1.0/instances/c2/state"
	deleteSource := "DELETE /1.0/instances/c1"

	for _, tc := range []struct {
		name       string
		instance   api.Instance
		extensions []string
		server     string
		remote     string
		args       []string
		flags      func(c *cmdMove)
		refused    bool
		wantSrc    []string
		wantDst    []string
	}{
		{name: "other-member-vm-push", instance: liveVM(api.Running), extensions: with("cluster_internal_copy", "fincus_instance_migration_move"), args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagMode = "push"; c.flagTarget = "m2" }, refused: true},
		{name: "project-ephemeral-relay", instance: ephemeral, extensions: with("cluster_internal_copy", "container_copy_project"), args: []string{"c1", "c1"}, flags: func(c *cmdMove) { c.flagMode = "relay"; c.flagTargetProject = "p2" }, refused: true},
		{name: "same-member-vm-push", instance: issue490Instance(api.InstanceTypeVM, api.Running, "m1"), extensions: base, args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagMode = "push"; c.flagTarget = "m1" }, refused: true},
		{name: "standalone-ready-storage", instance: issue490Instance(api.InstanceTypeVM, api.Ready, ""), extensions: with("fincus_instance_migration_move"), args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagMode = "relay"; c.flagStorage = "p2" }, refused: true},
		{name: "alias-remotes", instance: issue490Instance(api.InstanceTypeVM, api.Running, ""), extensions: with("fincus_instance_migration_move"), remote: "alias", args: []string{"src:c1", "alias:c2"}, refused: true},
		{name: "stopped-control", instance: liveVM(api.Stopped), extensions: with("cluster_internal_copy", "fincus_instance_migration_move"), args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagMode = "push"; c.flagTarget = "m2" }, wantSrc: []string{create, deleteSource}},
		{name: "stateless-control", instance: liveVM(api.Running), extensions: with("cluster_internal_copy", "fincus_instance_migration_move"), args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagMode = "push"; c.flagTarget = "m2"; c.flagStateless = true }, wantSrc: []string{create, startTarget, stopSource, deleteSource}},
		{name: "cross-server-control", instance: issue490Instance(api.InstanceTypeVM, api.Running, ""), extensions: with("fincus_instance_migration_move"), remote: "dst", args: []string{"src:c1", "dst:c2"}, wantSrc: []string{migrate, stopSource, deleteSource}, wantDst: []string{create}},
		{name: "same-endpoint-migration", instance: issue490Instance(api.InstanceTypeVM, api.Running, "m1"), extensions: with("fincus_instance_migration_move"), server: "m1", args: []string{"c1", "c2"}, flags: func(c *cmdMove) { c.flagStorage = "p2" }, wantSrc: []string{migrate, create, stopSource, deleteSource}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			server := tc.server
			if server == "" {
				server = "src"
			}

			source := newBackupMoveRemote(t, dir, server, tc.instance)
			source.setExtensions(tc.extensions...)
			remotes := map[string]cliconfig.Remote{"src": {Addrs: []string{"unix://" + source.path}, Protocol: "incus"}}

			// A second remote name either reaches the same server or a server of its own.
			var target *backupMoveRemote
			switch tc.remote {
			case "alias":
				remotes["alias"] = cliconfig.Remote{Addrs: []string{"unix://" + source.path}, Protocol: "incus"}
			case "dst":
				target = newBackupMoveRemote(t, dir, "dst", issue490Instance(api.InstanceType(tc.instance.Type), api.Stopped, ""))
				target.setExtensions(tc.extensions...)
				remotes["dst"] = cliconfig.Remote{Addrs: []string{"unix://" + target.path}, Protocol: "incus"}
			}

			c := cmdMove{global: &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "src", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}}
			cmd := c.command()
			if tc.flags != nil {
				tc.flags(&c)
			}

			stderr, err := issue490Run(t, func() error { return c.run(cmd, tc.args) })

			if !tc.refused {
				require.NoError(t, err)
				require.Equal(t, tc.wantSrc, source.recorded())
				if target != nil {
					require.Equal(t, tc.wantDst, target.recorded())
				}

				return
			}

			for _, part := range []string{"Can't move running instance", "c1", "doesn't transfer its running state", "Stop the instance first", "--stateless", "changes made during the move are lost"} {
				require.ErrorContains(t, err, part)
			}

			// Nothing may be copied, stopped or deleted, and the refusal comes before the hand-over warning.
			require.Empty(t, source.recorded(), "The source server was changed")
			require.NotContains(t, stderr, "does not support stopping the source")
		})
	}
}

// TestIssue490CopyRunningLocalInstance checks that a running instance can still be copied within its server.
func TestIssue490CopyRunningLocalInstance(t *testing.T) {
	source := newBackupMoveRemote(t, t.TempDir(), "src", issue490Instance(api.InstanceTypeVM, api.Running, ""))
	remotes := map[string]cliconfig.Remote{"src": {Addrs: []string{"unix://" + source.path}, Protocol: "incus"}}

	c := cmdCopy{global: &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "src", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}}
	cmd := c.command()
	c.flagMode = "push"

	_, err := issue490Run(t, func() error { return c.run(cmd, []string{"c1", "c2"}) })
	require.NoError(t, err)
	require.Equal(t, []string{"POST /1.0/instances"}, source.recorded())
}
