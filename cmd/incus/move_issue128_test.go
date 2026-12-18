//go:build !windows

package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/cliconfig"
)

var (
	errIssue128CopyRefused     = errors.New("issue128 copy refused")
	errIssue128SnapshotRefused = errors.New("issue128 snapshot refused")
)

// issue128Server fakes one remote of a move for copyOrMove, holding an instance in the given status.
type issue128Server struct {
	incus.InstanceServer

	url      string
	instType string
	status   api.StatusCode
	missing  string

	args            *incus.InstanceCopyArgs
	copies          int
	snapshotDeletes []string
	snapshotCreates []string
}

// HasExtension reports every extension but the missing one as supported.
func (s *issue128Server) HasExtension(name string) bool {
	return name != s.missing
}

// GetConnectionInfo returns the fake server's connection identity.
func (s *issue128Server) GetConnectionInfo() (*incus.ConnectionInfo, error) {
	return &incus.ConnectionInfo{URL: s.url}, nil
}

// GetInstance returns the instance in its configured status.
func (s *issue128Server) GetInstance(name string) (*api.Instance, string, error) {
	return &api.Instance{Name: name, Type: s.instType, Status: s.status.String(), StatusCode: s.status, InstancePut: api.InstancePut{Config: map[string]string{"volatile.uuid": "issue128"}, Devices: map[string]map[string]string{}}}, "", nil
}

// CopyInstance records the copy arguments and refuses the copy.
func (s *issue128Server) CopyInstance(_ incus.InstanceServer, _ api.Instance, args *incus.InstanceCopyArgs) (incus.RemoteOperation, error) {
	s.args = args
	s.copies++

	return nil, errIssue128CopyRefused
}

// DeleteInstanceSnapshot records the delete and fails it.
func (s *issue128Server) DeleteInstanceSnapshot(_ string, name string) (incus.Operation, error) {
	s.snapshotDeletes = append(s.snapshotDeletes, name)

	return nil, errors.New("issue128 snapshot not found")
}

// CreateInstanceSnapshot records the snapshot and refuses it.
func (s *issue128Server) CreateInstanceSnapshot(_ string, snapshot api.InstanceSnapshotsPost) (incus.Operation, error) {
	s.snapshotCreates = append(s.snapshotCreates, snapshot.Name)

	return nil, errIssue128SnapshotRefused
}

// issue128CopyOrMove moves "v1" between the two fakes through copyOrMove and returns what was written to stderr and the error.
func issue128CopyOrMove(t *testing.T, c *cmdCopy, source *issue128Server, target *issue128Server, stateful bool, instanceOnly bool) (string, error) {
	t.Helper()

	src := &u.Parsed{RemoteServer: source, RemoteObject: &u.Parsed{String: "v1"}}
	dst := &u.Parsed{RemoteServer: target, RemoteObject: &u.Parsed{String: "v1"}}

	var err error
	stderr := bug109Stderr(t, func() {
		err = c.copyOrMove(&cobra.Command{Use: "move"}, src, dst, true, -1, stateful, instanceOnly, "pull", "", true)
	})

	return stderr, err
}

// TestIssue128StatelessMoveStartsReadyTarget checks that a stateless move of a guest that reported itself ready starts it again on the target.
func TestIssue128StatelessMoveStartsReadyTarget(t *testing.T) {
	for _, tc := range []struct {
		name     string
		instType string
		status   api.StatusCode
		started  bool
	}{
		{name: "running-container", instType: "container", status: api.Running, started: true},
		{name: "ready-container", instType: "container", status: api.Ready, started: true},
		{name: "running-vm", instType: "virtual-machine", status: api.Running, started: true},
		{name: "ready-vm", instType: "virtual-machine", status: api.Ready, started: true},
		{name: "stopped-container", instType: "container", status: api.Stopped},
		{name: "frozen-container", instType: "container", status: api.Frozen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			source := newBackupMoveRemote(t, dir, "src", api.Instance{Type: tc.instType, Status: tc.status.String(), StatusCode: tc.status, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}})
			target := newBackupMoveRemote(t, dir, "dst", api.Instance{Type: tc.instType, Status: api.Stopped.String(), StatusCode: api.Stopped, InstancePut: api.InstancePut{Config: map[string]string{}, Devices: map[string]map[string]string{}}})
			remotes := map[string]cliconfig.Remote{
				"src": {Addrs: []string{"unix://" + source.path}, Protocol: "incus"},
				"dst": {Addrs: []string{"unix://" + target.path}, Protocol: "incus"},
			}

			c := cmdMove{global: &cmdGlobal{conf: &cliconfig.Config{DefaultRemote: "src", ConfigDir: t.TempDir(), Remotes: remotes}, flagQuiet: true}}
			cmd := c.command()
			c.flagStateless = true

			result := make(chan error, 1)
			go func() {
				result <- c.run(cmd, []string{"src:c1", "dst:"})
			}()

			select {
			case err := <-result:
				require.NoError(t, err)
			case <-time.After(backupMoveTimeout):
				require.FailNow(t, "Move did not finish before the test deadline")
			}

			want := []string{"POST /1.0/instances"}
			if tc.started {
				want = append(want, "PUT /1.0/instances/c1/state")
			}

			require.Equal(t, want, target.recorded())
			require.Contains(t, source.recorded(), "DELETE /1.0/instances/c1", "The source wasn't deleted")
		})
	}
}

// TestIssue128LiveMoveOfReadyVM checks that a live move of a virtual machine that reported itself ready asks the source to stop once handed over.
func TestIssue128LiveMoveOfReadyVM(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    api.StatusCode
		supported bool
	}{
		{name: "running", status: api.Running, supported: true},
		{name: "ready", status: api.Ready, supported: true},
		{name: "running-old-source", status: api.Running},
		{name: "ready-old-source", status: api.Ready},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &issue128Server{url: "https://source.invalid", instType: string(api.InstanceTypeVM), status: tc.status}
			if !tc.supported {
				source.missing = "fincus_instance_migration_move"
			}

			target := &issue128Server{url: "https://target.invalid", instType: string(api.InstanceTypeVM), status: api.Stopped}

			stderr, err := issue128CopyOrMove(t, &cmdCopy{global: &cmdGlobal{flagQuiet: true}}, source, target, true, false)
			require.ErrorIs(t, err, errIssue128CopyRefused)
			require.NotNil(t, target.args, "The copy wasn't started")
			require.True(t, target.args.Live, "The move wasn't requested live")
			require.Equal(t, tc.supported, target.args.Move, "Unexpected move intent")
			require.Equal(t, !tc.supported, strings.Contains(stderr, "does not support stopping the source"), "Unexpected warning: %q", stderr)
		})
	}
}

// TestIssue128NearLiveMoveOfReadyContainer checks that a stateless incremental move of a container that reported itself ready takes the near-live route.
func TestIssue128NearLiveMoveOfReadyContainer(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       api.StatusCode
		instanceOnly bool
		nearLive     bool
	}{
		{name: "running", status: api.Running, nearLive: true},
		{name: "ready", status: api.Ready, nearLive: true},
		{name: "ready-instance-only", status: api.Ready, instanceOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &issue128Server{url: "https://source.invalid", instType: "container", status: tc.status}
			target := &issue128Server{url: "https://target.invalid", instType: "container", status: api.Stopped}

			c := &cmdCopy{global: &cmdGlobal{flagQuiet: true}, flagRefresh: true}
			_, err := issue128CopyOrMove(t, c, source, target, false, tc.instanceOnly)

			if !tc.nearLive {
				require.ErrorIs(t, err, errIssue128CopyRefused)
				require.Equal(t, 1, target.copies)
				require.Empty(t, source.snapshotCreates)
				require.Empty(t, source.snapshotDeletes)

				return
			}

			require.ErrorIs(t, err, errIssue128SnapshotRefused)
			require.Zero(t, target.copies, "The move wasn't done near-live")
			require.Equal(t, []string{"move-of-issue128-1"}, source.snapshotDeletes)
			require.Equal(t, []string{"move-of-issue128-1"}, source.snapshotCreates)
		})
	}
}
