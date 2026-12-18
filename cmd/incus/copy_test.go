package main

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
)

// bug123CopyServer fakes one remote of a refresh copy for copyOrMove.
type bug123CopyServer struct {
	incus.InstanceServer

	entry    api.Instance
	gets     []string
	copyArgs *incus.InstanceCopyArgs
	updates  []api.InstancePut
}

// HasExtension reports support for extensions used by the copy path.
func (s *bug123CopyServer) HasExtension(string) bool {
	return true
}

// GetInstance records the requested name and returns the fixture instance.
func (s *bug123CopyServer) GetInstance(name string) (*api.Instance, string, error) {
	s.gets = append(s.gets, name)
	return &s.entry, "bug123-etag", nil
}

// CopyInstance records the copy arguments and returns a completed transfer.
func (s *bug123CopyServer) CopyInstance(_ incus.InstanceServer, _ api.Instance, args *incus.InstanceCopyArgs) (incus.RemoteOperation, error) {
	s.copyArgs = args
	return &bug123CopyRemoteOperation{}, nil
}

// UpdateInstance records the update and returns a successful operation.
func (s *bug123CopyServer) UpdateInstance(_ string, put api.InstancePut, _ string) (incus.Operation, error) {
	s.updates = append(s.updates, put)
	return &bug123CopyOperation{}, nil
}

// bug123CopyRemoteOperation is a transfer that succeeds at once.
type bug123CopyRemoteOperation struct {
	incus.RemoteOperation
}

// AddHandler accepts the progress handler without invoking it.
func (o *bug123CopyRemoteOperation) AddHandler(func(api.Operation)) (*incus.EventTarget, error) {
	return nil, nil
}

// Wait completes the transfer immediately.
func (o *bug123CopyRemoteOperation) Wait() error {
	return nil
}

// bug123CopyOperation is an update that succeeds at once.
type bug123CopyOperation struct {
	incus.Operation
}

// AddHandler accepts the progress handler without invoking it.
func (o *bug123CopyOperation) AddHandler(func(api.Operation)) (*incus.EventTarget, error) {
	return nil, nil
}

// Wait completes the update immediately.
func (o *bug123CopyOperation) Wait() error {
	return nil
}

// bug123CopyRoot returns a root disk device on the given pool.
func bug123CopyRoot(pool string) api.DevicesMap {
	return api.DevicesMap{"root": {"type": "disk", "path": "/", "pool": pool}}
}

// TestBug123CopyRefreshPreservesRootPool checks the pool sent in the post-refresh update.
func TestBug123CopyRefreshPreservesRootPool(t *testing.T) {
	for _, name := range []string{"profile-root", "local-root"} {
		t.Run(name, func(t *testing.T) {
			source := &bug123CopyServer{
				entry: api.Instance{
					InstancePut: api.InstancePut{
						Config:   api.ConfigMap{},
						Devices:  bug123CopyRoot("pool-a"),
						Profiles: []string{"default"},
					},
					Name:       "c1",
					Type:       string(api.InstanceTypeContainer),
					StatusCode: api.Stopped,
				},
			}

			target := &bug123CopyServer{
				entry: api.Instance{
					InstancePut: api.InstancePut{
						Config:   api.ConfigMap{},
						Devices:  api.DevicesMap{},
						Profiles: []string{"default"},
					},
					Name:            "c1",
					ExpandedDevices: bug123CopyRoot("pool-b"),
				},
			}

			if name == "local-root" {
				target.entry.Devices = bug123CopyRoot("pool-b")
			}

			c := cmdCopy{global: &cmdGlobal{flagQuiet: true}, flagRefresh: true}
			src := &u.Parsed{
				RemoteServer: source,
				RemoteObject: &u.Parsed{
					List: []*u.Parsed{{String: "c1"}, {Skipped: true}},
				},
			}

			dst := &u.Parsed{RemoteServer: target, RemoteObject: &u.Parsed{String: "c1"}}

			err := c.copyOrMove(&cobra.Command{Use: "copy"}, src, dst, true, 0, false, false, "pull", "", false)
			require.NoError(t, err)
			require.Equal(t, []string{"c1"}, source.gets)
			require.Equal(t, []string{"c1"}, target.gets)
			require.NotNil(t, target.copyArgs)
			require.True(t, target.copyArgs.Refresh)
			require.Len(t, target.updates, 1)
			require.Equal(t, "pool-b", target.updates[0].Devices["root"]["pool"])
		})
	}
}
