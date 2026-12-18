package main

import (
	"errors"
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
	copies   int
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
	s.copies++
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

// copyRefreshVolatileServer fakes the destination of a refresh copy, adding the project lookup.
type copyRefreshVolatileServer struct {
	bug123CopyServer

	project    *api.Project
	projectErr error
	projects   []string
}

// GetProject records the requested name and returns the fixture project or error.
func (s *copyRefreshVolatileServer) GetProject(name string) (*api.Project, string, error) {
	s.projects = append(s.projects, name)
	if s.projectErr != nil {
		return nil, "", s.projectErr
	}

	return s.project, "", nil
}

// copyRefreshVolatileFixture returns the source and target configs and the expected restricted and unrestricted updates.
func copyRefreshVolatileFixture(instanceType api.InstanceType) (api.ConfigMap, api.ConfigMap, api.ConfigMap, api.ConfigMap) {
	if instanceType == api.InstanceTypeContainer {
		source := api.ConfigMap{
			"limits.cpu":                      "2",
			"security.idmap.isolated":         "true",
			"user.note":                       "source",
			"volatile.base_image":             "source-image",
			"volatile.eth0.host_name":         "vethsource",
			"volatile.eth0.hwaddr":            "00:16:3e:00:00:01",
			"volatile.eth0.last_state.hwaddr": "00:16:3e:00:00:02",
			"volatile.idmap.base":             "165536",
			"volatile.idmap.next":             "[source-next]",
			"volatile.last_state.idmap":       "[source-last]",
			"volatile.last_state.power":       "RUNNING",
			"volatile.root.apply_quota":       "true",
			"volatile.uuid":                   "source-uuid",
			"volatile.uuid.generation":        "source-generation",
		}

		target := api.ConfigMap{
			"limits.cpu":                "1",
			"security.idmap.isolated":   "true",
			"user.note":                 "target",
			"user.target-only":          "target",
			"volatile.apply_template":   "copy",
			"volatile.base_image":       "target-image",
			"volatile.eth0.hwaddr":      "00:16:3e:00:00:0a",
			"volatile.idmap.base":       "231072",
			"volatile.idmap.current":    "[target-current]",
			"volatile.idmap.next":       "[target-next]",
			"volatile.last_state.idmap": "[target-last]",
			"volatile.last_state.power": "STOPPED",
			"volatile.uuid":             "target-uuid",
			"volatile.uuid.generation":  "target-generation",
		}

		restricted := api.ConfigMap{
			"limits.cpu":                      "2",
			"security.idmap.isolated":         "true",
			"user.note":                       "source",
			"volatile.base_image":             "source-image",
			"volatile.eth0.hwaddr":            "00:16:3e:00:00:01",
			"volatile.eth0.last_state.hwaddr": "00:16:3e:00:00:02",
			"volatile.idmap.base":             "231072",
			"volatile.idmap.current":          "[target-current]",
			"volatile.idmap.next":             "[target-next]",
			"volatile.last_state.idmap":       "[target-last]",
			"volatile.root.apply_quota":       "true",
			"volatile.uuid":                   "target-uuid",
			"volatile.uuid.generation":        "target-generation",
		}

		unrestricted := api.ConfigMap{
			"limits.cpu":                      "2",
			"security.idmap.isolated":         "true",
			"user.note":                       "source",
			"volatile.base_image":             "source-image",
			"volatile.eth0.host_name":         "vethsource",
			"volatile.eth0.hwaddr":            "00:16:3e:00:00:01",
			"volatile.eth0.last_state.hwaddr": "00:16:3e:00:00:02",
			"volatile.idmap.base":             "231072",
			"volatile.idmap.current":          "[target-current]",
			"volatile.idmap.next":             "[target-next]",
			"volatile.last_state.idmap":       "[source-last]",
			"volatile.root.apply_quota":       "true",
			"volatile.uuid":                   "source-uuid",
			"volatile.uuid.generation":        "source-generation",
		}

		return source, target, restricted, unrestricted
	}

	source := api.ConfigMap{
		"limits.cpu":                      "2",
		"user.note":                       "source",
		"volatile.base_image":             "source-image",
		"volatile.eth0.host_name":         "tapsource",
		"volatile.eth0.hwaddr":            "00:16:3e:00:00:01",
		"volatile.eth0.last_state.hwaddr": "00:16:3e:00:00:02",
		"volatile.last_state.power":       "RUNNING",
		"volatile.root.apply_quota":       "true",
		"volatile.uuid":                   "source-uuid",
		"volatile.uuid.generation":        "source-generation",
		"volatile.vm.rtc_adjustment":      "18000",
		"volatile.vm.rtc_offset":          "-60",
	}

	target := api.ConfigMap{
		"limits.cpu":                 "1",
		"user.note":                  "target",
		"user.target-only":           "target",
		"volatile.apply_template":    "copy",
		"volatile.base_image":        "target-image",
		"volatile.eth0.hwaddr":       "00:16:3e:00:00:0a",
		"volatile.last_state.power":  "STOPPED",
		"volatile.uuid":              "target-uuid",
		"volatile.uuid.generation":   "target-generation",
		"volatile.vm.rtc_adjustment": "3600",
		"volatile.vm.rtc_offset":     "0",
		"volatile.vsock_id":          "42",
	}

	restricted := api.ConfigMap{
		"limits.cpu":                      "2",
		"user.note":                       "source",
		"volatile.base_image":             "source-image",
		"volatile.eth0.hwaddr":            "00:16:3e:00:00:01",
		"volatile.eth0.last_state.hwaddr": "00:16:3e:00:00:02",
		"volatile.root.apply_quota":       "true",
		"volatile.uuid":                   "target-uuid",
		"volatile.uuid.generation":        "target-generation",
		"volatile.vm.rtc_adjustment":      "18000",
		"volatile.vm.rtc_offset":          "-60",
		"volatile.vsock_id":               "42",
	}

	unrestricted := api.ConfigMap{
		"limits.cpu":                      "2",
		"user.note":                       "source",
		"volatile.base_image":             "source-image",
		"volatile.eth0.host_name":         "tapsource",
		"volatile.eth0.hwaddr":            "00:16:3e:00:00:01",
		"volatile.eth0.last_state.hwaddr": "00:16:3e:00:00:02",
		"volatile.root.apply_quota":       "true",
		"volatile.uuid":                   "source-uuid",
		"volatile.uuid.generation":        "source-generation",
		"volatile.vm.rtc_adjustment":      "18000",
		"volatile.vm.rtc_offset":          "-60",
	}

	return source, target, restricted, unrestricted
}

// TestCopyRefreshVolatileConfig checks config replication and preservation of target-owned volatile keys.
func TestCopyRefreshVolatileConfig(t *testing.T) {
	tests := []struct {
		name                string
		instanceType        api.InstanceType
		projectConfig       map[string]string
		projectErr          error
		restricted          bool
		targetCurrentAbsent bool
		sourceRebuilt       bool
	}{
		{name: "vm-restricted", instanceType: api.InstanceTypeVM, projectConfig: map[string]string{"restricted": "true"}, restricted: true},
		{name: "container-restricted-block", instanceType: api.InstanceTypeContainer, projectConfig: map[string]string{"restricted": "true", "restricted.containers.lowlevel": "block"}, restricted: true},
		{name: "vm-other-type-allow", instanceType: api.InstanceTypeVM, projectConfig: map[string]string{"restricted": "true", "restricted.containers.lowlevel": "allow"}, restricted: true},
		{name: "vm-lowlevel-allow", instanceType: api.InstanceTypeVM, projectConfig: map[string]string{"restricted": "true", "restricted.virtual-machines.lowlevel": "allow"}},
		{name: "vm-unrestricted", instanceType: api.InstanceTypeVM, projectConfig: map[string]string{}},
		{name: "vm-project-error", instanceType: api.InstanceTypeVM, projectErr: errors.New("not allowed")},
		{name: "container-unrestricted", instanceType: api.InstanceTypeContainer, projectConfig: map[string]string{}},
		{name: "container-unrestricted-target-current-absent", instanceType: api.InstanceTypeContainer, projectConfig: map[string]string{}, targetCurrentAbsent: true},
		{name: "container-rebuilt-source", instanceType: api.InstanceTypeContainer, projectConfig: map[string]string{}, sourceRebuilt: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sourceConfig, targetConfig, restricted, unrestricted := copyRefreshVolatileFixture(tt.instanceType)

			if tt.targetCurrentAbsent {
				sourceConfig["volatile.idmap.current"] = "[source-current]"
				delete(targetConfig, "volatile.idmap.current")
				delete(restricted, "volatile.idmap.current")
				delete(unrestricted, "volatile.idmap.current")
			}

			if tt.sourceRebuilt {
				delete(sourceConfig, "volatile.idmap.next")
				delete(sourceConfig, "volatile.last_state.idmap")
				unrestricted["volatile.last_state.idmap"] = "[]"
			}

			source := &bug123CopyServer{
				entry: api.Instance{
					InstancePut: api.InstancePut{
						Config:   sourceConfig,
						Devices:  bug123CopyRoot("pool-a"),
						Profiles: []string{"default"},
					},
					Name:       "i1",
					Type:       string(tt.instanceType),
					StatusCode: api.Stopped,
				},
			}

			target := &copyRefreshVolatileServer{
				bug123CopyServer: bug123CopyServer{
					entry: api.Instance{
						InstancePut: api.InstancePut{
							Config:   targetConfig,
							Devices:  bug123CopyRoot("pool-a"),
							Profiles: []string{"default"},
						},
						Name:       "i1",
						Project:    "p109",
						Type:       string(tt.instanceType),
						StatusCode: api.Stopped,
					},
				},
				project:    &api.Project{Name: "p109", ProjectPut: api.ProjectPut{Config: tt.projectConfig}},
				projectErr: tt.projectErr,
			}

			c := cmdCopy{global: &cmdGlobal{flagQuiet: true}, flagRefresh: true}
			src := &u.Parsed{
				RemoteServer: source,
				RemoteObject: &u.Parsed{
					List: []*u.Parsed{{String: "i1"}, {Skipped: true}},
				},
			}

			dst := &u.Parsed{RemoteServer: target, RemoteObject: &u.Parsed{String: "i1"}}

			err := c.copyOrMove(&cobra.Command{Use: "copy"}, src, dst, true, 0, false, false, "pull", "", false)
			require.NoError(t, err)
			require.Equal(t, 1, target.copies)
			require.NotNil(t, target.copyArgs)
			require.True(t, target.copyArgs.Refresh)
			require.Len(t, target.updates, 1)

			if tt.restricted {
				require.Equal(t, "target-uuid", target.updates[0].Config["volatile.uuid"])
				require.Equal(t, restricted, target.updates[0].Config)
				require.Equal(t, []string{"p109"}, target.projects)
				return
			}

			require.Equal(t, unrestricted, target.updates[0].Config)
			for _, name := range target.projects {
				require.Equal(t, "p109", name)
			}
		})
	}
}
