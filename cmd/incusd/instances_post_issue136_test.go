package main

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// issue136State returns a daemon state that accepts virtual machines.
func issue136State(s *daemonTestSuite) *state.State {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	return st
}

// issue136CreateProfiles creates the profiles "issue136-off" and "issue136-on", which turn secure boot off and on.
func issue136CreateProfiles(s *daemonTestSuite, st *state.State) {
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for name, value := range map[string]string{"issue136-off": "false", "issue136-on": "true"} {
			id, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: name})
			if err != nil {
				return err
			}

			err = dbCluster.CreateProfileConfig(ctx, tx.Tx(), id, map[string]string{"security.secureboot": value})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)
}

// issue136Profiles returns the named profiles in their order.
func issue136Profiles(s *daemonTestSuite, st *state.State, names ...string) []api.Profile {
	var profiles []api.Profile

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		profiles, err = tx.GetProfiles(ctx, api.ProjectDefaultName, names)

		return err
	})
	s.Require().NoError(err)
	s.Require().Len(profiles, len(names))

	return profiles
}

// issue136CreateVM creates a VM with its volume record on the default test pool.
func issue136CreateVM(s *daemonTestSuite, st *state.State, name string, config map[string]string, profiles []api.Profile) instance.Instance {
	args := db.InstanceArgs{
		Type:     instancetype.VM,
		Name:     name,
		Config:   maps.Clone(config),
		Profiles: profiles,
		Devices:  deviceConfig.NewDevices(bug123Root(daemonTestSuiteDefaultStoragePool)),
	}

	inst, op, _, err := instance.CreateInternal(st, args, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeVM, poolID, nil, db.StoragePoolVolumeContentTypeBlock, time.Now())

		return err
	})
	s.Require().NoError(err)

	return inst
}

// issue136AssertConfig checks the secure boot key and the NVRAM reset marker of config against want, a missing key must be absent.
func issue136AssertConfig(s *daemonTestSuite, config map[string]string, want map[string]string, row string) {
	for _, key := range []string{"security.secureboot", "volatile.apply_nvram"} {
		wantValue, wantSet := want[key]
		value, set := config[key]
		s.Equal(wantSet, set, "%s: %s set", row, key)
		s.Equal(wantValue, value, "%s: %s value", row, key)
	}
}

// issue136CopyRequest returns a request to copy the source VM onto target with the given config and profiles.
func issue136CopyRequest(source string, target string, config map[string]string, profiles []api.Profile) api.InstancesPost {
	req := bug123Request(target, "", daemonTestSuiteDefaultStoragePool)
	req.Type = api.InstanceTypeVM
	req.Config = map[string]string{}
	maps.Copy(req.Config, config)
	req.Profiles = []string{}
	for _, profile := range profiles {
		req.Profiles = append(req.Profiles, profile.Name)
	}

	req.Source = api.InstanceSource{Type: "copy", Source: source}

	return req
}

// TestIssue136CopyNVRAM checks that a VM copy resets its NVRAM only when its effective secure boot setting changes.
func (s *containerTestSuite) TestIssue136CopyNVRAM() {
	st := issue136State(&s.daemonTestSuite)
	issue136CreateProfiles(&s.daemonTestSuite, st)
	base := issue136Profiles(&s.daemonTestSuite, st, "default")
	withOff := issue136Profiles(&s.daemonTestSuite, st, "default", "issue136-off")
	s.Req.NotContains(base[0].Config, "security.secureboot")

	for _, tc := range []struct {
		name         string
		sourceConfig map[string]string
		profiles     []api.Profile
		reqConfig    map[string]string
		want         map[string]string
		expanded     string
	}{
		{name: "default", profiles: base},
		{name: "own-false", sourceConfig: map[string]string{"security.secureboot": "false"}, profiles: base, want: map[string]string{"security.secureboot": "false"}, expanded: "false"},
		{name: "profile-false", profiles: withOff, expanded: "false"},
		{name: "unset-true-over-profile-false", sourceConfig: map[string]string{"security.secureboot": "true"}, profiles: withOff, reqConfig: map[string]string{"security.secureboot": ""}, want: map[string]string{"volatile.apply_nvram": "true"}, expanded: "false"},
		{name: "unset-false-over-profile-false", sourceConfig: map[string]string{"security.secureboot": "false"}, profiles: withOff, reqConfig: map[string]string{"security.secureboot": ""}, expanded: "false"},
		{name: "pending-marker", sourceConfig: map[string]string{"security.secureboot": "false", "volatile.apply_nvram": "true"}, profiles: base, want: map[string]string{"security.secureboot": "false", "volatile.apply_nvram": "true"}, expanded: "false"},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			source := issue136CreateVM(&s.daemonTestSuite, st, "issue136-src-"+tc.name, tc.sourceConfig, tc.profiles)
			target := "issue136-dst-" + tc.name

			req := issue136CopyRequest(source.Name(), target, tc.reqConfig, tc.profiles)
			resp := createFromCopy(context.Background(), st, httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, tc.profiles, &req)
			require.NoError(s.bug123Wait(resp))

			// An explicit empty value stays in the request.
			_, unset := tc.reqConfig["security.secureboot"]
			if unset {
				s.Contains(req.Config, "security.secureboot")
				s.Empty(req.Config["security.secureboot"])
			}

			copied, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, target)
			require.NoError(err)
			issue136AssertConfig(&s.daemonTestSuite, copied.LocalConfig(), tc.want, tc.name)

			expanded, set := copied.ExpandedConfig()["security.secureboot"]
			s.Equal(tc.expanded != "", set, tc.name)
			s.Equal(tc.expanded, expanded, tc.name)

			// The source keeps its own config, pending reset included.
			stored, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, source.Name())
			require.NoError(err)
			issue136AssertConfig(&s.daemonTestSuite, stored.LocalConfig(), tc.sourceConfig, tc.name+" source")
		})
	}
}

// TestIssue136CopyNVRAMBeforeRedirect checks that a copy redirected to a migration carries the NVRAM decision on its effective setting.
func (s *containerTestSuite) TestIssue136CopyNVRAMBeforeRedirect() {
	st := issue136State(&s.daemonTestSuite)
	issue136CreateProfiles(&s.daemonTestSuite, st)
	base := issue136Profiles(&s.daemonTestSuite, st, "default")
	withOff := issue136Profiles(&s.daemonTestSuite, st, "default", "issue136-off")
	offThenOn := issue136Profiles(&s.daemonTestSuite, st, "default", "issue136-off", "issue136-on")
	onThenOff := issue136Profiles(&s.daemonTestSuite, st, "default", "issue136-on", "issue136-off")

	for _, tc := range []struct {
		name           string
		sourceConfig   map[string]string
		sourceProfiles []api.Profile
		profiles       []api.Profile
		want           map[string]string
	}{
		{name: "profile-order", sourceProfiles: offThenOn, profiles: onThenOff, want: map[string]string{"volatile.apply_nvram": "true"}},
		{name: "own-false", sourceConfig: map[string]string{"security.secureboot": "false"}, sourceProfiles: base, profiles: base, want: map[string]string{"security.secureboot": "false"}},
		{name: "profile-false-dropped", sourceProfiles: withOff, profiles: base, want: map[string]string{"volatile.apply_nvram": "true"}},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			source := issue136CreateVM(&s.daemonTestSuite, st, "issue136-redirect-src-"+tc.name, tc.sourceConfig, tc.sourceProfiles)

			// The source sits on another member, which can't be reached.
			redirectState := issue136State(&s.daemonTestSuite)
			redirectState.ServerClustered = true
			redirectState.ServerName = source.Location() + "-target"

			req := issue136CopyRequest(source.Name(), "issue136-redirect-dst-"+tc.name, nil, tc.profiles)
			resp := createFromCopy(context.Background(), redirectState, httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, tc.profiles, &req)
			require.Equal(http.StatusBadRequest, resp.Code())
			require.Equal("The source instance is currently offline", resp.String())
			issue136AssertConfig(&s.daemonTestSuite, req.Config, tc.want, tc.name)
		})
	}
}

// TestIssue136CopyNVRAMAfterAuthorization checks that a restricted project keeps the NVRAM reset of a real secure boot change.
func (s *containerTestSuite) TestIssue136CopyNVRAMAfterAuthorization() {
	st := issue136State(&s.daemonTestSuite)
	base := issue136Profiles(&s.daemonTestSuite, st, "default")
	source := issue136CreateVM(&s.daemonTestSuite, st, "issue136-restricted-src", map[string]string{"security.secureboot": "true"}, base)

	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "INSERT INTO projects_config (project_id, key, value) SELECT id, 'restricted', 'true' FROM projects WHERE name = 'default'")

		return err
	})
	s.Req.NoError(err)

	req := issue136CopyRequest(source.Name(), "issue136-restricted-dst", map[string]string{"security.secureboot": "false"}, base)
	resp := createFromCopy(context.Background(), st, httptest.NewRequest(http.MethodPost, "/1.0/instances", nil), api.ProjectDefaultName, base, &req)
	s.Req.NoError(s.bug123Wait(resp))

	copied, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, "issue136-restricted-dst")
	s.Req.NoError(err)
	issue136AssertConfig(&s.daemonTestSuite, copied.LocalConfig(), map[string]string{"security.secureboot": "false", "volatile.apply_nvram": "true"}, "restricted")
	s.Equal("false", copied.ExpandedConfig()["security.secureboot"])
}
