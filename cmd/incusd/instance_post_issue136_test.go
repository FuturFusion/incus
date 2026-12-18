package main

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue136MoveNVRAM checks that a VM move resets its NVRAM only when its effective secure boot setting changes.
func (s *instanceMoveTestSuite) TestIssue136MoveNVRAM() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := issue136State(&s.daemonTestSuite)
	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "poolB", "", "mock", map[string]string{})
	s.Req.NoError(err)

	issue136CreateProfiles(&s.daemonTestSuite, st)
	base := issue136Profiles(&s.daemonTestSuite, st, "default")
	withOff := issue136Profiles(&s.daemonTestSuite, st, "default", "issue136-off")
	s.Req.NotContains(base[0].Config, "security.secureboot")

	bodies := make(chan []byte, 1)
	s.startFakeMoveTarget(func(body []byte) {
		select {
		case bodies <- body:
		default:
		}
	})

	for _, tc := range []struct {
		name         string
		sourceConfig map[string]string
		profiles     []api.Profile
		override     map[string]string
		want         map[string]string
	}{
		{name: "default", profiles: base},
		{name: "own-false", sourceConfig: map[string]string{"security.secureboot": "false"}, profiles: base, want: map[string]string{"security.secureboot": "false"}},
		{name: "profile-false", profiles: withOff},
		{name: "pending-marker", sourceConfig: map[string]string{"security.secureboot": "false", "volatile.apply_nvram": "true"}, profiles: base, want: map[string]string{"security.secureboot": "false", "volatile.apply_nvram": "true"}},
		{name: "own-false-to-true", sourceConfig: map[string]string{"security.secureboot": "false"}, profiles: withOff, override: map[string]string{"security.secureboot": "true"}, want: map[string]string{"security.secureboot": "true", "volatile.apply_nvram": "true"}},
		{name: "unset-true-over-profile-false", sourceConfig: map[string]string{"security.secureboot": "true"}, profiles: withOff, override: map[string]string{"security.secureboot": ""}, want: map[string]string{"security.secureboot": "", "volatile.apply_nvram": "true"}},
	} {
		s.Run(tc.name, func() {
			require := s.Require()
			name := "issue136-move-" + tc.name
			issue136CreateVM(&s.daemonTestSuite, st, name, tc.sourceConfig, tc.profiles)

			inst, err := instance.LoadByProjectAndName(st, api.ProjectDefaultName, name)
			require.NoError(err)

			// Drop a copy request left by an earlier row.
			select {
			case <-bodies:
			default:
			}

			err = migrateInstance(ctx, st, inst, api.InstancePost{Pool: "poolB", Migration: true, Config: tc.override}, nil, nil, "", false, &operations.Operation{}, func(api.Operation) {})
			require.ErrorContains(err, "Fake copy refused")

			var body []byte
			select {
			case body = <-bodies:
			case <-time.After(5 * time.Second):
				require.FailNow("No copy request reached the target")
			}

			copyReq := api.InstancesPost{}
			require.NoError(json.Unmarshal(body, &copyReq))
			require.Equal("copy", copyReq.Source.Type)
			require.Equal(name, copyReq.Source.Source)
			issue136AssertConfig(&s.daemonTestSuite, copyReq.Config, tc.want, tc.name)
		})
	}
}
