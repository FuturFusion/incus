package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	localUtil "github.com/lxc/incus/v7/internal/server/util"
)

func TestCustomVolumeSnapshotTaskMember(t *testing.T) {
	memberIDs := map[string]int64{"m1": 1, "m2": 2, "m3": 3}
	online := []int64{1, 2}

	randomPick, err := localUtil.GetStableRandomInt64FromList(42, online)
	require.NoError(t, err)

	cases := []struct {
		name            string
		instanceMembers map[string]struct{}
		want            int64
		wantErr         string
	}{
		{name: "one online member", instanceMembers: map[string]struct{}{"m2": {}}, want: 2},
		{name: "one offline member", instanceMembers: map[string]struct{}{"m3": {}}, want: -1, wantErr: `Instance member "m3" is offline`},
		{name: "one unknown member", instanceMembers: map[string]struct{}{"m4": {}}, want: -1, wantErr: `Instance member "m4" is unavailable`},
		{name: "no member", instanceMembers: map[string]struct{}{}, want: randomPick},
		{name: "several members", instanceMembers: map[string]struct{}{"m1": {}, "m2": {}}, want: randomPick},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := customVolumeSnapshotTaskMember(42, c.instanceMembers, memberIDs, online)
			if c.wantErr != "" {
				require.EqualError(t, err, c.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.Equal(t, c.want, got)
		})
	}
}
