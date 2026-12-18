package incus

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue128CopyInstanceReadyIsLive checks that a live copy of a guest that reported itself ready stays live.
func TestIssue128CopyInstanceReadyIsLive(t *testing.T) {
	for _, tt := range []struct {
		name     string
		instType api.InstanceType
		status   api.StatusCode
		live     bool
		wantLive bool
	}{
		{name: "running-vm", instType: api.InstanceTypeVM, status: api.Running, live: true, wantLive: true},
		{name: "ready-vm", instType: api.InstanceTypeVM, status: api.Ready, live: true, wantLive: true},
		{name: "ready-container", instType: api.InstanceTypeContainer, status: api.Ready, live: true, wantLive: true},
		{name: "ready-vm-stateless", instType: api.InstanceTypeVM, status: api.Ready},
		{name: "stopped-vm", instType: api.InstanceTypeVM, status: api.Stopped, live: true},
		{name: "frozen-vm", instType: api.InstanceTypeVM, status: api.Frozen, live: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := newBug109Server(t, "source", "container_incremental_copy")
			inst := api.Instance{Name: "v1", Type: string(tt.instType), Status: tt.status.String(), StatusCode: tt.status, InstancePut: api.InstancePut{Config: map[string]string{"user.issue128": "unchanged"}, Devices: map[string]map[string]string{}}}
			before, err := json.Marshal(inst)
			require.NoError(t, err)

			rop, err := source.client.CopyInstance(source.client, inst, &InstanceCopyArgs{Name: "v2", Live: tt.live})
			require.EqualError(t, err, "Creation refused")
			require.Nil(t, rop)

			requests := source.recorded()
			require.Len(t, requests, 1)
			body, ok := strings.CutPrefix(requests[0], "POST /1.0/instances ")
			require.True(t, ok, "Unexpected request: %s", requests[0])

			var req api.InstancesPost
			require.NoError(t, json.Unmarshal([]byte(body), &req))
			require.Equal(t, tt.wantLive, req.Source.Live, "Unexpected live request: %s", body)

			after, err := json.Marshal(inst)
			require.NoError(t, err)
			require.Equal(t, before, after, "The caller's instance was changed")
		})
	}
}
