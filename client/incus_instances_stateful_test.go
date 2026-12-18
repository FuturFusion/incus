package incus

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// TestCopyInstanceSavedStateIntent checks that a copy only asks the target to keep the source's saved state on request.
func TestCopyInstanceSavedStateIntent(t *testing.T) {
	for _, tt := range []struct {
		name         string
		args         *InstanceCopyArgs
		running      bool
		wantStateful bool
	}{
		{name: "local", args: &InstanceCopyArgs{Name: "v2"}},
		{name: "pull", args: &InstanceCopyArgs{Name: "v2", Mode: "pull"}},
		{name: "push", args: &InstanceCopyArgs{Name: "v2", Mode: "push"}},
		{name: "relay", args: &InstanceCopyArgs{Name: "v2", Mode: "relay"}},
		{name: "refresh", args: &InstanceCopyArgs{Name: "v2", Refresh: true}},
		{name: "saved-state", args: &InstanceCopyArgs{Name: "v2", Live: true}, wantStateful: true},
		{name: "nil-args", wantStateful: true},
		{name: "running", args: &InstanceCopyArgs{Name: "v2", Live: true}, running: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := newBug109Server(t, "source", "container_incremental_copy")
			target := source
			if tt.args != nil && tt.args.Mode != "" {
				target = newBug109Server(t, "target", "container_incremental_copy")
			}

			inst := api.Instance{
				Name:        "v1",
				Type:        string(api.InstanceTypeVM),
				Status:      api.Stopped.String(),
				StatusCode:  api.Stopped,
				InstancePut: api.InstancePut{Stateful: true},
			}

			if tt.running {
				inst.Status = api.Running.String()
				inst.StatusCode = api.Running
				inst.Stateful = false
			}

			rop, err := target.client.CopyInstance(source.client, inst, tt.args)
			if tt.args != nil && tt.args.Mode == "pull" {
				require.NoError(t, err)
				require.NotNil(t, rop)
				done := make(chan error, 1)
				go func() { done <- rop.Wait() }()

				// The refused creation and the fake source operation race to end the wait.
				select {
				case waitErr := <-done:
					require.Error(t, waitErr)
				case <-time.After(10 * time.Second):
					t.Fatal("Timed out waiting for the copy to end")
				}

				require.Eventually(t, func() bool { return len(target.recorded()) > 0 }, 10*time.Second, 10*time.Millisecond)
			} else {
				require.EqualError(t, err, "Creation refused")
				require.Nil(t, rop)
			}

			requests := target.recorded()
			require.Len(t, requests, 1)
			body, ok := strings.CutPrefix(requests[0], "POST /1.0/instances ")
			require.True(t, ok, "Unexpected request: %s", requests[0])

			var req api.InstancesPost
			require.NoError(t, json.Unmarshal([]byte(body), &req))
			require.Equal(t, tt.wantStateful, req.Stateful, "Unexpected saved-state request: %s", body)
			require.Equal(t, tt.running, req.Source.Live, "Unexpected live request: %s", body)
			require.Equal(t, !tt.running, inst.Stateful, "The caller's instance was changed")
		})
	}
}
