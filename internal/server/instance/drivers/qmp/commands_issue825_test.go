//go:build linux

package qmp

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestIssue825ShortJobStep checks that a block job wait polls after 10, 20, 40 and 80 ms, then every 100 ms.
func TestIssue825ShortJobStep(t *testing.T) {
	// A poll delayed by over 80 ms in total sees the step one query early, so a few attempts are allowed.
	for range 3 {
		server := &issue40Server{jobs: map[string]*issue40Job{}, after: 150 * time.Millisecond}
		monitor := issue40Connect(t, server)

		_, err := issue40Run(t, func() error { return monitor.BlockDevMirror("root-snap", "root-nbd") })
		require.NoError(t, err)

		server.mu.Lock()
		queries := len(server.queries)
		server.mu.Unlock()

		// Polls at 0, 10, 30, 70 and 150 ms see the step at the fifth query, 100 ms polls at the third, 10 ms polls at about the sixteenth.
		require.LessOrEqual(t, queries, 8, "The first polls must back off")
		if queries >= 5 {
			return
		}
	}

	t.Fatal("Fewer than five queries for a 150 ms job step on all three attempts")
}
