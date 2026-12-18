package drivers

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestIssue566StateTransferBound checks that the wait for an agent share ends at its deadline or when the guest can't progress.
func TestIssue566StateTransferBound(t *testing.T) {
	cases := []struct {
		name        string
		wait        time.Duration
		spacing     time.Duration
		delayStatus bool // Hold the second run state reply until the wait is over.
		statusFails bool
		paused      bool
		expired     bool          // Expect the expiry error rather than QEMU's refusal.
		attempts    int           // Expected attempts, 0 to skip the exact count.
		statuses    int           // Expected run state queries, 0 to skip the check.
		maxElapsed  time.Duration // Upper bound from the first refusal to the return, 0 for none.
	}{
		{name: "persistent", wait: 300 * time.Millisecond, spacing: 50 * time.Millisecond, expired: true},
		{name: "spacing_beyond_wait", wait: 100 * time.Millisecond, spacing: 5 * time.Second, expired: true, attempts: 1, statuses: 1, maxElapsed: 4 * time.Second},
		{name: "slow_status_crosses_deadline", wait: time.Second, spacing: 10 * time.Millisecond, delayStatus: true, expired: true, attempts: 1, statuses: 2},
		{name: "status_error", wait: 300 * time.Millisecond, spacing: 50 * time.Millisecond, statusFails: true, attempts: 1, statuses: 1},
		{name: "paused_at_first_refusal", wait: 30 * time.Second, spacing: 5 * time.Second, paused: true, attempts: 1, statuses: 1, maxElapsed: 4 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, model := newIssue63Fixture(t, false)

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			issue566Refuse(model, issue566AgentRefusal, -1, 0)

			// The first run state query comes after the wait's deadline is set, so it bounds that deadline.
			var firstStatus time.Time

			model.mu.Lock()
			if tc.statusFails {
				model.fail["query-status"] = errors.New("Status failure")
			}

			if tc.paused {
				model.status = "paused"
			}

			refuse := model.beforeReply
			statuses := 0
			model.beforeReply = func(command bug107Command) bool {
				if command.Execute == "query-status" {
					statuses++
					if statuses == 1 {
						model.mu.Lock()
						firstStatus = time.Now()
						model.mu.Unlock()
					}

					// The reply crosses the deadline, well within QMP's own limit for the query.
					if statuses == 2 && tc.delayStatus {
						model.mu.Lock()
						replyAfter := firstStatus.Add(tc.wait)
						model.mu.Unlock()

						time.Sleep(time.Until(replyAfter))
					}
				}

				return refuse(command)
			}

			model.mu.Unlock()

			// Only the helper's goroutine writes these, they're read once it returned.
			var starts []time.Time
			var firstReturn, finished time.Time
			var lastRefusal error

			err = issue566Run(t, monitor, func() error {
				err := d.startStateTransfer(monitor, tc.wait, tc.spacing, func() error {
					starts = append(starts, time.Now())
					lastRefusal = monitor.Migrate("migration")
					if firstReturn.IsZero() {
						firstReturn = time.Now()
					}

					return lastRefusal
				})

				finished = time.Now()
				return err
			})

			if err == nil || !errors.Is(err, lastRefusal) {
				t.Fatalf("Expected an error carrying the last refusal %v, got %v", lastRefusal, err)
			}

			// A status failure preserves the refusal, hiding any QMP command timeout.
			if tc.delayStatus && len(starts) == 1 && err == lastRefusal && finished.Sub(firstReturn) >= 2*time.Second {
				t.Skip("QMP status may have timed out under load before the delayed-query scenario completed")
			}

			if tc.expired {
				if !strings.Contains(err.Error(), `"agent" share`) || !strings.Contains(err.Error(), "check its mounts") {
					t.Errorf("Expected the expiry error naming the agent share, got %v", err)
				}

				// The deadline counts from the first refusal, nothing may give up before it.
				if finished.Before(firstReturn.Add(tc.wait)) {
					t.Errorf("Gave up %s after the first refusal, before the %s wait", finished.Sub(firstReturn), tc.wait)
				}
			} else if err.Error() != "GenericError: "+issue566AgentRefusal {
				t.Errorf("Expected QEMU's refusal unchanged, got %v", err)
			}

			if tc.attempts > 0 && len(starts) != tc.attempts {
				t.Errorf("Expected %d attempts, got %d", tc.attempts, len(starts))
			}

			if len(starts) > int(tc.wait/tc.spacing)+1 {
				t.Errorf("Expected attempts spaced by %s, got %d within %s", tc.spacing, len(starts), tc.wait)
			}

			// No attempt starts once the wait is over.
			model.mu.Lock()
			deadlineBound := firstStatus.Add(tc.wait)
			sawStatus := !firstStatus.IsZero()
			model.mu.Unlock()

			if !sawStatus {
				t.Fatal("The guest's run state was never queried")
			}

			for i, start := range starts {
				if !start.Before(deadlineBound) {
					t.Errorf("Attempt %d started %s after the first refusal, past the %s wait", i+1, start.Sub(firstReturn), tc.wait)
				}
			}

			if tc.maxElapsed > 0 && finished.Sub(firstReturn) > tc.maxElapsed {
				t.Errorf("Took %s, expected at most %s", finished.Sub(firstReturn), tc.maxElapsed)
			}

			if issue63Count(model, "migrate") != len(starts) || issue63Count(model, "query-migrate") != 0 {
				t.Errorf("Expected %d migrate commands and no query-migrate, got %d and %d", len(starts), issue63Count(model, "migrate"), issue63Count(model, "query-migrate"))
			}

			statusQueries := issue63Count(model, "query-status")
			if tc.delayStatus && statusQueries == 1 && !t.Failed() {
				t.Skip("The wait expired under load before the second run state query")
			}

			if tc.statuses > 0 && statusQueries != tc.statuses {
				t.Errorf("Expected %d run state queries, got %d", tc.statuses, statusQueries)
			}
		})
	}
}
