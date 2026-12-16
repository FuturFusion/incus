package drivers

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
)

// issue36Key is the operation metadata key the docs name for a reported I/O pause.
const issue36Key = "live_migrate_instance_io_pause"

// issue36Pause is the event QEMU sends when a full migration overlay pauses the guest.
var issue36Pause = map[string]any{
	"event": "BLOCK_IO_ERROR",
	"data": map[string]any{
		"device":    "",
		"node-name": "incus_root-snap",
		"operation": "write",
		"action":    "stop",
		"nospace":   true,
		"reason":    "No space left on device",
	},
	"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
}

// issue36Report is a failed guest request that QEMU reports to the guest without pausing it.
var issue36Report = map[string]any{
	"event": "BLOCK_IO_ERROR",
	"data": map[string]any{
		"device":    "",
		"node-name": "incus_root-snap",
		"operation": "read",
		"action":    "report",
		"reason":    "Input/output error",
	},
	"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
}

// issue36Stop is the event QEMU sends whenever the guest gets paused.
var issue36Stop = map[string]any{
	"event":     "STOP",
	"data":      map[string]any{},
	"timestamp": map[string]any{"seconds": 1, "microseconds": 0},
}

// issue36Operation returns a running operation that ends with the test.
func issue36Operation(t *testing.T) *operations.Operation {
	t.Helper()

	release := make(chan struct{})
	op, err := operations.OperationCreate(nil, "default", operations.OperationClassTask, operationtype.InstanceMigrate, nil, nil, func(*operations.Operation) error {
		<-release
		return nil
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	err = op.Start()
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		close(release)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		_ = op.Wait(ctx)
	})

	return op
}

// issue36Send runs a cross-server live copy whose QEMU sends events before it confirms the overlay of the root disk.
func issue36Send(t *testing.T, op *operations.Operation, events []map[string]any, waitRecord bool) (*qemu, error) {
	t.Helper()

	bug107FakeQemuImg(t)
	d, model := newBug109Fixture(t)
	d.op = op

	progressed := func() bool {
		_, ok := op.Metadata()["live_migrate_instance_progress"]
		return ok
	}

	model.mu.Lock()
	model.beforeReply = func(command bug107Command) bool {
		model.mu.Lock()
		encoder := json.NewEncoder(model.conn)
		model.mu.Unlock()

		switch command.Execute {
		case "blockdev-snapshot":
			for _, event := range events {
				err := encoder.Encode(event)
				if err != nil {
					t.Error(err)
				}
			}

		case "query-migrate":
			// Keep the state transfer going until the progress ticker has replaced the operation metadata once.
			if !progressed() {
				err := encoder.Encode(map[string]any{"id": command.ID, "return": map[string]string{"status": "active"}})
				if err != nil {
					t.Error(err)
				}

				return false
			}
		}

		return true
	}

	model.mu.Unlock()

	source, target := net.Pipe()
	t.Cleanup(func() {
		_ = source.Close()
		_ = target.Close()
	})

	err := target.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err != nil {
		t.Fatal(err)
	}

	go func() { _, _ = target.Write([]byte("NBDMAGIC")) }()

	pool := &bug107Pool{check: func() error {
		if !waitRecord {
			return nil
		}

		// The pause must be reported while the disks are still being copied.
		deadline := time.Now().Add(10 * time.Second)
		for {
			_, ok := op.Metadata()[issue36Key]
			if ok {
				return nil
			}

			if time.Now().After(deadline) {
				return errors.New("No I/O pause reported during the storage transfer")
			}

			time.Sleep(10 * time.Millisecond)
		}
	}}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	committed := false
	err = bug109Run(t, d, model, func() error {
		return d.migrateSendLive(ctx, pool, "", "", 64*1024*1024, source, nil, bug109Discard{}, nil, &localMigration.VolumeSourceArgs{}, false, &committed)
	})

	return d, err
}

// TestIssue36MigrationIOPause checks that a guest pause QEMU reports for an I/O error is kept in the migration operation.
func TestIssue36MigrationIOPause(t *testing.T) {
	cases := []struct {
		name   string
		events []map[string]any
		record bool
		abort  string // A failed request of the root snapshot aborts the migration (issue 460).
	}{
		{name: "io-pause", events: []map[string]any{issue36Pause, issue36Stop}, record: true, abort: "No space left on device"},
		{name: "report-action", events: []map[string]any{issue36Report}, abort: "Input/output error"},
		{name: "switchover-stop", events: []map[string]any{issue36Stop}},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			op := issue36Operation(t)
			d, err := issue36Send(t, op, test.events, test.record)
			if test.abort != "" {
				if err == nil || !strings.Contains(err.Error(), test.abort) {
					t.Fatalf("Expected the migration to abort for its snapshot (%q), got: %v", test.abort, err)
				}
			} else if err != nil {
				t.Fatalf("Migration send failed: %v", err)
			}

			metadata := op.Metadata()
			_, ok := metadata["live_migrate_instance_progress"]
			if !ok && test.abort == "" {
				t.Error("The progress ticker never replaced the operation metadata")
			}

			value, present := metadata[issue36Key]
			if !test.record {
				if present {
					t.Errorf("Unexpected I/O pause record: %v", value)
				}

				return
			}

			record, ok := value.(map[string]any)
			if !ok {
				t.Fatalf("No I/O pause record kept in the operation: %v", metadata)
			}

			want := map[string]any{
				"message":       "QEMU reported an I/O pause during live migration",
				"instance":      d.Name(),
				"project":       "default",
				"device":        "",
				"node-name":     "incus_root-snap",
				"operation":     "write",
				"nospace":       true,
				"reason":        "No space left on device",
				"stop_observed": true,
			}

			for key, expected := range want {
				if record[key] != expected {
					t.Errorf("Record %q is %v, want %v", key, record[key], expected)
				}
			}

			timestamp, ok := record["timestamp"].(string)
			_, err = time.Parse(time.RFC3339, timestamp)
			if !ok || err != nil {
				t.Errorf("Record has no valid timestamp: %v", record)
			}
		})
	}
}

// TestIssue36FirstIncidentPerOperation checks that a later migration sharing the operation leaves the first incident there.
func TestIssue36FirstIncidentPerOperation(t *testing.T) {
	op := issue36Operation(t)
	names := []string{}
	records := []map[string]any{}

	for _, name := range []string{"first", "second"} {
		t.Run(name, func(t *testing.T) {
			// The full root snapshot aborts the migration (issue 460), the incident is kept all the same.
			d, err := issue36Send(t, op, []map[string]any{issue36Pause, issue36Stop}, true)
			if err == nil || !strings.Contains(err.Error(), "No space left on device") {
				t.Fatalf("Expected the migration to abort for its snapshot, got: %v", err)
			}

			record, ok := op.Metadata()[issue36Key].(map[string]any)
			if !ok {
				t.Fatalf("No I/O pause record kept in the operation: %v", op.Metadata())
			}

			names = append(names, d.Name())
			records = append(records, record)
		})
	}

	if len(records) != 2 {
		t.Fatalf("Expected both migrations to end with a kept record: %v", names)
	}

	if records[0]["instance"] != names[0] || !maps.Equal(records[0], records[1]) {
		t.Errorf("The second migration of %q changed the first incident of %q: %v, then %v", names[1], names[0], records[0], records[1])
	}
}
