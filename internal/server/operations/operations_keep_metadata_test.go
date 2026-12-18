package operations

import (
	"context"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/lxc/incus/v7/internal/server/db/operationtype"
)

// TestKeepMetadata checks that kept metadata entries survive later replacements of the operation metadata.
func TestKeepMetadata(t *testing.T) {
	release := make(chan struct{})
	op, err := OperationCreate(nil, "default", OperationClassTask, operationtype.InstanceMigrate, nil, map[string]any{"old": "value"}, func(*Operation) error {
		<-release
		return nil
	}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	releaseOperation := sync.OnceFunc(func() { close(release) })
	t.Cleanup(func() {
		releaseOperation()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := op.Wait(ctx)
		if err != nil {
			t.Error(err)
		}
	})

	err = op.Start()
	if err != nil {
		t.Fatal(err)
	}

	check := func(step string, want map[string]any) {
		t.Helper()

		got := op.Metadata()
		if !maps.Equal(got, want) {
			t.Errorf("%s: metadata is %v, want %v", step, got, want)
		}
	}

	// An operation that keeps nothing is replaced as before.
	err = op.UpdateMetadata(map[string]any{"progress": "1"})
	if err != nil {
		t.Fatal(err)
	}

	check("plain replacement", map[string]any{"progress": "1"})

	err = op.KeepMetadata(map[string]any{"kept": "first"})
	if err != nil {
		t.Fatal(err)
	}

	check("kept", map[string]any{"progress": "1", "kept": "first"})

	err = op.UpdateMetadata(map[string]any{"progress": "2", "kept": "replaced"})
	if err != nil {
		t.Fatal(err)
	}

	check("replacement", map[string]any{"progress": "2", "kept": "first"})

	err = op.UpdateMetadata(nil)
	if err != nil {
		t.Fatal(err)
	}

	check("nil replacement", map[string]any{"kept": "first"})

	err = op.KeepMetadata(map[string]any{"kept": "second"})
	if err != nil {
		t.Fatal(err)
	}

	check("kept again", map[string]any{"kept": "second"})

	releaseOperation()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = op.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}

	err = op.KeepMetadata(map[string]any{"kept": "late"})
	if err == nil {
		t.Error("A finished operation accepted kept metadata")
	}

	check("finished", map[string]any{"kept": "second"})
}
