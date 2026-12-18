package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/shared/api"
)

// issue114PartBOperation is an operation that already ended.
type issue114PartBOperation struct {
	incus.Operation

	err error
}

// Wait returns the result of the operation.
func (o *issue114PartBOperation) Wait() error { return o.err }

// issue114PartBTarget holds the moved instance; a failed start deletes it while ephemeral, as the start's cleanup stop does.
type issue114PartBTarget struct {
	incus.InstanceServer

	ephemeral bool
	version   int
	running   bool
	deleted   bool
	clearErrs int
	startErrs int
	calls     []string
}

// GetInstance returns the instance and its ETag.
func (t *issue114PartBTarget) GetInstance(name string) (*api.Instance, string, error) {
	if t.deleted {
		return nil, "", api.StatusErrorf(http.StatusNotFound, "Instance not found")
	}

	inst := &api.Instance{Name: name}
	inst.Ephemeral = t.ephemeral

	return inst, strconv.Itoa(t.version), nil
}

// UpdateInstance applies the ephemeral flag unless the ETag is stale or a clear is set to fail.
func (t *issue114PartBTarget) UpdateInstance(_ string, put api.InstancePut, etag string) (incus.Operation, error) {
	if etag != strconv.Itoa(t.version) {
		return nil, api.StatusErrorf(http.StatusPreconditionFailed, "ETag doesn't match")
	}

	if !put.Ephemeral && t.clearErrs > 0 {
		t.clearErrs--
		t.calls = append(t.calls, "clear refused")

		return &issue114PartBOperation{err: errors.New("Injected storage lock")}, nil
	}

	t.calls = append(t.calls, fmt.Sprintf("update ephemeral=%t", put.Ephemeral))
	t.ephemeral = put.Ephemeral
	t.version++

	return &issue114PartBOperation{}, nil
}

// UpdateInstanceState starts the instance, or fails the start and stops it, deleting it while ephemeral.
func (t *issue114PartBTarget) UpdateInstanceState(_ string, state api.InstanceStatePut, _ string) (incus.Operation, error) {
	if t.deleted {
		return nil, api.StatusErrorf(http.StatusNotFound, "Instance not found")
	}

	if t.startErrs > 0 {
		t.startErrs--
		t.calls = append(t.calls, fmt.Sprintf("%s failed ephemeral=%t", state.Action, t.ephemeral))
		t.deleted = t.ephemeral

		return &issue114PartBOperation{err: errors.New("Injected start failure")}, nil
	}

	t.calls = append(t.calls, fmt.Sprintf("%s ephemeral=%t", state.Action, t.ephemeral))
	t.running = true

	return &issue114PartBOperation{}, nil
}

// TestIssue114PartBTargetStartKeepsEphemeral checks that the starts of evacuation and healing on the target keep an ephemeral instance.
func TestIssue114PartBTargetStartKeepsEphemeral(t *testing.T) {
	heal := func(timeout time.Duration) func(target *issue114PartBTarget) error {
		return func(target *issue114PartBTarget) error {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()

			return healStartInstance(ctx, target, "c1", time.Millisecond)
		}
	}

	evacuate := func(target *issue114PartBTarget) error { return evacuateStartInstance(target, "c1") }

	for _, tt := range []struct {
		name   string
		target issue114PartBTarget
		run    func(target *issue114PartBTarget) error

		wantErr     string
		wantCalls   []string
		wantRunning bool
	}{
		{name: "evacuation-started", target: issue114PartBTarget{ephemeral: true}, run: evacuate, wantCalls: []string{"update ephemeral=false", "start ephemeral=false", "update ephemeral=true"}, wantRunning: true},
		{name: "evacuation-start-failure", target: issue114PartBTarget{ephemeral: true, startErrs: 1}, run: evacuate, wantErr: "Injected start failure", wantCalls: []string{"update ephemeral=false", "start failed ephemeral=false", "update ephemeral=true"}},
		{name: "heal-storage-locked", target: issue114PartBTarget{ephemeral: true, clearErrs: 2, startErrs: 1}, run: heal(time.Minute), wantCalls: []string{"clear refused", "clear refused", "update ephemeral=false", "start failed ephemeral=false", "start ephemeral=false", "update ephemeral=true"}, wantRunning: true},
		{name: "heal-persistent", target: issue114PartBTarget{startErrs: 1}, run: heal(time.Minute), wantCalls: []string{"start failed ephemeral=false", "start ephemeral=false"}, wantRunning: true},
		{name: "heal-time-up", target: issue114PartBTarget{ephemeral: true, clearErrs: 1 << 30}, run: heal(50 * time.Millisecond), wantErr: "Injected storage lock"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target := tt.target
			wantEphemeral := target.ephemeral

			err := tt.run(&target)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
			} else {
				assert.NoError(t, err)
			}

			if tt.wantCalls != nil {
				assert.Equal(t, tt.wantCalls, target.calls)
			} else {
				assert.NotEmpty(t, target.calls)
				for _, call := range target.calls {
					assert.Equal(t, "clear refused", call)
				}
			}

			assert.False(t, target.deleted, "instance deleted")
			assert.Equal(t, wantEphemeral, target.ephemeral, "ephemeral flag")
			assert.Equal(t, tt.wantRunning, target.running, "running")
		})
	}
}
