package operations

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/shared/api"
	requestcancel "github.com/lxc/incus/v7/shared/cancel"
)

// TestOperationUpdatedAt checks that every status change of an operation moves its updated_at.
func TestOperationUpdatedAt(t *testing.T) {
	sentinel := time.Unix(1, 0)
	errRun := errors.New("run failed")
	errCancel := errors.New("cancel refused")

	type fixture struct {
		op          *Operation
		created     time.Time
		runInput    chan error
		cancelInput chan error
		pending     chan error
	}

	// cancelResult waits for the result of the pending cancellation.
	cancelResult := func(t *testing.T, f *fixture) error {
		t.Helper()

		select {
		case err := <-f.pending:
			f.pending = nil
			return err
		case <-time.After(10 * time.Second):
			t.Error("Cancellation result not received in time")
			return nil
		}
	}

	// newOp creates an operation whose hooks wait for the test, released when the subtest ends.
	newOp := func(t *testing.T, class OperationClass, withRun bool, withCancel bool) *fixture {
		t.Helper()

		f := &fixture{}
		opType := operationtype.InstanceStart
		if class == OperationClassToken {
			opType = operationtype.ImageToken
		}

		var onRun func(*Operation) error
		if withRun {
			f.runInput = make(chan error, 1)
			onRun = func(*Operation) error { return <-f.runInput }
		}

		var onCancel func(*Operation) error
		if withCancel {
			f.cancelInput = make(chan error, 1)
			onCancel = func(*Operation) error { return <-f.cancelInput }
		}

		op, err := OperationCreate(nil, api.ProjectDefaultName, class, opType, nil, nil, onRun, onCancel, nil, nil)
		require.NoError(t, err)

		f.op = op

		t.Cleanup(func() {
			// Finish a pending cancellation before the run hook so only one path completes the operation.
			if f.cancelInput != nil {
				close(f.cancelInput)
			}

			if f.pending != nil {
				_ = cancelResult(t, f)
			}

			if f.runInput != nil {
				close(f.runInput)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			err := op.Wait(ctx)
			assert.NotErrorIs(t, err, context.DeadlineExceeded, "Operation did not finish")
		})

		_, rendered, err := op.Render()
		require.NoError(t, err)

		f.created = rendered.CreatedAt

		return f
	}

	// seed makes updated_at older than any change and returns the time just before the next change.
	seed := func(f *fixture) time.Time {
		f.op.lock.Lock()
		f.op.updatedAt = sentinel
		f.op.lock.Unlock()

		return time.Now()
	}

	// check requires the status and an updated_at set by the change made after the mark.
	check := func(t *testing.T, f *fixture, mark time.Time, step string, status api.StatusCode) {
		t.Helper()

		_, rendered, err := f.op.Render()
		require.NoError(t, err)
		require.Equal(t, status, rendered.StatusCode, step)
		assert.True(t, rendered.UpdatedAt.After(sentinel), "%s: updated_at was not changed", step)
		assert.False(t, rendered.UpdatedAt.Before(mark), "%s: updated_at %s is older than the change", step, rendered.UpdatedAt)
		assert.True(t, rendered.CreatedAt.Equal(f.created), "%s: created_at changed", step)
	}

	// startCancel cancels the operation and keeps the result pending.
	startCancel := func(t *testing.T, f *fixture) {
		t.Helper()

		ch, err := f.op.Cancel()
		require.NoError(t, err)

		f.pending = ch
	}

	// wait waits for the operation to finish and returns its error.
	wait := func(t *testing.T, f *fixture) error {
		t.Helper()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := f.op.Wait(ctx)
		require.NotErrorIs(t, err, context.DeadlineExceeded, "Operation did not finish")

		return err
	}

	t.Run("success", func(t *testing.T) {
		f := newOp(t, OperationClassTask, true, false)

		mark := seed(f)
		require.NoError(t, f.op.Start())
		check(t, f, mark, "started", api.Running)

		mark = seed(f)
		f.runInput <- nil
		require.NoError(t, wait(t, f))
		check(t, f, mark, "succeeded", api.Success)
	})

	t.Run("failure", func(t *testing.T) {
		f := newOp(t, OperationClassTask, true, false)
		require.NoError(t, f.op.Start())

		mark := seed(f)
		f.runInput <- errRun
		require.ErrorIs(t, wait(t, f), errRun)
		check(t, f, mark, "failed", api.Failure)
	})

	t.Run("cancel", func(t *testing.T) {
		f := newOp(t, OperationClassTask, true, true)
		require.NoError(t, f.op.Start())

		mark := seed(f)
		startCancel(t, f)
		check(t, f, mark, "cancelling", api.Cancelling)

		// The cancel hook is done but the run isn't, so the operation stays cancelling.
		f.cancelInput <- nil
		require.NoError(t, cancelResult(t, f))
		_, rendered, err := f.op.Render()
		require.NoError(t, err)
		require.Equal(t, api.Cancelling, rendered.StatusCode, "hook done, run still going")
		require.Empty(t, rendered.Err, "hook done, run still going")

		mark = seed(f)
		f.runInput <- errRun
		require.ErrorIs(t, wait(t, f), errRun)
		check(t, f, mark, "run ended", api.Cancelled)

		_, rendered, err = f.op.Render()
		require.NoError(t, err)
		require.Equal(t, errRun.Error(), rendered.Err)
	})

	t.Run("failed_cancel", func(t *testing.T) {
		f := newOp(t, OperationClassTask, true, true)
		require.NoError(t, f.op.Start())
		startCancel(t, f)

		mark := seed(f)
		f.cancelInput <- errCancel
		require.ErrorIs(t, cancelResult(t, f), errCancel)
		check(t, f, mark, "restored", api.Running)
	})

	t.Run("cancel_without_hook", func(t *testing.T) {
		f := newOp(t, OperationClassToken, false, false)
		require.NoError(t, f.op.Start())

		mark := seed(f)
		startCancel(t, f)
		require.NoError(t, cancelResult(t, f))
		require.NoError(t, wait(t, f))
		check(t, f, mark, "cancelled", api.Cancelled)
	})

	t.Run("cancel_with_canceler", func(t *testing.T) {
		f := newOp(t, OperationClassTask, true, false)

		// A pending request is the operation's only way to be cancelled.
		canceler := requestcancel.NewHTTPRequestCanceller()
		req, err := http.NewRequest(http.MethodGet, "http://example.invalid", nil)
		require.NoError(t, err)

		var requestCtx context.Context
		_, chDone, err := requestcancel.CancelableDownload(canceler, func(r *http.Request) (*http.Response, error) {
			requestCtx = r.Context()
			return &http.Response{}, nil
		}, req)
		require.NoError(t, err)
		t.Cleanup(func() { close(chDone) })

		f.op.SetCanceler(canceler)
		require.NoError(t, f.op.Start())

		mark := seed(f)
		startCancel(t, f)
		require.NoError(t, cancelResult(t, f))

		select {
		case <-requestCtx.Done():
		default:
			t.Fatal("Request context was not cancelled")
		}

		// The request is cancelled but the run isn't done, so the operation stays cancelling.
		check(t, f, mark, "cancelling", api.Cancelling)
		_, rendered, err := f.op.Render()
		require.NoError(t, err)
		require.Empty(t, rendered.Err, "request cancelled, run still going")

		mark = seed(f)
		f.runInput <- errRun
		require.ErrorIs(t, wait(t, f), errRun)
		check(t, f, mark, "run ended", api.Cancelled)

		_, rendered, err = f.op.Render()
		require.NoError(t, err)
		require.Equal(t, errRun.Error(), rendered.Err)
	})
}
