package ovn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	ovsdbClient "github.com/ovn-kubernetes/libovsdb/client"
	ovsdbModel "github.com/ovn-kubernetes/libovsdb/model"
	"github.com/ovn-kubernetes/libovsdb/ovsdb"
)

// reconnectPause prevents busy loops without delaying the first reconnect attempt.
const reconnectPause = 500 * time.Millisecond

// reconnectTimeout bounds one connection round over all endpoints.
const reconnectTimeout = 5 * time.Second

// endpointRotation tries another endpoint first after each failed round, so a silent server can't use up every round.
// It holds the libovsdb client only: a reference to our wrapper would keep its finalizer from running.
type endpointRotation struct {
	client    ovsdbClient.Client
	endpoints []string
}

// Reset keeps the order of the endpoints.
func (r *endpointRotation) Reset() {}

// NextBackOff makes the next endpoint the first one tried and returns the pause before the next round.
func (r *endpointRotation) NextBackOff() time.Duration {
	// UpdateEndpoints keeps the current first endpoint first, so pass the new first one alone before all of them.
	r.endpoints = slices.Concat(r.endpoints[1:], r.endpoints[:1])
	r.client.UpdateEndpoints(r.endpoints[:1])
	r.client.UpdateEndpoints(r.endpoints)

	return reconnectPause
}

// connectOVN makes the first connection within the deadline of ctx. With several endpoints, each one is tried first in
// turn for its share of the time while it doesn't answer, and reconnections rotate the same way.
func connectOVN(ctx context.Context, client ovsdbClient.Client, dbAddr string) error {
	if !strings.Contains(dbAddr, ",") {
		return client.Connect(ctx)
	}

	r := &endpointRotation{client: client, endpoints: strings.Split(dbAddr, ",")}
	err := client.SetOption(ovsdbClient.WithReconnect(reconnectTimeout, r))
	if err != nil {
		return err
	}

	deadline, _ := ctx.Deadline()
	for i := range len(r.endpoints) - 1 {
		attemptDeadline := time.Now().Add(min(reconnectTimeout, time.Until(deadline)/time.Duration(len(r.endpoints)-i)))
		attemptCtx, cancel := context.WithDeadline(ctx, attemptDeadline)
		err = client.Connect(attemptCtx)
		expired := !time.Now().Before(attemptDeadline)
		cancel()
		if err == nil || !expired || ctx.Err() != nil {
			return err
		}

		_ = r.NextBackOff()
	}

	return client.Connect(ctx)
}

// timeoutClient wraps a libovsdb client so operations can't wait forever for a reconnection.
type timeoutClient struct {
	ovsdbClient.Client

	name string

	mu          sync.Mutex
	unreachable bool
}

// timeoutContext applies a default deadline to the context if it doesn't have one.
// Once a wait has timed out, later calls only wait briefly until one succeeds again.
func (c *timeoutClient) timeoutContext(ctx context.Context) (context.Context, context.CancelFunc) {
	_, ok := ctx.Deadline()
	if ok {
		return ctx, func() {}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.unreachable {
		return context.WithTimeout(ctx, 5*time.Second)
	}

	return context.WithTimeout(ctx, 30*time.Second)
}

// checkErr records whether the call timed out and wraps the error accordingly.
func (c *timeoutClient) checkErr(ctx context.Context, err error) error {
	timedOut := errors.Is(ctx.Err(), context.DeadlineExceeded)

	c.mu.Lock()
	c.unreachable = timedOut
	c.mu.Unlock()

	if !timedOut {
		return err
	}

	if err == nil {
		err = ctx.Err()
	}

	return fmt.Errorf("OVN %s database unavailable: %w", c.name, err)
}

// Get retrieves a record from the cache, waiting a bounded time for a consistent cache.
func (c *timeoutClient) Get(ctx context.Context, m ovsdbModel.Model) error {
	ctx, cancel := c.timeoutContext(ctx)
	defer cancel()

	return c.checkErr(ctx, c.Client.Get(ctx, m))
}

// List retrieves records from the cache, waiting a bounded time for a consistent cache.
func (c *timeoutClient) List(ctx context.Context, result any) error {
	ctx, cancel := c.timeoutContext(ctx)
	defer cancel()

	return c.checkErr(ctx, c.Client.List(ctx, result))
}

// Transact runs the transaction, waiting a bounded time for a connection.
func (c *timeoutClient) Transact(ctx context.Context, operations ...ovsdb.Operation) ([]ovsdb.OperationResult, error) {
	ctx, cancel := c.timeoutContext(ctx)
	defer cancel()

	resp, err := c.Client.Transact(ctx, operations...)

	return resp, c.checkErr(ctx, err)
}
