package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cowsqlcluster "github.com/cowsql/go-cowsql/cluster"
	cowsqlTLS "github.com/cowsql/go-cowsql/cluster/tls"
	"github.com/stretchr/testify/suite"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type issue846Suite struct {
	daemonTestSuite
}

// TestIssue846ClusterCreates checks the origin and member sides of creation.
func TestIssue846ClusterCreates(t *testing.T) {
	suite.Run(t, &issue846Suite{})
}

// issue846Request supplies the identity normally set by the API router.
func issue846Request(method string, path string, body io.Reader, notified bool) *http.Request {
	r := httptest.NewRequest(method, path, body)
	protocol := "unix"
	if notified {
		protocol = "cluster"
		r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
	}

	ctx := context.WithValue(r.Context(), request.CtxProtocol, protocol)
	ctx = context.WithValue(ctx, request.CtxUsername, "member")
	return r.WithContext(ctx)
}

type issue846Call struct {
	done chan struct{}
	err  error
}

// issue846Start retains the result so the test can drain the call after a timeout.
func issue846Start(run func() error) *issue846Call {
	call := &issue846Call{done: make(chan struct{})}
	go func() {
		call.err = run()
		close(call.done)
	}()

	return call
}

// wait returns the original result even on a second wait.
func (c *issue846Call) wait(limit time.Duration) error {
	select {
	case <-c.done:
		return c.err
	case <-time.After(limit):
		return context.DeadlineExceeded
	}
}

type issue846Gateway struct {
	cowsqlcluster.Gateway

	called atomic.Bool
	notify func() error
}

// NewNotifier runs the peer once so a competing origin can finish its own notification.
func (g *issue846Gateway) NewNotifier(context.Context, cowsqlTLS.CertInfo, cowsqlTLS.CertInfo, cowsqlcluster.NotifierPolicy) (cowsqlcluster.Notifier, error) {
	return func(func(context.Context, string, cowsqlTLS.CertInfo, cowsqlTLS.CertInfo) error) []error {
		if g.notify == nil || g.called.Swap(true) {
			return nil
		}

		return []error{g.notify()}
	}, nil
}

// issue846WithPeer waits for the peer again after the origin has released its lock.
func issue846WithPeer(t *testing.T, d *Daemon, origin func() error, peer func() error) error {
	t.Helper()
	started := make(chan *issue846Call, 1)
	old := d.gateway
	d.gateway = &issue846Gateway{
		Gateway: old,
		notify: func() error {
			call := issue846Start(peer)
			started <- call
			return call.wait(2 * time.Second)
		},
	}

	defer func() { d.gateway = old }()

	err := issue846Start(origin).wait(5 * time.Second)
	select {
	case call := <-started:
		peerErr := call.wait(3 * time.Second)
		if peerErr != nil {
			t.Errorf("Peer failed: %v", peerErr)
		}

	default:
		t.Errorf("Origin did not notify its peer: %v", err)
	}

	return err
}

type issue846Resource struct {
	field   string
	message string
	lock    *sync.Mutex
}

var (
	issue846Network = issue846Resource{"network", "Marked network local status as created", &networkCreateLock}
	issue846Pool    = issue846Resource{"pool", "Marked storage pool local status as created", &storagePoolCreateLock}
)

// post defines an object on the member or completes the member's part of a create.
func (k issue846Resource) post(d *Daemon, name string, notified bool, pause func()) func() error {
	path := "/1.0/networks"
	body := fmt.Sprintf(`{"name":%q,"type":"bridge"}`, name)
	handler := networksPost
	if k == issue846Pool {
		path = "/1.0/storage-pools"
		body = fmt.Sprintf(`{"name":%q,"driver":"dir"}`, name)
		handler = storagePoolsPost
	}

	if !notified {
		path += "?target=" + d.State().ServerName
	}

	var reader io.Reader = strings.NewReader(body)
	if pause != nil {
		reader = &issue846Reader{Reader: reader, pause: pause}
	}

	r := issue846Request(http.MethodPost, path, reader, notified)
	return func() error {
		rec := httptest.NewRecorder()
		err := handler(d, r).Render(rec)
		if err != nil {
			return err
		}

		if rec.Code != http.StatusCreated {
			return fmt.Errorf("POST %s returned %d: %s", path, rec.Code, rec.Body.String())
		}

		return nil
	}
}

// origin holds the client lock through the cluster helper, as the POST handler does.
func (k issue846Resource) origin(d *Daemon, name string) error {
	if !k.lock.TryLock() {
		return errors.New("origin lock is already held")
	}

	defer k.lock.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st := d.State()
	if k == issue846Pool {
		var pool *api.StoragePool
		err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			_, pool, _, err = tx.GetStoragePoolInAnyState(ctx, name)
			return err
		})
		if err != nil {
			return err
		}

		req := api.StoragePoolsPost{Name: name, Driver: "dir", StoragePoolPut: api.StoragePoolPut{Config: map[string]string{}}}
		return storagePoolsPostCluster(ctx, st, pool, req, clusterRequest.ClientTypeNormal)
	}

	driver, err := network.LoadByType("bridge")
	if err != nil {
		return err
	}

	config := map[string]string{"ipv4.address": "none", "ipv6.address": "none"}
	req := api.NetworksPost{Name: name, Type: "bridge", NetworkPut: api.NetworkPut{Config: config}}
	return networksPostCluster(ctx, st, api.ProjectDefaultName, nil, req, clusterRequest.ClientTypeNormal, driver)
}

// pair prepares two pending objects with short names unlikely to match a host interface.
func (k issue846Resource) pair(s *issue846Suite) (string, string) {
	x := "i846x" + strings.ToLower(rand.Text()[:8])
	y := "i846y" + strings.ToLower(rand.Text()[:8])
	for _, name := range []string{x, y} {
		err := issue846Start(k.post(s.d, name, false, nil)).wait(3 * time.Second)
		s.Require().NoError(err)
	}

	return x, y
}

// checkCreated reads the member rows even when the global record is still pending.
func (k issue846Resource) checkCreated(d *Daemon, names ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	return d.db.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range names {
			if k == issue846Pool {
				_, _, members, err := tx.GetStoragePoolInAnyState(ctx, name)
				if err != nil {
					return err
				}

				member, ok := members[tx.GetNodeID()]
				if !ok || member.State != db.StoragePoolCreated {
					return fmt.Errorf("missing created pool member for %q", name)
				}
			} else {
				_, _, members, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, name)
				if err != nil {
					return err
				}

				member, ok := members[tx.GetNodeID()]
				if !ok || db.NetworkStateToAPIStatus(member.State) != api.NetworkStatusCreated {
					return fmt.Errorf("missing created network member for %q", name)
				}
			}
		}

		return nil
	})
}

// TestReciprocalCreate delivers another object's notification while the origin is notifying.
func (s *issue846Suite) TestReciprocalCreate() {
	for _, kind := range []issue846Resource{issue846Network, issue846Pool} {
		s.Run(kind.field, func() {
			x, y := kind.pair(s)
			origin := func() error { return kind.origin(s.d, x) }
			err := issue846WithPeer(s.T(), s.d, origin, kind.post(s.d, y, true, nil))
			s.Require().NoError(err)
			s.Require().NoError(kind.checkCreated(s.d, x, y))
		})
	}
}

type issue846Gate struct {
	reached chan struct{}
	pause   func()
	release func()
}

// issue846NewGate gives each pause its own bounded wait and idempotent release.
func issue846NewGate(t *testing.T) *issue846Gate {
	t.Helper()
	resume := make(chan struct{})
	g := &issue846Gate{reached: make(chan struct{})}
	g.release = sync.OnceFunc(func() { close(resume) })
	g.pause = sync.OnceFunc(func() {
		close(g.reached)
		select {
		case <-resume:
		case <-time.After(4 * time.Second):
			t.Error("Timed out waiting for release")
		}
	})

	return g
}

// overlap runs the second request during the pause and drains both before checking the result.
func (g *issue846Gate) overlap(s *issue846Suite, first func() error, second func() error, blocked bool) {
	defer g.release()

	a := issue846Start(first)
	select {
	case <-g.reached:
	case <-a.done:
		s.T().Fatalf("First request returned before the pause: %v", a.err)
	case <-time.After(3 * time.Second):
		g.release()
		s.T().Fatalf("Pause not reached: %v", a.wait(3*time.Second))
	}

	b := issue846Start(second)
	limit := 2 * time.Second
	if blocked {
		limit = 200 * time.Millisecond
	}

	early := b.wait(limit)
	g.release()
	firstErr := a.wait(3 * time.Second)
	secondErr := b.wait(3 * time.Second)
	s.Require().NoError(firstErr)
	s.Require().NoError(secondErr)
	if blocked {
		s.Require().ErrorIs(early, context.DeadlineExceeded)
	} else {
		s.Require().NoError(early)
	}
}

type issue846Logger struct {
	logger.Logger

	kind  issue846Resource
	name  string
	pause func()
}

// Debug pauses only the origin at its local status transition.
func (l *issue846Logger) Debug(msg string, args ...logger.Ctx) {
	if msg == l.kind.message {
		for _, fields := range args {
			if fields[l.kind.field] == l.name {
				l.pause()
				break
			}
		}
	}

	l.Logger.Debug(msg, args...)
}

// TestLocalSerialization keeps two local creates from running concurrently.
func (s *issue846Suite) TestLocalSerialization() {
	for _, kind := range []issue846Resource{issue846Network, issue846Pool} {
		s.Run(kind.field, func() {
			x, y := kind.pair(s)
			gate := issue846NewGate(s.T())
			old := s.d.gateway
			s.d.gateway = &issue846Gateway{Gateway: old}
			defer func() { s.d.gateway = old }()

			previous := logger.Log
			logger.Log = &issue846Logger{Logger: previous, kind: kind, name: x, pause: gate.pause}
			defer func() { logger.Log = previous }()

			origin := func() error { return kind.origin(s.d, x) }
			gate.overlap(s, origin, kind.post(s.d, y, true, nil), true)
			s.Require().NoError(kind.checkCreated(s.d, x, y))
		})
	}
}

// TestStandaloneSerialization keeps a notification from running next to a standalone network create.
func (s *issue846Suite) TestStandaloneSerialization() {
	_, y := issue846Network.pair(s)
	x := "i846s" + strings.ToLower(rand.Text()[:8])
	gate := issue846NewGate(s.T())
	previous := logger.Log
	logger.Log = &issue846Logger{Logger: previous, kind: issue846Network, name: x, pause: gate.pause}
	defer func() { logger.Log = previous }()

	origin := func() error {
		body := fmt.Sprintf(`{"name":%q,"type":"bridge","config":{"ipv4.address":"none","ipv6.address":"none"}}`, x)
		rec := httptest.NewRecorder()
		err := networksPost(s.d, issue846Request(http.MethodPost, "/1.0/networks", strings.NewReader(body), false)).Render(rec)
		if err != nil {
			return err
		}

		if rec.Code != http.StatusCreated {
			return fmt.Errorf("POST /1.0/networks returned %d: %s", rec.Code, rec.Body.String())
		}

		return nil
	}

	gate.overlap(s, origin, issue846Network.post(s.d, y, true, nil), true)
	s.Require().NoError(issue846Network.checkCreated(s.d, x, y))
}

// TestClientSerialization checks that ordinary requests still take the origin lock.
func (s *issue846Suite) TestClientSerialization() {
	for _, kind := range []issue846Resource{issue846Network, issue846Pool} {
		s.Run(kind.field, func() {
			post := kind.post(s.d, "issue846client", false, nil)
			s.Require().True(kind.lock.TryLock())
			release := sync.OnceFunc(kind.lock.Unlock)
			defer release()

			call := issue846Start(post)
			early := call.wait(200 * time.Millisecond)
			release()
			s.Require().NoError(call.wait(3 * time.Second))
			s.Require().ErrorIs(early, context.DeadlineExceeded)
		})
	}
}

type issue846Reader struct {
	io.Reader

	pause func()
}

// Read pauses before supplying the first byte of the JSON request.
func (r *issue846Reader) Read(p []byte) (int, error) {
	r.pause()
	return r.Reader.Read(p)
}

// TestPoolDecode allows another client through while the first body is stalled.
func (s *issue846Suite) TestPoolDecode() {
	gate := issue846NewGate(s.T())
	first := issue846Pool.post(s.d, "issue846slow", false, gate.pause)
	second := issue846Pool.post(s.d, "issue846fast", false, nil)
	gate.overlap(s, first, second, false)
}
