package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/locking"
	"github.com/lxc/incus/v7/internal/server/operations"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type issue847Suite struct {
	daemonTestSuite
}

// TestIssue847ImageDelete checks concurrent deletes and image reuse during notification.
func TestIssue847ImageDelete(t *testing.T) {
	suite.Run(t, &issue847Suite{})
}

// issue847Insert gives the project its own record of the same image.
func issue847Insert(d *Daemon, project string, fingerprint string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	return d.db.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		if project != api.ProjectDefaultName {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: project})
			if err != nil {
				return err
			}

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.images": "true", "features.profiles": "false"})
			if err != nil {
				return err
			}
		}

		return tx.CreateImage(ctx, project, fingerprint, "image.tar", 1, false, false, "x86_64", time.Now(), time.Time{}, nil, "container", nil)
	})
}

// image creates a separate fingerprint and local file for each test.
func (s *issue847Suite) image() string {
	fingerprint := fmt.Sprintf("%x", sha256.Sum256([]byte(s.T().Name())))
	s.Require().NoError(issue847Insert(s.d, api.ProjectDefaultName, fingerprint))
	s.Require().NoError(os.MkdirAll(internalUtil.VarPath("images"), 0o700))
	s.Require().NoError(os.WriteFile(internalUtil.VarPath("images", fingerprint), []byte("x"), 0o600))
	return fingerprint
}

// checkRecord checks a project independently of the presence of the file.
func (s *issue847Suite) checkRecord(project string, fingerprint string, want bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var exists bool
	err := s.d.db.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		exists, err = tx.ImageExists(ctx, project, fingerprint)
		return err
	})

	s.Require().NoError(err)
	s.Require().Equal(want, exists)
}

// issue847StartDelete renders the real handler response to start the operation.
func issue847StartDelete(d *Daemon, fingerprint string, notified bool) (*operations.Operation, error) {
	r := issue846Request(http.MethodDelete, "/1.0/images/"+fingerprint, nil, notified)
	r.SetPathValue("fingerprint", fingerprint)
	resp := imageDelete(d, r)
	rec := httptest.NewRecorder()
	err := resp.Render(rec)
	if err != nil {
		return nil, err
	}

	if rec.Code != http.StatusAccepted {
		return nil, fmt.Errorf("DELETE returned %d: %s", rec.Code, rec.Body.String())
	}

	return operations.OperationGetInternal(resp.String())
}

// issue847Wait bounds the operation independently of the notifier's deadline.
func issue847Wait(op *operations.Operation, limit time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()

	return op.Wait(ctx)
}

// issue847Delete runs a complete delete from the client or a peer.
func issue847Delete(d *Daemon, fingerprint string, notified bool) func() error {
	return func() error {
		op, err := issue847StartDelete(d, fingerprint, notified)
		if err != nil {
			return err
		}

		return issue847Wait(op, 4*time.Second)
	}
}

// TestReciprocalDelete requires a notified delete to finish inside the origin's notification.
func (s *issue847Suite) TestReciprocalDelete() {
	fingerprint := s.image()
	origin := issue847Delete(s.d, fingerprint, false)
	err := issue846WithPeer(s.T(), s.d, origin, issue847Delete(s.d, fingerprint, true))
	s.Require().NoError(err)
	s.checkRecord(api.ProjectDefaultName, fingerprint, false)

	unlock, _ := locking.TryLock("ImageOperation_" + fingerprint)
	s.Require().NotNil(unlock)
	unlock()
}

// TestCompetingOrigin checks the error of the origin that loses the deletion race.
func (s *issue847Suite) TestCompetingOrigin() {
	fingerprint := s.image()
	origin := issue847Delete(s.d, fingerprint, false)
	err := issue846WithPeer(s.T(), s.d, origin, issue847Delete(s.d, fingerprint, false))
	s.Require().EqualError(err, "Image not found")
	s.Require().True(api.StatusErrorCheck(err, http.StatusNotFound))
	s.checkRecord(api.ProjectDefaultName, fingerprint, false)
}

// TestNewReference preserves the file when another project acquires the image during notification.
func (s *issue847Suite) TestNewReference() {
	fingerprint := s.image()
	origin := issue847Delete(s.d, fingerprint, false)
	err := issue846WithPeer(s.T(), s.d, origin, func() error {
		return issue847Insert(s.d, "issue847", fingerprint)
	})

	s.Require().NoError(err)
	s.checkRecord(api.ProjectDefaultName, fingerprint, false)
	s.checkRecord("issue847", fingerprint, true)
	data, err := os.ReadFile(internalUtil.VarPath("images", fingerprint))
	s.Require().NoError(err)
	s.Require().Equal([]byte("x"), data)
}

// TestRetakeAfterNotification requires the origin to wait for an image operation that took the lock during notification.
func (s *issue847Suite) TestRetakeAfterNotification() {
	fingerprint := s.image()
	held := make(chan locking.UnlockFunc)
	abandoned := make(chan struct{})
	abandon := sync.OnceFunc(func() { close(abandoned) })
	defer abandon()

	old := s.d.gateway
	s.d.gateway = &issue846Gateway{
		Gateway: old,
		notify: func() error {
			unlock, _ := locking.TryLock("ImageOperation_" + fingerprint)
			if unlock == nil {
				return errors.New("Image lock held during notification")
			}

			select {
			case held <- unlock:
			case <-abandoned:
				unlock()
			}

			return nil
		},
	}

	defer func() { s.d.gateway = old }()

	op, err := issue847StartDelete(s.d, fingerprint, false)
	s.Require().NoError(err)

	var unlock locking.UnlockFunc
	select {
	case unlock = <-held:
	case <-time.After(3 * time.Second):
		abandon()
	}

	early := issue847Wait(op, time.Second)
	if unlock != nil {
		unlock()
	}

	s.Require().NoError(issue847Wait(op, 3*time.Second))
	s.Require().NotNil(unlock)
	s.Require().ErrorIs(early, context.DeadlineExceeded)
	s.checkRecord(api.ProjectDefaultName, fingerprint, false)
}

// TestNotifiedDeleteLock checks that notifications still serialize local file deletion.
func (s *issue847Suite) TestNotifiedDeleteLock() {
	fingerprint := s.image()
	unlock, _ := locking.TryLock("ImageOperation_" + fingerprint)
	s.Require().NotNil(unlock)
	defer unlock()

	op, err := issue847StartDelete(s.d, fingerprint, true)
	s.Require().NoError(err)
	early := issue847Wait(op, 200*time.Millisecond)
	unlock()
	s.Require().NoError(issue847Wait(op, 3*time.Second))
	s.Require().ErrorIs(early, context.DeadlineExceeded)
	s.checkRecord(api.ProjectDefaultName, fingerprint, true)
	_, err = os.Stat(internalUtil.VarPath("images", fingerprint))
	s.Require().ErrorIs(err, os.ErrNotExist)
}
