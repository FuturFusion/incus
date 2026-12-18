package main

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/shared/api"
)

type issue300CopyStatefulSuite struct {
	daemonTestSuite
}

func TestIssue300CopyStatefulSuite(t *testing.T) {
	suite.Run(t, &issue300CopyStatefulSuite{})
}

// TestCopySavedStateIntent checks that an instance with saved state copies to another name only without its state.
func (s *issue300CopyStatefulSuite) TestCopySavedStateIntent() {
	st := s.d.State()
	_, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: "c1", Stateful: true}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "c1", "", db.StoragePoolVolumeTypeContainer, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		return err
	})
	s.Require().NoError(err)

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	defer client.Disconnect()

	src, _, err := client.GetInstance("c1")
	s.Require().NoError(err)
	s.Require().True(src.Stateful)
	s.Require().Equal(api.Stopped, src.StatusCode)

	for _, tt := range []struct {
		name string
		args incus.InstanceCopyArgs
	}{
		{name: "saved-state", args: incus.InstanceCopyArgs{Name: "c2", Live: true}},
		{name: "stateless", args: incus.InstanceCopyArgs{Name: "c3"}},
		{name: "refresh-missing", args: incus.InstanceCopyArgs{Name: "c4", Refresh: true}},
	} {
		s.Run(tt.name, func() {
			rop, err := client.CopyInstance(client, *src, &tt.args)
			if tt.args.Live {
				s.Require().EqualError(err, `Instance name cannot be changed during stateful copy ("c1" to "c2")`)
				s.Require().Nil(rop)
				_, _, err = client.GetInstance(tt.args.Name)
				s.Require().True(api.StatusErrorCheck(err, http.StatusNotFound), "Unexpected error: %v", err)
				return
			}

			s.Require().NoError(err)
			s.Require().NotNil(rop)
			done := make(chan error, 1)
			go func() { done <- rop.Wait() }()

			select {
			case waitErr := <-done:
				s.Require().NoError(waitErr)
			case <-time.After(10 * time.Second):
				s.T().Fatal("Timed out waiting for the copy to end")
			}

			target, _, err := client.GetInstance(tt.args.Name)
			s.Require().NoError(err)
			s.Require().False(target.Stateful, "Target %q kept the saved state", tt.args.Name)
		})
	}

	src, _, err = client.GetInstance("c1")
	s.Require().NoError(err)
	s.Require().True(src.Stateful)
}
