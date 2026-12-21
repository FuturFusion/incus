package main

import (
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	incus "github.com/lxc/incus/v7/client"
	u "github.com/lxc/incus/v7/cmd/incus/usage"
	"github.com/lxc/incus/v7/shared/api"
)

// issue734Server is a fake cluster with volume "v" on the local pool of member "m1".
type issue734Server struct {
	incus.InstanceServer

	snapshots *[]api.StorageVolumeSnapshot
	during    bool // The snapshot expires and another of its name is created during the copy.
	deleted   *bool
}

func (s *issue734Server) IsClustered() bool { return true }

func (s *issue734Server) UseTarget(string) incus.InstanceServer {
	target := *s
	return &target
}

func (s *issue734Server) GetStoragePoolVolume(string, string, string) (*api.StorageVolume, string, error) {
	return &api.StorageVolume{Name: "v", Type: "custom", Location: "m1"}, "", nil
}

func (s *issue734Server) GetStoragePoolVolumeSnapshots(string, string, string) ([]api.StorageVolumeSnapshot, error) {
	return *s.snapshots, nil
}

func (s *issue734Server) CopyStoragePoolVolume(string, incus.InstanceServer, string, api.StorageVolume, *incus.StoragePoolVolumeCopyArgs) (incus.RemoteOperation, error) {
	if s.during {
		*s.snapshots = []api.StorageVolumeSnapshot{{Name: "daily", CreatedAt: time.Unix(2, 0)}}
	}

	return &bug109Operation{}, nil
}

func (s *issue734Server) DeleteStoragePoolVolume(string, string, string) error {
	*s.deleted = true
	return nil
}

// TestIssue734MoveKeepsNewSnapshot checks that a move, which copies the volume of a cluster member's local pool and then deletes it, keeps the source if it got a snapshot meanwhile.
func TestIssue734MoveKeepsNewSnapshot(t *testing.T) {
	for _, during := range []bool{false, true} {
		deleted := false
		server := &issue734Server{snapshots: &[]api.StorageVolumeSnapshot{{Name: "daily", CreatedAt: time.Unix(1, 0)}}, during: during, deleted: &deleted}
		volume := func(pool string) *u.Parsed {
			return &u.Parsed{RemoteServer: server, RemoteObject: &u.Parsed{List: []*u.Parsed{{String: pool}, {String: "v"}}}}
		}

		global := &cmdGlobal{flagQuiet: true}
		move := cmdStorageVolumeCopy{global: global, storage: &cmdStorage{global: global}, storageVolume: &cmdStorageVolume{global: global}}
		err := move.copyOrMove(&cobra.Command{Use: "move"}, []*u.Parsed{volume("pa"), volume("pb")})
		require.Equal(t, !during, deleted)
		if during {
			require.EqualError(t, err, "Failed deleting source volume after copy: A snapshot of it was created during the copy")
		} else {
			require.NoError(t, err)
		}
	}
}
