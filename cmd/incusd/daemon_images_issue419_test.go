package main

import (
	"context"
	"time"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/shared/api"
)

// TestIssue419LxdDownload checks that a download with the legacy protocol name "lxd" succeeds and records an Incus source.
func (s *issue392ImageSuite) TestIssue419LxdDownload() {
	f, cleanup := s.newFixture()
	defer cleanup()

	project := "b"
	info := f.remote("issue419-lxd")
	f.setAlias(info)
	args := f.cacheArgs(project)
	args.Protocol = "lxd"

	r := issue392Request(project)
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	img, created, err := s.download(f, r.WithContext(ctx), args)
	s.Require().NoError(err)
	s.Require().True(created)
	s.Require().Equal(info.Fingerprint, img.Fingerprint)

	var source api.ImageSource
	err = f.st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		id, _, err := tx.GetImage(ctx, info.Fingerprint, dbCluster.ImageFilter{Project: &project})
		if err != nil {
			return err
		}

		_, source, err = tx.GetImageSource(ctx, id)

		return err
	})
	s.Require().NoError(err)
	s.Require().Equal("incus", source.Protocol)
	s.Require().Equal(f.server.URL, source.Server)
	s.Require().Equal(issue392Alias, source.Alias)
}
