package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
)

type issue412SourceSuite struct {
	daemonTestSuite
}

// TestInstanceSourceIssue412 checks cached image source protocol handling.
func TestInstanceSourceIssue412(t *testing.T) {
	suite.Run(t, &issue412SourceSuite{})
}

// TestCachedSourceProtocol checks defaulting and explicit protocol selection.
func (s *issue412SourceSuite) TestCachedSourceProtocol() {
	require := s.Require()
	projectName := "default"
	st := s.d.State()
	require.NotEmpty(st.OS.Architectures)

	architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
	require.NoError(err)

	server := "https://issue412.invalid"
	alias := "issue412/alias"
	incusFingerprint := strings.Repeat("1", 64)
	streamsFingerprint := strings.Repeat("2", 64)
	images := []struct {
		protocol    string
		fingerprint string
		created     time.Time
	}{
		{protocol: "incus", fingerprint: incusFingerprint, created: time.Unix(1000, 0).UTC()},
		{protocol: "simplestreams", fingerprint: streamsFingerprint, created: time.Unix(2000, 0).UTC()},
	}

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		profileID, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{
			Project: projectName,
			Name:    "issue412",
		})
		if err != nil {
			return err
		}

		for _, img := range images {
			err := tx.CreateImage(ctx, projectName, img.fingerprint, "issue412.tar", 0, false, true, architecture, img.created, time.Time{}, nil, "container", []int64{profileID})
			if err != nil {
				return err
			}

			imageID, _, err := tx.GetImage(ctx, img.fingerprint, dbCluster.ImageFilter{Project: &projectName})
			if err != nil {
				return err
			}

			err = tx.SetImageCachedAndLastUseDate(ctx, projectName, img.fingerprint, time.Now().UTC())
			if err != nil {
				return err
			}

			err = tx.CreateImageSource(ctx, imageID, server, img.protocol, "", alias)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(err)

	rows := []struct {
		name        string
		protocol    string
		fingerprint string
		notFound    bool
	}{
		{name: "omitted", protocol: "", fingerprint: incusFingerprint},
		{name: "incus", protocol: "incus", fingerprint: incusFingerprint},
		{name: "simplestreams", protocol: "simplestreams", fingerprint: streamsFingerprint},
		{name: "bogus", protocol: "bogus", notFound: true},
	}

	for _, row := range rows {
		s.Run(row.name, func() {
			require := s.Require()
			var info *api.Image
			var ref string
			err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				info, err = getSourceImageFromInstanceSource(ctx, st, tx, projectName, api.InstanceSource{
					Type:     "image",
					Server:   server,
					Protocol: row.protocol,
					Alias:    alias,
				}, &ref, "container")
				return err
			})
			require.Equal(alias, ref)

			if row.notFound {
				require.True(api.StatusErrorCheck(err, http.StatusNotFound), "unexpected error: %v", err)
				require.Nil(info)
				return
			}

			require.NoError(err)
			require.NotNil(info)
			require.Equal(row.fingerprint, info.Fingerprint)
			require.Equal(projectName, info.Project)
			require.Equal(architecture, info.Architecture)
			require.ElementsMatch([]string{"default", "issue412"}, info.Profiles)
		})
	}
}
