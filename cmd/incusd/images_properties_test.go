package main

import (
	"archive/tar"
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type imagePropertiesIssue284Suite struct {
	daemonTestSuite
}

// TestImagePropertiesIssue284 runs the image property merge tests.
func TestImagePropertiesIssue284(t *testing.T) {
	suite.Run(t, &imagePropertiesIssue284Suite{})
}

// storedProperties returns the properties stored for the image in the default project.
func (s *imagePropertiesIssue284Suite) storedProperties(fingerprint string) map[string]string {
	project := api.ProjectDefaultName
	var info *api.Image
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		_, info, err = tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &project})
		return err
	})
	s.Require().NoError(err)

	properties := map[string]string{}
	maps.Copy(properties, info.Properties)

	return properties
}

// TestUpload checks that the properties header is merged whatever the archive and the token provide.
func (s *imagePropertiesIssue284Suite) TestUpload() {
	s.Require().NoError(os.MkdirAll(internalUtil.VarPath("images"), 0o700))

	cases := []struct {
		name     string
		meta     string
		metadata map[string]any
		want     map[string]string
	}{
		{name: "archive-without-properties", want: map[string]string{"custom": "value"}},
		{name: "archive-with-properties", meta: "properties:\n  os: test\n  custom: old\n", want: map[string]string{"os": "test", "custom": "value"}},
		{name: "token-without-properties", metadata: map[string]any{"properties": map[string]string(nil)}, want: map[string]string{"custom": "value"}},
		{name: "token-properties-null", meta: "properties:\n  os: test\n", metadata: map[string]any{"properties": nil}, want: map[string]string{"custom": "value"}},
	}

	for _, c := range cases {
		s.Run(c.name, func() {
			tarPath := filepath.Join(s.T().TempDir(), "image.tar")
			f, err := os.Create(tarPath)
			s.Require().NoError(err)

			meta := []byte("# " + c.name + "\narchitecture: x86_64\ncreation_date: 1700000000\n" + c.meta)
			tw := tar.NewWriter(f)
			s.Require().NoError(tw.WriteHeader(&tar.Header{Name: "metadata.yaml", Mode: 0o644, Size: int64(len(meta))}))
			_, err = tw.Write(meta)
			s.Require().NoError(err)
			s.Require().NoError(tw.WriteHeader(&tar.Header{Name: "rootfs/", Mode: 0o755, Typeflag: tar.TypeDir}))
			s.Require().NoError(tw.Close())
			s.Require().NoError(f.Close())

			post, err := os.Open(tarPath)
			s.Require().NoError(err)
			defer func() { _ = post.Close() }()

			r := httptest.NewRequest(http.MethodPost, "/1.0/images", nil)
			r.Header.Set("Content-Type", "application/octet-stream")
			r.Header.Set("X-Incus-properties", "custom=value")

			info, err := getImgPostInfo(context.Background(), s.d.State(), r, s.T().TempDir(), api.ProjectDefaultName, post, c.metadata)
			s.Require().NoError(err)

			got := map[string]string{}
			maps.Copy(got, info.Properties)
			s.Require().Equal(c.want, got)
			s.Require().Equal(c.want, s.storedProperties(info.Fingerprint))
		})
	}
}

// TestPatch checks that a PATCH with null properties keeps the stored ones.
func (s *imagePropertiesIssue284Suite) TestPatch() {
	cases := []struct {
		name        string
		fingerprint string
		body        string
		want        map[string]string
	}{
		{name: "properties-null", fingerprint: strings.Repeat("a", 64), body: `{"properties": null}`, want: map[string]string{"os": "test", "release": "1"}},
		{name: "properties-merge", fingerprint: strings.Repeat("b", 64), body: `{"properties": {"release": "2", "variant": "x"}}`, want: map[string]string{"os": "test", "release": "2", "variant": "x"}},
	}

	for _, c := range cases {
		s.Run(c.name, func() {
			err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.CreateImage(ctx, api.ProjectDefaultName, c.fingerprint, "image.tar", 1, false, false, "x86_64", time.Now(), time.Time{}, map[string]string{"os": "test", "release": "1"}, "container", nil)
			})
			s.Require().NoError(err)

			r := httptest.NewRequest(http.MethodPatch, "/1.0/images/"+c.fingerprint, strings.NewReader(c.body))
			r.SetPathValue("fingerprint", c.fingerprint)

			rec := httptest.NewRecorder()
			s.Require().NoError(imagePatch(s.d, r).Render(rec))
			s.Require().Equal(http.StatusOK, rec.Code, rec.Body.String())
			s.Require().Equal(c.want, s.storedProperties(c.fingerprint))
		})
	}
}
