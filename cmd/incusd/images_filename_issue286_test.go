package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/request"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type issue286ImageFilenameSuite struct {
	daemonTestSuite
}

// TestImageFilenameIssue286 runs the image copy filename tests.
func TestImageFilenameIssue286(t *testing.T) {
	suite.Run(t, &issue286ImageFilenameSuite{})
}

// storedImage returns the image record stored in the default project.
func (s *issue286ImageFilenameSuite) storedImage(fingerprint string) *api.Image {
	project := api.ProjectDefaultName

	var info *api.Image
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		_, info, err = tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &project})
		return err
	})
	s.Require().NoError(err)

	return info
}

// TestPull checks that a pull keeps the source image's filename unless the request sets one.
func (s *issue286ImageFilenameSuite) TestPull() {
	s.Require().NoError(os.MkdirAll(internalUtil.VarPath("images"), 0o700))

	cases := []struct {
		name     string
		filename string
		want     string
	}{
		{name: "kept", want: "source.tar.xz"},
		{name: "override", filename: "override.tar.xz", want: "override.tar.xz"},
	}

	// One unified image per case, so that each pull downloads afresh.
	images := map[string][]byte{}
	fingerprints := map[string]string{}
	for _, c := range cases {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		meta := []byte("# " + c.name + "\narchitecture: x86_64\ncreation_date: 1700000000\n")
		s.Require().NoError(tw.WriteHeader(&tar.Header{Name: "metadata.yaml", Mode: 0o644, Size: int64(len(meta))}))
		_, err := tw.Write(meta)
		s.Require().NoError(err)
		s.Require().NoError(tw.WriteHeader(&tar.Header{Name: "rootfs/", Mode: 0o755, Typeflag: tar.TypeDir}))
		s.Require().NoError(tw.Close())

		fingerprint := fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))
		images[fingerprint] = buf.Bytes()
		fingerprints[c.name] = fingerprint
	}

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	// A public Incus image server whose image records carry a filename.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0/images/{rest...}", func(w http.ResponseWriter, r *http.Request) {
		rest := r.PathValue("rest")
		for fingerprint, data := range images {
			switch rest {
			case fingerprint:
				image := api.Image{Fingerprint: fingerprint, Filename: "source.tar.xz", Type: "container", Architecture: "x86_64", Size: int64(len(data)), ImagePut: api.ImagePut{Public: true}}
				metadata, _ := json.Marshal(image)
				reply(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: metadata})
				return
			case fingerprint + "/export":
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("Content-Disposition", "attachment; filename="+fingerprint+".tar")
				_, _ = w.Write(data)
				return
			}
		}

		reply(w, http.StatusNotFound, api.Response{Type: api.ErrorResponse, Code: http.StatusNotFound, Error: "Image not found"})
	})

	server := httptest.NewTLSServer(mux)
	defer server.Close()

	certificate := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))

	for _, c := range cases {
		s.Run(c.name, func() {
			fingerprint := fingerprints[c.name]
			req := api.ImagesPost{
				Filename: c.filename,
				Source: &api.ImagesPostSource{
					ImageSource: api.ImageSource{Server: server.URL, Protocol: "incus", Certificate: certificate},
					Fingerprint: fingerprint,
					Mode:        "pull",
					Type:        "image",
				},
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/images", nil)
			_, err := imgPostRemoteInfo(context.Background(), s.d.State(), r, req, nil, api.ProjectDefaultName, -1)
			s.Require().NoError(err)
			s.Require().Equal(c.want, s.storedImage(fingerprint).Filename)
		})
	}
}

// TestURLImport checks that an import by URL of a known image keeps its filename unless the request sets one.
func (s *issue286ImageFilenameSuite) TestURLImport() {
	cases := []struct {
		name     string
		filename string
		want     string
	}{
		{name: "kept", want: "stored.tar.xz"},
		{name: "override", filename: "override.tar.xz", want: "override.tar.xz"},
	}

	// The image server answers the HEAD request with the image's hash and download URL.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Incus-Image-Hash", r.URL.Path[1:])
		w.Header().Set("Incus-Image-URL", "http://"+r.Host+r.URL.Path+".tar")
	}))
	defer server.Close()

	for _, c := range cases {
		s.Run(c.name, func() {
			fingerprint := fmt.Sprintf("%x", sha256.Sum256([]byte(c.name)))
			err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.CreateImage(ctx, api.ProjectDefaultName, fingerprint, "stored.tar.xz", 1, false, false, "x86_64", time.Now(), time.Time{}, map[string]string{"os": "test"}, "container", nil)
			})
			s.Require().NoError(err)

			req := api.ImagesPost{
				Filename: c.filename,
				ImagePut: api.ImagePut{Public: true, Properties: map[string]string{"custom": "value"}},
				Source:   &api.ImagesPostSource{Type: "url", URL: server.URL + "/" + fingerprint},
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/images", nil)
			r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "root"), request.CtxProtocol, "unix"))
			_, err = imgPostURLInfo(context.Background(), s.d.State(), r, req, nil, api.ProjectDefaultName, -1)
			s.Require().NoError(err)

			stored := s.storedImage(fingerprint)
			properties := map[string]string{}
			maps.Copy(properties, stored.Properties)

			s.Require().Equal(c.want, stored.Filename)
			s.Require().True(stored.Public)
			s.Require().Equal(map[string]string{"os": "test", "custom": "value"}, properties)
		})
	}
}
