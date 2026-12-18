package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type issue312ImageExportSuite struct {
	daemonTestSuite
}

// TestImageExportPushIssue312 checks filenames and resolved fingerprints in push exports.
func TestImageExportPushIssue312(t *testing.T) {
	suite.Run(t, &issue312ImageExportSuite{})
}

// TestPush checks the image identity sent by the export endpoint.
func (s *issue312ImageExportSuite) TestPush() {
	st := s.d.State()
	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	defer client.Disconnect()

	s.Require().NoError(os.MkdirAll(internalUtil.VarPath("images"), 0o700))

	type upload struct {
		header http.Header
		body   []byte
	}

	const operationID = "00000000-0000-0000-0000-000000000312"
	createdMetadata, err := json.Marshal(api.Operation{ID: operationID, Status: api.Running.String(), StatusCode: api.Running})
	s.Require().NoError(err)
	doneMetadata, err := json.Marshal(api.Operation{ID: operationID, Status: api.Success.String(), StatusCode: api.Success})
	s.Require().NoError(err)

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	cases := []struct {
		name      string
		imageType string
		split     bool
		prefix    bool
		filename  string
	}{
		{name: "unified-full", imageType: "container", filename: "source-unified.tar.xz"},
		{name: "split-container-full", imageType: "container", split: true, filename: "source-container.tar.xz"},
		{name: "split-vm-prefix", imageType: "virtual-machine", split: true, prefix: true, filename: "source-vm.img"},
		{name: "unified-empty-prefix", imageType: "container", prefix: true},
		{name: "split-empty-full", imageType: "container", split: true},
	}

	for _, c := range cases {
		s.Run(c.name, func() {
			meta := []byte("unified:" + c.name + "\n")
			var rootfs []byte
			if c.split {
				meta = []byte("metadata:" + c.name + "\n")
				rootfs = []byte("rootfs:" + c.name + "\n")
			}

			fingerprint := fmt.Sprintf("%x", sha256.Sum256(append(meta, rootfs...)))
			s.Require().NoError(os.WriteFile(internalUtil.VarPath("images", fingerprint), meta, 0o600))
			if c.split {
				s.Require().NoError(os.WriteFile(internalUtil.VarPath("images", fingerprint+".rootfs"), rootfs, 0o600))
			}

			err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.CreateImage(ctx, api.ProjectDefaultName, fingerprint, c.filename, int64(len(meta)+len(rootfs)), false, false, "x86_64", time.Unix(1700000000, 0), time.Time{}, nil, c.imageType, nil)
			})
			s.Require().NoError(err)

			uploads := make(chan upload, 1)
			mux := http.NewServeMux()
			mux.HandleFunc("POST /1.0/images", func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}

				uploads <- upload{header: r.Header.Clone(), body: body}
				reply(w, http.StatusAccepted, api.Response{
					Type:       api.AsyncResponse,
					Status:     api.OperationCreated.String(),
					StatusCode: int(api.OperationCreated),
					Operation:  "/1.0/operations/" + operationID,
					Metadata:   createdMetadata,
				})
			})

			mux.HandleFunc("GET /1.0/operations/"+operationID+"/wait", func(w http.ResponseWriter, _ *http.Request) {
				reply(w, http.StatusOK, api.Response{
					Type:       api.SyncResponse,
					Status:     api.Success.String(),
					StatusCode: int(api.Success),
					Metadata:   doneMetadata,
				})
			})

			server := httptest.NewTLSServer(mux)
			defer server.Close()
			certificate := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))

			identifier := fingerprint
			if c.prefix {
				identifier = fingerprint[:12]
			}

			op, err := client.ExportImage(identifier, api.ImageExportPost{
				Target:      server.URL,
				Certificate: certificate,
				Secret:      "push-secret",
			})
			s.Require().NoError(err)
			s.Require().NoError(op.Wait())

			got := <-uploads
			s.Require().Equal(fingerprint, got.header.Get("X-Incus-fingerprint"))
			if !c.split {
				if c.filename == "" {
					s.Require().Empty(got.header.Values("X-Incus-filename"))
				} else {
					s.Require().Equal(c.filename, got.header.Get("X-Incus-filename"))
				}

				return
			}

			_, params, err := mime.ParseMediaType(got.header.Get("Content-Type"))
			s.Require().NoError(err)
			reader := multipart.NewReader(bytes.NewReader(got.body), params["boundary"])
			part, err := reader.NextPart()
			s.Require().NoError(err)
			s.Require().Equal("metadata", part.FormName())
			s.Require().Equal(c.filename, part.FileName())

			part, err = reader.NextPart()
			s.Require().NoError(err)
			rootfsName := "rootfs"
			if c.imageType == "virtual-machine" {
				rootfsName = "rootfs.img"
			}

			s.Require().Equal(rootfsName, part.FormName())
			s.Require().Equal(c.filename, part.FileName())

			_, err = reader.NextPart()
			s.Require().Equal(io.EOF, err)
		})
	}
}
