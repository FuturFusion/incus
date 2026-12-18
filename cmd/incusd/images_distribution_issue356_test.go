package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

type issue356DistributionSuite struct {
	daemonTestSuite
}

// TestImageDistributionIssue356 checks the project of image distribution and the budget of member replicas.
func TestImageDistributionIssue356(t *testing.T) {
	suite.Run(t, &issue356DistributionSuite{})
}

type issue356Request struct {
	method string
	path   string
	query  url.Values
}

// A fake cluster member records image uploads and deletions.
func (s *issue356DistributionSuite) holder(name string) (int64, string, chan issue356Request, func()) {
	const operationID = "00000000-0000-0000-0000-000000000356"
	created, err := json.Marshal(api.Operation{ID: operationID, Status: api.Running.String(), StatusCode: api.Running})
	s.Require().NoError(err)
	done, err := json.Marshal(api.Operation{ID: operationID, Status: api.Success.String(), StatusCode: api.Success})
	s.Require().NoError(err)

	reply := func(w http.ResponseWriter, code int, resp api.Response) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(resp)
	}

	requests := make(chan issue356Request, 16)
	accept := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests <- issue356Request{method: r.Method, path: r.URL.Path, query: r.URL.Query()}
		reply(w, http.StatusAccepted, api.Response{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/" + operationID, Metadata: created})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /1.0/images", accept)
	mux.HandleFunc("DELETE /1.0/images/{fingerprint}", accept)
	mux.HandleFunc("GET /1.0/operations/{id}/wait", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, api.Response{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: done})
	})

	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}}
	server.Config.ReadHeaderTimeout = 5 * time.Second
	server.Config.ReadTimeout = 10 * time.Second
	server.Config.WriteTimeout = 10 * time.Second
	server.StartTLS()
	ready := false
	defer func() {
		if !ready {
			server.Close()
		}
	}()

	address := server.Listener.Addr().String()
	var id int64
	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		id, err = tx.CreateNode(name, address)
		if err != nil {
			return err
		}

		return tx.SetNodeHeartbeat(address, time.Now())
	})
	s.Require().NoError(err)

	ready = true
	return id, address, requests, server.Close
}

// Return the requests recorded so far.
func (s *issue356DistributionSuite) drain(requests chan issue356Request) []issue356Request {
	var got []issue356Request
	for {
		select {
		case r := <-requests:
			got = append(got, r)
		default:
			return got
		}
	}
}

// A fake image server resolves aliases to the supplied unified images.
func (s *issue356DistributionSuite) imageSource(images map[string][]byte) (*httptest.Server, string) {
	sync := func(w http.ResponseWriter, metadata any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: metadata})
	}

	// One handler routes by path, as a mux cannot hold both the alias and the export pattern.
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rest, _ := strings.CutPrefix(r.URL.Path, "/1.0/images/")
		for alias, data := range images {
			fingerprint := fmt.Sprintf("%x", sha256.Sum256(data))
			switch rest {
			case "aliases/" + alias:
				sync(w, api.ImageAliasesEntry{Name: alias, Type: "container", ImageAliasesEntryPut: api.ImageAliasesEntryPut{Target: fingerprint}})
				return
			case fingerprint:
				sync(w, api.Image{Fingerprint: fingerprint, Filename: alias + ".tar.xz", Size: int64(len(data)), Type: "container", Project: "upstream", ImagePut: api.ImagePut{AutoUpdate: true, Public: true}})
				return
			case fingerprint + "/export":
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("Content-Disposition", "attachment; filename="+alias+".tar.xz")
				_, _ = w.Write(data)
				return
			}
		}

		http.NotFound(w, r)
	}))
	server.Config.ReadHeaderTimeout = 5 * time.Second
	server.Config.ReadTimeout = 10 * time.Second
	server.Config.WriteTimeout = 10 * time.Second
	server.StartTLS()

	return server, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
}

// TestRefresh checks that a refresh distributes the new image and prunes the old one in the image's own project.
func (s *issue356DistributionSuite) TestRefresh() {
	st := s.d.State()
	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	defer client.Disconnect()
	httpClient, err := client.GetHTTPClient()
	s.Require().NoError(err)
	httpClient.Timeout = 40 * time.Second

	s.Require().NoError(os.MkdirAll(internalUtil.VarPath("images"), 0o700))

	cases := []struct {
		name       string
		config     map[string]string
		prefix     bool
		referenced bool
		want       string
	}{
		{name: "own-images", want: "own-images"},
		{name: "inherited-images", config: map[string]string{"features.images": "false"}, want: api.ProjectDefaultName},
		{name: "prefix", prefix: true, want: "prefix"},
		{name: "prefix-referenced", prefix: true, referenced: true, want: "prefix-referenced"},
	}

	images := map[string][]byte{}
	for _, c := range cases {
		images[c.name] = []byte("issue 356 image " + c.name + "\n")
	}

	source, certificate := s.imageSource(images)
	defer source.Close()

	member2, address2, requests2, close2 := s.holder("member2")
	defer close2()
	member3, address3, requests3, close3 := s.holder("member3")
	defer close3()

	for _, c := range cases {
		s.Run(c.name, func() {
			require := s.Require()
			require.NoError(client.CreateProject(api.ProjectsPost{Name: c.name, ProjectPut: api.ProjectPut{Config: c.config}}))
			if c.referenced {
				require.NoError(client.CreateProject(api.ProjectsPost{Name: c.name + "-other"}))
			}

			fpOld := fmt.Sprintf("%x", sha256.Sum256([]byte("issue 356 old image "+c.name)))
			project := c.name
			err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				for _, address := range []string{address2, address3} {
					err := tx.SetNodeHeartbeat(address, time.Now())
					if err != nil {
						return err
					}
				}

				err := tx.CreateImage(ctx, project, fpOld, "old.tar.xz", 10, false, true, "x86_64", time.Unix(1700000000, 0), time.Time{}, nil, "container", nil)
				if err != nil {
					return err
				}

				id, _, err := tx.GetImage(ctx, fpOld, dbCluster.ImageFilter{Project: &project})
				if err != nil {
					return err
				}

				err = tx.CreateImageSource(ctx, id, source.URL, "incus", certificate, c.name)
				if err != nil {
					return err
				}

				// The old image is held by the two fake members only.
				_, err = tx.Tx().ExecContext(ctx, "DELETE FROM images_nodes WHERE image_id = ?", id)
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, "INSERT INTO images_nodes(image_id, node_id) VALUES(?, ?), (?, ?)", id, member2, id, member3)
				if err != nil {
					return err
				}

				if c.referenced {
					return tx.CreateImage(ctx, c.name+"-other", fpOld, "old.tar.xz", 10, false, false, "x86_64", time.Unix(1700000000, 0), time.Time{}, nil, "container", nil)
				}

				return nil
			})
			require.NoError(err)

			oldFiles := []string{internalUtil.VarPath("images", fpOld), internalUtil.VarPath("images", fpOld+".rootfs")}
			for _, path := range oldFiles {
				require.NoError(os.WriteFile(path, []byte("old"), 0o600))
			}

			identifier := fpOld
			if c.prefix {
				identifier = fpOld[:12]
			}

			projectClient := client.UseProject(c.name)
			op, err := projectClient.RefreshImage(identifier)
			require.NoError(err)
			waited, _, err := projectClient.GetOperationWait(op.Get().ID, 30)
			require.NoError(err)
			require.NotNil(waited)
			require.Equal(api.Success, waited.StatusCode, waited.Err)
			refreshed, ok := waited.Metadata["refreshed"].(bool)
			require.True(ok && refreshed)

			for _, member := range []struct {
				name     string
				requests chan issue356Request
			}{{name: "member2", requests: requests2}, {name: "member3", requests: requests3}} {
				want := []issue356Request{{method: http.MethodPost, path: "/1.0/images", query: url.Values{"project": {c.want}, "target": {member.name}}}}
				if !c.referenced {
					want = append(want, issue356Request{method: http.MethodDelete, path: "/1.0/images/" + fpOld, query: url.Values{"project": {c.want}, "target": {member.name}}})
				}

				s.Equal(want, s.drain(member.requests), member.name)
			}

			for _, path := range oldFiles {
				_, err := os.Stat(path)
				if c.referenced {
					s.NoError(err, path)
				} else {
					s.ErrorIs(err, os.ErrNotExist, path)
				}
			}

			if c.referenced {
				other := c.name + "-other"
				err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					_, _, err := tx.GetImage(ctx, fpOld, dbCluster.ImageFilter{Project: &other})
					return err
				})
				s.NoError(err)
			}
		})
	}
}

// Return an uncompressed image metadata tarball.
func (s *issue356DistributionSuite) metaTar() []byte {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	content := []byte("architecture: x86_64\ncreation_date: 1700000000\n")
	s.Require().NoError(tw.WriteHeader(&tar.Header{Name: "metadata.yaml", Mode: 0o644, Size: int64(len(content))}))
	_, err := tw.Write(content)
	s.Require().NoError(err)
	s.Require().NoError(tw.Close())
	return buf.Bytes()
}

// TestReplicaBudget checks that only an image replica sent by a cluster member skips the project's image budget.
func (s *issue356DistributionSuite) TestReplicaBudget() {
	st := s.d.State()
	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	defer client.Disconnect()
	httpClient, err := client.GetHTTPClient()
	s.Require().NoError(err)
	httpClient.Timeout = 40 * time.Second

	s.Require().NoError(client.CreateProject(api.ProjectsPost{Name: "p1", ProjectPut: api.ProjectPut{Config: map[string]string{"limits.disk": "1KiB"}}}))
	meta := s.metaTar()

	cases := []struct {
		name      string
		protocol  string
		notifier  bool
		forwarded bool
		accepted  bool
	}{
		{name: "member-replica", protocol: "cluster", notifier: true, accepted: true},
		{name: "unix-notifier", protocol: "unix", notifier: true},
		{name: "forwarded-user", protocol: "cluster", notifier: true, forwarded: true},
		{name: "member-without-notifier", protocol: "cluster"},
	}

	for i, c := range cases {
		s.Run(c.name, func() {
			require := s.Require()
			rootfs := bytes.Repeat([]byte{byte('a' + i)}, 65536)
			fingerprint := fmt.Sprintf("%x", sha256.Sum256(append(append([]byte{}, meta...), rootfs...)))
			err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				err := tx.CreateImage(ctx, "p1", fingerprint, "orig.tar.xz", int64(len(meta)+len(rootfs)), false, true, "x86_64", time.Unix(1700000000, 0), time.Time{}, nil, "container", nil)
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, "DELETE FROM images_nodes WHERE image_id = (SELECT id FROM images WHERE fingerprint = ?)", fingerprint)
				return err
			})
			require.NoError(err)

			var body bytes.Buffer
			mw := multipart.NewWriter(&body)
			part, err := mw.CreateFormFile("metadata", fingerprint)
			require.NoError(err)
			_, err = part.Write(meta)
			require.NoError(err)
			part, err = mw.CreateFormFile("rootfs", fingerprint+".rootfs")
			require.NoError(err)
			_, err = part.Write(rootfs)
			require.NoError(err)
			require.NoError(mw.Close())

			req := httptest.NewRequest(http.MethodPost, "/1.0/images?project=p1", &body)
			req.RemoteAddr = "@"
			req.Header.Set("Content-Type", mw.FormDataContentType())
			if c.notifier {
				req.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
			}

			if c.forwarded {
				req.Header.Set(request.HeaderForwardedUsername, "alice")
			}

			ctx := context.WithValue(req.Context(), request.CtxUsername, "member")
			ctx = context.WithValue(ctx, request.CtxProtocol, c.protocol)
			req = req.WithContext(ctx)

			resp := imagesPost(s.d, req)
			op, opErr := operations.OperationGetInternal(resp.String())
			rec := httptest.NewRecorder()
			require.NoError(resp.Render(rec))
			if c.accepted {
				require.NoError(opErr, rec.Body.String())
				waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				require.NoError(op.Wait(waitCtx))
				s.Equal(api.Success, op.Status())
			} else {
				s.Equal(http.StatusInternalServerError, rec.Code)
				s.Contains(rec.Body.String(), "exceeding quota of 1024")
			}

			var records int
			var links int
			err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				err := tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM images WHERE fingerprint = ?", fingerprint).Scan(&records)
				if err != nil {
					return err
				}

				return tx.Tx().QueryRowContext(ctx, "SELECT count(*) FROM images_nodes JOIN images ON images.id = images_nodes.image_id JOIN projects ON projects.id = images.project_id WHERE images.fingerprint = ? AND projects.name = 'p1' AND images_nodes.node_id = ?", fingerprint, st.DB.Cluster.GetNodeID()).Scan(&links)
			})
			require.NoError(err)
			s.Equal(1, records)
			if c.accepted {
				s.Equal(1, links)
			} else {
				s.Equal(0, links)
			}
		})
	}
}
