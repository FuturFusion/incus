package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cowsqldb "github.com/cowsql/go-cowsql/cluster/db"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	serverCluster "github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

type imageDownloadIssue365Suite struct {
	daemonTestSuite
}

// TestImageDownloadIssue365 checks cross-project image transfers.
func TestImageDownloadIssue365(t *testing.T) {
	suite.Run(t, &imageDownloadIssue365Suite{})
}

// TestCrossProjectReuse checks nil and stale remote metadata.
func (s *imageDownloadIssue365Suite) TestCrossProjectReuse() {
	require := s.Require()
	st := s.d.State()
	sourceProject := "a"
	targetProject := "b"
	const (
		cacheAlias = "issue365-cached"
		memberName = "issue365-holder"
		timeout    = 5 * time.Second
	)

	architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
	require.NoError(err)
	require.True(st.GlobalConfig.ImagesAutoUpdateIntervalHours() > 0)
	imageDir := filepath.Join(st.OS.VarDir, "images")
	require.NoError(os.MkdirAll(imageDir, 0o700))

	tests := []struct {
		name         string
		secret       string
		prefix       bool
		missingFile  bool
		preferCached bool
		fingerprint  string
		body         []byte
	}{
		{name: "no-server"},
		{name: "server-secret-private", secret: "issue365-secret"},
		{name: "server-secret-refused", secret: "issue365-wrong"},
		{name: "no-server-prefix", prefix: true},
		{name: "holder-missing-file", missingFile: true},
		{name: "prefer-cached", preferCached: true},
	}

	files := map[string][]byte{}
	for i := range tests {
		tests[i].body = []byte("issue365-" + tests[i].name)
		tests[i].fingerprint = fmt.Sprintf("%x", sha256.Sum256(tests[i].body))
		if !tests[i].missingFile {
			files[tests[i].fingerprint] = tests[i].body
		}
	}

	newestBody := []byte("issue365-newest")
	newest := api.Image{
		ImagePut:     api.ImagePut{Public: true},
		Architecture: architecture,
		Fingerprint:  fmt.Sprintf("%x", sha256.Sum256(newestBody)),
		Filename:     "issue365-source.tar",
		Type:         "container",
	}

	files[newest.Fingerprint] = newestBody

	alias := api.ImageAliasesEntry{}
	alias.Name = cacheAlias
	alias.Target = newest.Fingerprint
	alias.Type = "container"

	cert := tlstest.TestingKeyPair(s.T())
	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(cert)
	st.ServerCert = func() *localtls.CertInfo { return cert }

	exports := make(chan string, len(tests))
	stop := make(chan struct{})
	upgrader := websocket.Upgrader{HandshakeTimeout: timeout}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /1.0", func(w http.ResponseWriter, _ *http.Request) {
		_ = response.SyncResponse(true, api.Server{
			ServerUntrusted: api.ServerUntrusted{APIExtensions: version.APIExtensions},
		}).Render(w)
	})
	mux.HandleFunc("GET /1.0/events", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		defer conn.Close()
		<-stop
	})
	mux.HandleFunc("GET /1.0/images/{rest...}", func(w http.ResponseWriter, r *http.Request) {
		rest := r.PathValue("rest")
		if rest == "aliases/"+cacheAlias {
			_ = response.SyncResponse(true, alias).Render(w)
			return
		}

		if rest == newest.Fingerprint {
			_ = response.SyncResponse(true, newest).Render(w)
			return
		}

		fingerprint, isExport := strings.CutSuffix(rest, "/export")
		if r.URL.Query().Get("secret") == "issue365-secret" {
			if !isExport {
				_ = response.SyncResponse(true, api.Image{Architecture: architecture, Fingerprint: fingerprint, Filename: "image.tar", Type: "container"}).Render(w)
				return
			}

			exports <- fingerprint + "?secret"
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Disposition", `attachment; filename="image.tar"`)
			_, _ = w.Write(files[fingerprint])
			return
		}

		if !isExport {
			_ = response.NotFound(fmt.Errorf("unknown image path %q", rest)).Render(w)
			return
		}

		projectName := r.URL.Query().Get("project")
		exports <- fingerprint + "?project=" + projectName
		body, ok := files[fingerprint]
		err := st.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, _, err := tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &projectName})
			return err
		})
		if err != nil || !ok {
			_ = response.NotFound(fmt.Errorf("image %q not found", fingerprint)).Render(w)
			return
		}

		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="image.tar"`)
		_, _ = w.Write(body)
	})

	server := httptest.NewUnstartedServer(mux)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	server.Config.ReadHeaderTimeout = timeout
	server.Config.ReadTimeout = timeout
	server.Config.WriteTimeout = timeout
	server.StartTLS()
	inject := func(_ api.Event, _ events.EventSource) {}
	defer func() {
		serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)
		close(stop)
		server.Close()
	}()

	address := server.Listener.Addr().String()
	var nodeID int64
	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{sourceProject, targetProject} {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
			if err != nil {
				return err
			}

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{
				"features.images":   "true",
				"features.profiles": "false",
			})
			if err != nil {
				return err
			}
		}

		var err error
		nodeID, err = tx.CreateNode(memberName, address)
		return err
	})
	require.NoError(err)

	serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{
		nodeID: {
			ID:      nodeID,
			Name:    memberName,
			Address: address,
			Online:  true,
		},
	}, inject)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	require.NoError(serverCluster.EventListenerWait(ctx, address))

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			expectedFingerprint := tt.fingerprint
			expectedBody := tt.body
			if tt.preferCached {
				expectedFingerprint = newest.Fingerprint
				expectedBody = newestBody
			}

			err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				err := tx.SetNodeHeartbeat(address, time.Now().UTC())
				if err != nil {
					return err
				}

				err = tx.CreateImage(ctx, sourceProject, tt.fingerprint, "image.tar", int64(len(tt.body)), tt.secret == "", tt.preferCached, architecture, time.Now().UTC(), time.Time{}, nil, "container", nil)
				if err != nil {
					return err
				}

				id, _, err := tx.GetImage(ctx, tt.fingerprint, dbCluster.ImageFilter{Project: &sourceProject})
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, "UPDATE images_nodes SET node_id=? WHERE image_id=?", nodeID, id)
				if err != nil {
					return err
				}

				if tt.preferCached {
					err = tx.CreateImageSource(ctx, id, server.URL, "incus", string(cert.PublicKey()), cacheAlias)
					if err != nil {
						return err
					}

					err = tx.CreateImage(ctx, sourceProject, newest.Fingerprint, "issue365-stored.tar", int64(len(newestBody)), true, false, architecture, time.Now().UTC(), time.Time{}, nil, "container", nil)
					if err != nil {
						return err
					}

					newestID, _, err := tx.GetImage(ctx, newest.Fingerprint, dbCluster.ImageFilter{Project: &sourceProject})
					if err != nil {
						return err
					}

					_, err = tx.Tx().ExecContext(ctx, "UPDATE images_nodes SET node_id=? WHERE image_id=?", nodeID, newestID)
					return err
				}

				return nil
			})
			require.NoError(err)

			args := imageDownloadArgs{
				ProjectName:       targetProject,
				Protocol:          "incus",
				Secret:            tt.secret,
				Alias:             tt.fingerprint,
				Type:              "container",
				PreferCached:      tt.preferCached,
				SourceProjectName: sourceProject,
				Budget:            -1,
			}

			if tt.prefix {
				args.Alias = args.Alias[:12]
			}

			if tt.preferCached {
				args.Alias = cacheAlias
			}

			if tt.secret != "" || tt.preferCached {
				args.Server = server.URL
				args.Certificate = string(cert.PublicKey())
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/images?project="+targetProject, nil)
			ctx := context.WithValue(r.Context(), request.CtxUsername, "root")
			ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
			r = r.WithContext(ctx)
			var info *api.Image
			var created bool
			var downloadErr error
			require.NotPanics(func() {
				info, created, downloadErr = imageDownload(ctx, r, st, nil, &args)
			})
			if tt.name == "server-secret-refused" {
				// The secret proves nothing until the source describes the image, so the other project's copy isn't handed out.
				require.Empty(exports)
				require.ErrorContains(downloadErr, "unknown image path")
				return
			}

			require.Len(exports, 1, "%v", downloadErr)
			if tt.secret != "" {
				require.Equal(expectedFingerprint+"?secret", <-exports)
			} else {
				require.Equal(expectedFingerprint+"?project="+targetProject, <-exports)
			}

			if tt.missingFile {
				require.Error(downloadErr)
				require.Contains(downloadErr.Error(), "Failed transferring image")
				return
			}

			require.NoError(downloadErr)
			require.NotNil(info)
			require.True(created)
			require.Equal(expectedFingerprint, info.Fingerprint)
			if tt.secret == "" {
				require.Equal(targetProject, info.Project)
			}

			body, err := os.ReadFile(filepath.Join(imageDir, expectedFingerprint))
			require.NoError(err)
			require.Equal(expectedBody, body)
			var stored *api.Image
			err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, stored, err = tx.GetImage(ctx, expectedFingerprint, dbCluster.ImageFilter{Project: &targetProject})
				return err
			})
			require.NoError(err)
			if tt.preferCached {
				require.Equal("issue365-source.tar", stored.Filename)
			}
		})
	}
}
