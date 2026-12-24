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
	"sync"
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
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

type issue377ImageDownloadSuite struct {
	daemonTestSuite
}

type issue377RetryLogger struct {
	logger.Logger

	mu      sync.Mutex
	retries int
	drop    func() error
	dropErr error
}

// Debug removes the reload fault before its first matching retry.
func (l *issue377RetryLogger) Debug(msg string, args ...logger.Ctx) {
	if msg == "Database error, retrying" {
		for _, fields := range args {
			retryErr, ok := fields["err"].(error)
			if !ok || !strings.Contains(retryErr.Error(), "database is locked issue377") {
				continue
			}

			l.mu.Lock()
			l.retries++
			first := l.retries == 1
			l.mu.Unlock()
			if first {
				dropErr := l.drop()
				l.mu.Lock()
				l.dropErr = dropErr
				l.mu.Unlock()
			}

			break
		}
	}

	l.Logger.Debug(msg, args...)
}

// TestImageDownloadIssue377 checks cross-project image copy failures.
func TestImageDownloadIssue377(t *testing.T) {
	suite.Run(t, &issue377ImageDownloadSuite{})
}

// TestCrossProjectCopyFailures checks transfer cleanup, protocol defaults and retries.
func (s *issue377ImageDownloadSuite) TestCrossProjectCopyFailures() {
	require := s.Require()
	st := s.d.State()
	sourceProject := "a"
	targetProject := "b"
	const (
		cacheAlias = "issue377-cached"
		memberName = "issue377-holder"
		timeout    = 5 * time.Second
	)

	architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
	require.NoError(err)
	require.True(st.GlobalConfig.ImagesAutoUpdateIntervalHours() > 0)
	imageDir := filepath.Join(st.OS.VarDir, "images")
	require.NoError(os.MkdirAll(imageDir, 0o700))

	tests := []struct {
		name         string
		protocol     string
		local        bool
		missingFile  bool
		cancelCopy   bool
		preferCached bool
		retryReload  bool
		fingerprint  string
		body         []byte
	}{
		{name: "transfer-fails", protocol: "incus", missingFile: true},
		{name: "transfer-fails-canceled-context", protocol: "incus", missingFile: true, cancelCopy: true},
		{name: "no-protocol", local: true},
		{name: "prefer-cached-no-protocol", preferCached: true},
		{name: "retry-at-reload", protocol: "incus", local: true, retryReload: true},
	}

	var filesMu sync.Mutex
	files := map[string][]byte{}
	hooks := map[string]func(){}
	for i := range tests {
		tests[i].body = []byte("issue377-" + tests[i].name)
		tests[i].fingerprint = fmt.Sprintf("%x", sha256.Sum256(tests[i].body))
		if !tests[i].missingFile && !tests[i].local {
			files[tests[i].fingerprint] = tests[i].body
		}
	}

	newestBody := []byte("issue377-newest")
	newest := api.Image{
		ImagePut:     api.ImagePut{Public: true},
		Architecture: architecture,
		Fingerprint:  fmt.Sprintf("%x", sha256.Sum256(newestBody)),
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

	exports := make(chan string, len(tests)+1)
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

		defer func() { _ = conn.Close() }()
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
		if !isExport {
			_ = response.NotFound(fmt.Errorf("unknown image path %q", rest)).Render(w)
			return
		}

		projectName := r.URL.Query().Get("project")
		exports <- fingerprint + "?project=" + projectName
		err := st.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, _, err := tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &projectName})
			return err
		})
		if err != nil {
			_ = response.NotFound(fmt.Errorf("image %q not found", fingerprint)).Render(w)
			return
		}

		filesMu.Lock()
		hook := hooks[fingerprint]
		filesMu.Unlock()
		if hook != nil {
			hook()
		}

		filesMu.Lock()
		body, ok := files[fingerprint]
		filesMu.Unlock()
		if !ok {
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
	waitCtx, waitCancel := context.WithTimeout(context.Background(), timeout)
	err = serverCluster.EventListenerWait(waitCtx, address)
	waitCancel()
	require.NoError(err)

	createSource := func(ctx context.Context, tx *db.ClusterTx, projectName string, fingerprint string, body []byte, local bool, autoUpdate bool) error {
		err := tx.CreateImage(ctx, projectName, fingerprint, "image.tar", int64(len(body)), true, autoUpdate, architecture, time.Now().UTC(), time.Time{}, nil, "container", nil)
		if err != nil {
			return err
		}

		id, _, err := tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &projectName})
		if err != nil {
			return err
		}

		if !local {
			_, err = tx.Tx().ExecContext(ctx, "UPDATE images_nodes SET node_id=? WHERE image_id=?", nodeID, id)
			if err != nil {
				return err
			}
		}

		if autoUpdate {
			return tx.CreateImageSource(ctx, id, server.URL, "incus", string(cert.PublicKey()), cacheAlias)
		}

		return nil
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			require := s.Require()
			require.Empty(exports)
			if tt.local {
				require.NoError(os.WriteFile(filepath.Join(imageDir, tt.fingerprint), tt.body, 0o600))
			}

			err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				err := tx.SetNodeHeartbeat(address, time.Now().UTC())
				if err != nil {
					return err
				}

				imageProject := sourceProject
				if tt.preferCached {
					imageProject = targetProject
				}

				err = createSource(ctx, tx, imageProject, tt.fingerprint, tt.body, tt.local, tt.preferCached)
				if err != nil {
					return err
				}

				if tt.preferCached {
					return createSource(ctx, tx, sourceProject, newest.Fingerprint, newestBody, false, false)
				}

				return nil
			})
			require.NoError(err)

			args := imageDownloadArgs{
				ProjectName:       targetProject,
				Protocol:          tt.protocol,
				Alias:             tt.fingerprint,
				Type:              "container",
				PreferCached:      tt.preferCached,
				SourceProjectName: sourceProject,
				Budget:            -1,
			}

			if tt.preferCached {
				args.Server = server.URL
				args.Certificate = string(cert.PublicKey())
				args.Alias = cacheAlias
			}

			r := httptest.NewRequest(http.MethodPost, "/1.0/images?project="+targetProject, nil)
			ctx := context.WithValue(r.Context(), request.CtxUsername, "root")
			ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			r = r.WithContext(ctx)
			if tt.cancelCopy {
				filesMu.Lock()
				hooks[tt.fingerprint] = cancel
				filesMu.Unlock()
				defer func() {
					filesMu.Lock()
					delete(hooks, tt.fingerprint)
					filesMu.Unlock()
				}()
			}

			var retryLog *issue377RetryLogger
			if tt.retryReload {
				statement := fmt.Sprintf(`
CREATE TRIGGER issue377_reload_failure
AFTER INSERT ON images
WHEN NEW.fingerprint = '%s'
	AND NEW.project_id = (SELECT id FROM projects WHERE name = '%s')
BEGIN
	UPDATE images SET architecture = 'database is locked issue377' WHERE id = NEW.id;
END`, tt.fingerprint, targetProject)
				_, err = st.DB.Cluster.ExecContext(context.Background(), statement)
				require.NoError(err)

				retryLog = &issue377RetryLogger{
					Logger: logger.Log,
					drop: func() error {
						_, err := st.DB.Cluster.ExecContext(context.Background(), "DROP TRIGGER issue377_reload_failure")
						return err
					},
				}

				logger.Log = retryLog
				defer func() {
					logger.Log = retryLog.Logger
					_, err := st.DB.Cluster.ExecContext(context.Background(), "DROP TRIGGER IF EXISTS issue377_reload_failure")
					require.NoError(err)
				}()
			}

			var info *api.Image
			var created bool
			var downloadErr error
			require.NotPanics(func() {
				info, created, downloadErr = imageDownload(ctx, r, st, nil, &args)
			})
			// A cached image of the project is used as it is.
			require.Equal(downloadErr == nil && !tt.preferCached, created)
			require.Equal(tt.protocol, args.Protocol)
			if tt.local {
				require.Empty(exports)
			} else {
				require.Len(exports, 1, "%v", downloadErr)
				require.Equal(tt.fingerprint+"?project="+targetProject, <-exports)
			}

			if tt.retryReload {
				retryLog.mu.Lock()
				retries, dropErr := retryLog.retries, retryLog.dropErr
				retryLog.mu.Unlock()
				require.Equal(1, retries)
				require.NoError(dropErr)
			}

			if tt.missingFile {
				require.Error(downloadErr)
				require.Contains(downloadErr.Error(), "Failed transferring image")
				require.Nil(info)
				if tt.cancelCopy {
					require.Equal(context.Canceled, ctx.Err())
				}

				var targetErr error
				var sourceInfo *api.Image
				var location string
				err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					_, _, targetErr = tx.GetImage(ctx, tt.fingerprint, dbCluster.ImageFilter{Project: &targetProject})
					_, sourceInfo, err = tx.GetImage(ctx, tt.fingerprint, dbCluster.ImageFilter{Project: &sourceProject})
					if err != nil {
						return err
					}

					location, err = tx.LocateImage(ctx, tt.fingerprint)
					return err
				})
				require.NoError(err)
				require.True(api.StatusErrorCheck(targetErr, http.StatusNotFound), "%v", targetErr)
				require.NotNil(sourceInfo)
				require.Equal(tt.fingerprint, sourceInfo.Fingerprint)
				require.Equal(sourceProject, sourceInfo.Project)
				require.Equal(address, location)
				_, err = os.Stat(filepath.Join(imageDir, tt.fingerprint))
				require.ErrorIs(err, os.ErrNotExist)
				if tt.cancelCopy {
					return
				}

				filesMu.Lock()
				files[tt.fingerprint] = tt.body
				filesMu.Unlock()
				require.NotPanics(func() {
					info, created, downloadErr = imageDownload(ctx, r, st, nil, &args)
				})
				require.Equal(downloadErr == nil, created)
				require.Len(exports, 1, "%v", downloadErr)
				require.Equal(tt.fingerprint+"?project="+targetProject, <-exports)
			}

			require.NoError(downloadErr)
			require.NotNil(info)
			require.Equal(tt.fingerprint, info.Fingerprint)
			require.Equal(targetProject, info.Project)
			body, err := os.ReadFile(filepath.Join(imageDir, tt.fingerprint))
			require.NoError(err)
			require.Equal(tt.body, body)

			var targetInfo *api.Image
			var storedSource api.ImageSource
			var location string
			err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				id, target, err := tx.GetImage(ctx, tt.fingerprint, dbCluster.ImageFilter{Project: &targetProject})
				if err != nil {
					return err
				}

				targetInfo = target
				_, storedSource, err = tx.GetImageSource(ctx, id)
				if err != nil {
					return err
				}

				location, err = tx.LocateImage(ctx, tt.fingerprint)
				return err
			})
			require.NoError(err)
			require.NotNil(targetInfo)
			require.Equal(tt.fingerprint, targetInfo.Fingerprint)
			require.Equal(targetProject, targetInfo.Project)
			require.Equal(architecture, targetInfo.Architecture)
			require.Equal("incus", storedSource.Protocol)
			require.Empty(location)
		})
	}
}
