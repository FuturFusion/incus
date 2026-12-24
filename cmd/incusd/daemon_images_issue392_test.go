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
	"slices"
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
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

const issue392Alias = "issue392-cached"

type issue392ImageSuite struct {
	daemonTestSuite
}

type issue392Remote struct {
	info api.Image
	body []byte
}

type issue392ImageState struct {
	info     *api.Image
	nodes    []int64
	location string
}

type issue392Fixture struct {
	st           *state.State
	server       *httptest.Server
	cert         *localtls.CertInfo
	architecture string
	imageDir     string
	nodeID       int64
	address      string
	mu           sync.Mutex
	images       map[string]issue392Remote
	alias        api.ImageAliasesEntry
	trace        []string
	exports      []string
	exportHook   func(string, string) error
	handlerErr   error
}

type issue392FaultLogger struct {
	logger.Logger

	mu         sync.Mutex
	inject     func() error
	repair     func() error
	message    string
	marker     string
	injections int
	repairs    int
	faultErr   error
}

// Debug injects or repairs the selected database scan fault.
func (l *issue392FaultLogger) Debug(msg string, args ...logger.Ctx) {
	var action func() error
	l.mu.Lock()
	if msg == "Image already exists in the DB" && l.inject != nil && l.injections == 0 {
		l.injections++
		action = l.inject
	} else if msg == l.message && l.repairs == 0 {
		for _, fields := range args {
			err, ok := fields["err"].(error)
			if ok && strings.Contains(err.Error(), l.marker) {
				l.repairs++
				action = l.repair
				break
			}
		}
	}

	l.mu.Unlock()
	if action != nil {
		err := action()
		if err != nil {
			l.mu.Lock()
			l.faultErr = err
			l.mu.Unlock()
		}
	}

	l.Logger.Debug(msg, args...)
}

// TestImageIssue392 checks image retries, cache scope and possession claims.
func TestImageIssue392(t *testing.T) {
	suite.Run(t, &issue392ImageSuite{})
}

func (s *issue392ImageSuite) newFixture() (*issue392Fixture, func()) {
	require := s.Require()
	st := s.d.State()
	architecture, err := osarch.ArchitectureName(st.OS.Architectures[0])
	require.NoError(err)
	require.True(st.GlobalConfig.ImagesAutoUpdateIntervalHours() > 0)
	f := &issue392Fixture{
		st:           st,
		cert:         tlstest.TestingKeyPair(s.T()),
		architecture: architecture,
		imageDir:     filepath.Join(st.OS.VarDir, "images"),
		images:       map[string]issue392Remote{},
	}

	require.NoError(os.MkdirAll(f.imageDir, 0o700))
	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(f.cert)
	st.ServerCert = func() *localtls.CertInfo { return f.cert }

	stop := make(chan struct{})
	upgrader := websocket.Upgrader{HandshakeTimeout: 10 * time.Second}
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
	mux.HandleFunc("GET /1.0/images/{rest...}", f.serveImage)
	f.server = httptest.NewUnstartedServer(mux)
	f.server.TLS = &tls.Config{Certificates: []tls.Certificate{f.cert.KeyPair()}}
	f.server.Config.ReadHeaderTimeout = 10 * time.Second
	f.server.Config.ReadTimeout = 10 * time.Second
	f.server.Config.WriteTimeout = 10 * time.Second
	f.server.StartTLS()
	f.address = f.server.Listener.Addr().String()
	inject := func(_ api.Event, _ events.EventSource) {}
	cleanup := func() {
		serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{}, inject)
		close(stop)
		f.server.Close()
	}

	ready := false
	defer func() {
		if !ready {
			cleanup()
		}
	}()

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for _, name := range []string{"a", "b", "c"} {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
			if err != nil {
				return err
			}

			images := "true"
			if name == "c" {
				images = "false"
			}

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{
				"features.images":   images,
				"features.profiles": "false",
			})
			if err != nil {
				return err
			}
		}

		var err error
		f.nodeID, err = tx.CreateNode("issue392-holder", f.address)
		if err != nil {
			return err
		}

		return tx.SetNodeHeartbeat(f.address, time.Now().UTC())
	})
	require.NoError(err)
	serverCluster.EventsUpdateListeners(st, map[int64]cowsqldb.HeartbeatMember{
		f.nodeID: {
			ID:      f.nodeID,
			Name:    "issue392-holder",
			Address: f.address,
			Online:  true,
		},
	}, inject)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = serverCluster.EventListenerWait(ctx, f.address)
	cancel()
	require.NoError(err)
	ready = true
	return f, cleanup
}

func (f *issue392Fixture) serveImage(w http.ResponseWriter, r *http.Request) {
	rest := r.PathValue("rest")
	project := r.URL.Query().Get("project")
	fingerprint, isExport := strings.CutSuffix(rest, "/export")
	f.mu.Lock()
	alias := f.alias
	remote, found := f.images[fingerprint]
	hook := f.exportHook
	if isExport {
		f.exports = append(f.exports, fingerprint+"?project="+project)
		f.trace = append(f.trace, "export:"+fingerprint)
	} else if found {
		f.trace = append(f.trace, "info:"+fingerprint)
	}

	f.mu.Unlock()
	if rest == "aliases/"+issue392Alias && alias.Target != "" {
		_ = response.SyncResponse(true, alias).Render(w)
		return
	}

	if !found {
		_ = response.NotFound(fmt.Errorf("image %q not found", fingerprint)).Render(w)
		return
	}

	if !isExport {
		_ = response.SyncResponse(true, remote.info).Render(w)
		return
	}

	var err error
	if hook != nil {
		err = hook(fingerprint, project)
	}

	if err == nil && project != "" {
		err = f.st.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, _, err := tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &project})
			return err
		})
	}

	if err != nil {
		f.mu.Lock()
		f.handlerErr = err
		f.mu.Unlock()
		_ = response.SmartError(err).Render(w)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=\"image.tar\"")
	_, _ = w.Write(remote.body)
}

func (f *issue392Fixture) remote(name string) api.Image {
	body := []byte("issue392-" + name)
	info := api.Image{
		ImagePut: api.ImagePut{
			Public:     true,
			Properties: map[string]string{"original": "value", "override": "old"},
		},
		Fingerprint:  fmt.Sprintf("%x", sha256.Sum256(body)),
		Filename:     "original.tar",
		Size:         int64(len(body)),
		Architecture: f.architecture,
		Type:         "container",
	}

	f.mu.Lock()
	f.images[info.Fingerprint] = issue392Remote{info: info, body: body}
	f.mu.Unlock()
	return info
}

func (f *issue392Fixture) setAlias(info api.Image) {
	entry := api.ImageAliasesEntry{}
	entry.Name = issue392Alias
	entry.Target = info.Fingerprint
	entry.Type = "container"
	f.mu.Lock()
	f.alias = entry
	f.mu.Unlock()
}

func (f *issue392Fixture) setHook(hook func(string, string) error) {
	f.mu.Lock()
	f.exportHook = hook
	f.mu.Unlock()
}

func (f *issue392Fixture) observations() ([]string, []string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.trace...), append([]string(nil), f.exports...), f.handlerErr
}

func (f *issue392Fixture) seed(project string, info api.Image, local bool, cached bool, created time.Time) (int, error) {
	var imageID int
	err := f.st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.CreateImage(ctx, project, info.Fingerprint, info.Filename, info.Size, info.Public, cached, info.Architecture, created, time.Time{}, info.Properties, info.Type, nil)
		if err != nil {
			return err
		}

		imageID, _, err = tx.GetImage(ctx, info.Fingerprint, dbCluster.ImageFilter{Project: &project})
		if err != nil {
			return err
		}

		if !local {
			_, err = tx.Tx().ExecContext(ctx, "UPDATE images_nodes SET node_id=? WHERE image_id=?", f.nodeID, imageID)
			if err != nil {
				return err
			}
		}

		if cached {
			err = tx.SetImageCachedAndLastUseDate(ctx, project, info.Fingerprint, time.Now().UTC())
			if err != nil {
				return err
			}

			return tx.CreateImageSource(ctx, imageID, f.server.URL, "incus", string(f.cert.PublicKey()), issue392Alias)
		}

		return nil
	})
	if err != nil {
		return 0, err
	}

	if local {
		f.mu.Lock()
		body := f.images[info.Fingerprint].body
		f.mu.Unlock()
		err = os.WriteFile(filepath.Join(f.imageDir, info.Fingerprint), body, 0o600)
		if err != nil {
			return 0, err
		}
	}

	return imageID, nil
}

func (f *issue392Fixture) inspect(project string, fingerprint string) (issue392ImageState, error) {
	result := issue392ImageState{}
	err := f.st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		var imageID int
		imageID, result.info, err = tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &project})
		if err != nil {
			return err
		}

		rows, err := tx.Tx().QueryContext(ctx, "SELECT node_id FROM images_nodes WHERE image_id=?", imageID)
		if err != nil {
			return err
		}

		defer func() { _ = rows.Close() }()
		result.nodes = nil
		for rows.Next() {
			var nodeID int64
			err = rows.Scan(&nodeID)
			if err != nil {
				return err
			}

			result.nodes = append(result.nodes, nodeID)
		}

		err = rows.Err()
		if err != nil {
			return err
		}

		err = rows.Close()
		if err != nil {
			return err
		}

		result.location, err = tx.LocateImage(ctx, fingerprint)
		return err
	})
	return result, err
}

func (f *issue392Fixture) cacheArgs(project string) imageDownloadArgs {
	return imageDownloadArgs{
		ProjectName:  project,
		Server:       f.server.URL,
		Protocol:     "incus",
		Certificate:  string(f.cert.PublicKey()),
		Alias:        issue392Alias,
		Type:         "container",
		PreferCached: true,
		SetCached:    true,
		AutoUpdate:   true,
		Budget:       -1,
	}
}

func issue392Request(project string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/1.0/images?project="+project, nil)
	ctx := context.WithValue(r.Context(), request.CtxUsername, "root")
	ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
	return r.WithContext(ctx)
}

func (s *issue392ImageSuite) download(f *issue392Fixture, r *http.Request, args imageDownloadArgs) (*api.Image, bool, error) {
	var info *api.Image
	var created bool
	var err error
	s.Require().NotPanics(func() {
		info, created, err = imageDownload(r.Context(), r, f.st, nil, &args)
	})
	return info, created, err
}

func (s *issue392ImageSuite) assertStored(f *issue392Fixture, project string, fingerprint string, nodes []int64, location string) *api.Image {
	result, err := f.inspect(project, fingerprint)
	s.Require().NoError(err)
	s.Require().ElementsMatch(nodes, result.nodes)
	s.Require().Equal(location, result.location)
	return result.info
}

func (s *issue392ImageSuite) assertMissing(f *issue392Fixture, project string, fingerprint string) {
	_, err := f.inspect(project, fingerprint)
	s.Require().True(api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)
}

func (s *issue392ImageSuite) assertBytes(f *issue392Fixture, fingerprint string) {
	f.mu.Lock()
	expected := f.images[fingerprint].body
	f.mu.Unlock()
	body, err := os.ReadFile(filepath.Join(f.imageDir, fingerprint))
	s.Require().NoError(err)
	s.Require().Equal(expected, body)
}

func (s *issue392ImageSuite) assertFault(fault *issue392FaultLogger, injections int) {
	fault.mu.Lock()
	count, repairs, err := fault.injections, fault.repairs, fault.faultErr
	fault.mu.Unlock()
	s.Require().NoError(err)
	s.Require().Equal(injections, count)
	s.Require().Equal(1, repairs)
}

// TestConflictRetry checks the reload after concurrent image creation.
func (s *issue392ImageSuite) TestConflictRetry() {
	f, cleanup := s.newFixture()
	defer cleanup()
	require := s.Require()
	remote := f.remote("conflict")
	f.setHook(func(fingerprint string, _ string) error {
		if fingerprint != remote.Fingerprint {
			return fmt.Errorf("Unexpected export %q", fingerprint)
		}

		id, err := f.seed("b", remote, false, false, time.Unix(1000, 0))
		if err != nil {
			return err
		}

		_, err = f.st.DB.Cluster.ExecContext(context.Background(), "UPDATE images SET architecture='database is locked issue392' WHERE id=?", id)
		return err
	})
	fault := &issue392FaultLogger{
		Logger:  logger.Log,
		message: "Database error, retrying",
		marker:  "database is locked issue392",
		repair: func() error {
			_, err := f.st.DB.Cluster.ExecContext(context.Background(), "UPDATE images SET architecture=? WHERE fingerprint=? AND project_id=(SELECT id FROM projects WHERE name='b')", f.st.OS.Architectures[0], remote.Fingerprint)
			return err
		},
	}

	logger.Log = fault
	defer func() { logger.Log = fault.Logger }()
	info, created, err := s.download(f, issue392Request("b"), imageDownloadArgs{
		ProjectName: "b",
		Server:      f.server.URL,
		Protocol:    "incus",
		Certificate: string(f.cert.PublicKey()),
		Alias:       remote.Fingerprint,
		Type:        "container",
		Budget:      -1,
	})
	require.NoError(err)
	require.True(created)
	require.Equal(remote.Fingerprint, info.Fingerprint)
	s.assertFault(fault, 0)
	s.assertBytes(f, remote.Fingerprint)
	s.assertStored(f, "b", remote.Fingerprint, []int64{f.nodeID, f.st.DB.Cluster.GetNodeID()}, "")
	_, exports, handlerErr := f.observations()
	require.NoError(handlerErr)
	require.Equal([]string{remote.Fingerprint + "?project="}, exports)
}

func (s *issue392ImageSuite) postRetry(urlSource bool) {
	f, cleanup := s.newFixture()
	defer cleanup()
	require := s.Require()
	name := "remote-post"
	if urlSource {
		name = "url-post"
	}

	remote := f.remote(name)
	remote.Public = false
	id, err := f.seed("b", remote, true, false, time.Unix(1000, 0))
	require.NoError(err)
	req := api.ImagesPost{}
	req.Filename = "issue392-overridden.tar"
	req.Public = true
	req.AutoUpdate = true
	req.Properties = map[string]string{"override": "new", "added": "value"}
	req.Source = &api.ImagesPostSource{Fingerprint: remote.Fingerprint, Type: "image"}
	if urlSource {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Incus-Image-Hash", remote.Fingerprint)
			w.Header().Set("Incus-Image-URL", "http://unused.invalid/image.tar")
		}))
		defer server.Close()
		req.Source = &api.ImagesPostSource{URL: server.URL + "/head", Type: "url"}
	} else {
		err = f.st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: "default", Name: "issue392-profile"})
			return err
		})
		require.NoError(err)
		req.Profiles = []string{"issue392-profile"}
	}

	fault := &issue392FaultLogger{
		Logger:  logger.Log,
		message: "Database error, retrying",
		marker:  "database is locked issue392",
		inject: func() error {
			_, err := f.st.DB.Cluster.ExecContext(context.Background(), "UPDATE images SET architecture='database is locked issue392' WHERE id=?", id)
			return err
		},
		repair: func() error {
			_, err := f.st.DB.Cluster.ExecContext(context.Background(), "UPDATE images SET architecture=? WHERE id=?", f.st.OS.Architectures[0], id)
			return err
		},
	}

	logger.Log = fault
	defer func() { logger.Log = fault.Logger }()
	r := issue392Request("b")
	var info *api.Image
	require.NotPanics(func() {
		if urlSource {
			info, err = imgPostURLInfo(r.Context(), f.st, r, req, nil, "b", -1)
		} else {
			info, err = imgPostRemoteInfo(r.Context(), f.st, r, req, nil, "b", -1)
		}
	})
	require.NoError(err)
	require.Equal(remote.Fingerprint, info.Fingerprint)
	s.assertFault(fault, 1)
	stored := s.assertStored(f, "b", remote.Fingerprint, []int64{f.st.DB.Cluster.GetNodeID()}, "")
	require.Equal(req.Filename, stored.Filename)
	require.Equal(map[string]string{"original": "value", "override": "new", "added": "value"}, stored.Properties)
	require.True(stored.Public)
	require.True(stored.AutoUpdate)
	if !urlSource {
		require.Equal(req.Profiles, stored.Profiles)
	}
}

// TestRemotePostRetry checks remote POST overrides after a failed reload.
func (s *issue392ImageSuite) TestRemotePostRetry() {
	s.postRetry(false)
}

// TestURLPostRetry checks URL POST overrides after a failed reload.
func (s *issue392ImageSuite) TestURLPostRetry() {
	s.postRetry(true)
}

func (s *issue392ImageSuite) foreignCache(restricted bool) {
	f, cleanup := s.newFixture()
	defer cleanup()
	require := s.Require()
	name := "authorized"
	if restricted {
		name = "restricted"
	}

	old := f.remote(name + "-old")
	newest := f.remote(name + "-new")
	f.setAlias(newest)
	old.Public = false
	newest.Public = false
	_, err := f.seed("a", old, true, true, time.Unix(1000, 0))
	require.NoError(err)
	_, err = f.seed("a", newest, true, false, time.Unix(2000, 0))
	require.NoError(err)
	r := issue392Request("b")
	if restricted {
		client := tlstest.TestingAltKeyPair(s.T())
		s.d.clientCerts.SetCertificates([]*api.Certificate{{
			CertificatePut: api.CertificatePut{
				Name:        "issue392-restricted",
				Type:        api.CertificateTypeClient,
				Restricted:  true,
				Projects:    []string{"b"},
				Certificate: string(client.PublicKey()),
			},
			Fingerprint: client.Fingerprint(),
		}})
		ctx := context.WithValue(r.Context(), request.CtxUsername, client.Fingerprint())
		ctx = context.WithValue(ctx, request.CtxProtocol, api.AuthenticationMethodTLS)
		r = r.WithContext(ctx)
	}

	info, created, err := s.download(f, r, f.cacheArgs("b"))
	require.NoError(err)
	require.Equal(newest.Fingerprint, info.Fingerprint)
	require.True(created)
	s.assertStored(f, "b", newest.Fingerprint, []int64{f.st.DB.Cluster.GetNodeID()}, "")
	s.assertMissing(f, "b", old.Fingerprint)
	s.assertBytes(f, newest.Fingerprint)
	_, exports, handlerErr := f.observations()
	require.NoError(handlerErr)
	if restricted {
		require.Equal([]string{newest.Fingerprint + "?project="}, exports)
	} else {
		require.Empty(exports, "Local cross-project reuse must not request any image file")
		require.Equal("b", info.Project)
	}
}

// TestForeignCacheAuthorized checks local reuse without downloading either image.
func (s *issue392ImageSuite) TestForeignCacheAuthorized() {
	s.foreignCache(false)
}

// TestForeignCacheRestricted checks the proof-of-access download of the current image.
func (s *issue392ImageSuite) TestForeignCacheRestricted() {
	s.foreignCache(true)
}

func (s *issue392ImageSuite) seedCaches(f *issue392Fixture, project string, name string) api.Image {
	own := f.remote(name + "-own")
	foreign := f.remote(name + "-foreign")
	newest := f.remote(name + "-new")
	f.setAlias(newest)
	_, err := f.seed(project, own, true, true, time.Unix(1000, 0))
	s.Require().NoError(err)
	_, err = f.seed("a", foreign, true, true, time.Unix(2000, 0))
	s.Require().NoError(err)
	return own
}

// TestOwnCacheDownload checks project scope and the default protocol at cache lookup.
func (s *issue392ImageSuite) TestOwnCacheDownload() {
	f, cleanup := s.newFixture()
	defer cleanup()
	own := s.seedCaches(f, "b", "own-download")
	args := f.cacheArgs("b")
	args.Protocol = ""
	info, created, err := s.download(f, issue392Request("b"), args)
	s.Require().NoError(err)
	s.Require().False(created)
	s.Require().Equal(own.Fingerprint, info.Fingerprint)
	s.Require().Equal("b", info.Project)
	_, exports, handlerErr := f.observations()
	s.Require().NoError(handlerErr)
	s.Require().Empty(exports)
}

// TestOwnCacheSource checks the cache project passed by the instance source lookup.
func (s *issue392ImageSuite) TestOwnCacheSource() {
	f, cleanup := s.newFixture()
	defer cleanup()
	own := s.seedCaches(f, "b", "own-source")
	var info *api.Image
	var ref string
	err := f.st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		info, err = getSourceImageFromInstanceSource(ctx, f.st, tx, "b", api.InstanceSource{
			Type:     "image",
			Server:   f.server.URL,
			Protocol: "incus",
			Alias:    issue392Alias,
		}, &ref, "container")
		return err
	})
	s.Require().NoError(err)
	s.Require().Equal(own.Fingerprint, info.Fingerprint)
	s.Require().Equal("b", info.Project)
	s.Require().Equal(issue392Alias, ref)
}

// TestSharedDefaultCache checks the effective image project when images are shared.
func (s *issue392ImageSuite) TestSharedDefaultCache() {
	f, cleanup := s.newFixture()
	defer cleanup()
	own := s.seedCaches(f, "default", "shared-default")
	info, created, err := s.download(f, issue392Request("c"), f.cacheArgs("c"))
	s.Require().NoError(err)
	s.Require().False(created)
	s.Require().Equal(own.Fingerprint, info.Fingerprint)
	s.Require().Equal("default", info.Project)
	s.assertStored(f, "default", own.Fingerprint, []int64{f.st.DB.Cluster.GetNodeID()}, "")
}

// TestCacheIdentityFallback checks metadata after a failed cached-image lookup.
func (s *issue392ImageSuite) TestCacheIdentityFallback() {
	f, cleanup := s.newFixture()
	defer cleanup()
	require := s.Require()
	cached := f.remote("identity-cached")
	newest := f.remote("identity-new")
	f.setAlias(newest)
	id, err := f.seed("b", cached, false, true, time.Unix(1000, 0))
	require.NoError(err)
	_, err = f.st.DB.Cluster.ExecContext(context.Background(), "UPDATE images SET size='issue392 broken' WHERE id=?", id)
	require.NoError(err)
	fault := &issue392FaultLogger{
		Logger:  logger.Log,
		message: "Database error",
		marker:  "issue392 broken",
		repair: func() error {
			_, err := f.st.DB.Cluster.ExecContext(context.Background(), "UPDATE images SET size=? WHERE id=?", cached.Size, id)
			return err
		},
	}

	logger.Log = fault
	defer func() { logger.Log = fault.Logger }()
	info, created, err := s.download(f, issue392Request("b"), f.cacheArgs("b"))
	require.NoError(err)
	require.True(created)
	require.Equal(cached.Fingerprint, info.Fingerprint)
	s.assertFault(fault, 0)
	s.assertBytes(f, cached.Fingerprint)
	s.assertStored(f, "b", cached.Fingerprint, []int64{f.nodeID, f.st.DB.Cluster.GetNodeID()}, "")
	s.assertMissing(f, "b", newest.Fingerprint)
	_, err = os.Stat(filepath.Join(f.imageDir, newest.Fingerprint))
	require.ErrorIs(err, os.ErrNotExist)
	trace, exports, handlerErr := f.observations()
	require.NoError(handlerErr)
	require.Equal([]string{cached.Fingerprint + "?project="}, exports)
	metadataIndex := slices.Index(trace, "info:"+cached.Fingerprint)
	exportIndex := slices.Index(trace, "export:"+cached.Fingerprint)
	require.NotEqual(-1, metadataIndex)
	require.NotEqual(-1, exportIndex)
	require.True(metadataIndex < exportIndex)
}

func (s *issue392ImageSuite) transferClaim(mode string) {
	f, cleanup := s.newFixture()
	defer cleanup()
	require := s.Require()
	remote := f.remote("transfer-" + mode)
	_, err := f.seed("a", remote, false, false, time.Unix(1000, 0))
	require.NoError(err)
	triggerName := "issue392_" + mode
	createTrigger := func(event string, record string, message string) error {
		statement := fmt.Sprintf("CREATE TRIGGER %s BEFORE %s ON images_nodes WHEN %s.node_id=%d AND %s.image_id IN (SELECT images.id FROM images JOIN projects ON projects.id=images.project_id WHERE projects.name='b' AND images.fingerprint='%s') BEGIN SELECT RAISE(ABORT, '%s'); END", triggerName, event, record, f.st.DB.Cluster.GetNodeID(), record, remote.Fingerprint, message)
		_, err := f.st.DB.Cluster.ExecContext(context.Background(), statement)
		return err
	}

	if mode != "success" {
		defer func() {
			_, err := f.st.DB.Cluster.ExecContext(context.Background(), "DROP TRIGGER IF EXISTS "+triggerName)
			require.NoError(err)
		}()
	}

	var observationMu sync.Mutex
	var during *issue392ImageState
	if mode == "removal" {
		require.NoError(createTrigger("DELETE", "OLD", "issue392 removal"))
	} else {
		f.setHook(func(fingerprint string, project string) error {
			snapshot, err := f.inspect(project, fingerprint)
			if err != nil {
				return err
			}

			observationMu.Lock()
			during = &snapshot
			observationMu.Unlock()
			if mode == "registration" {
				return createTrigger("INSERT", "NEW", "issue392 registration")
			}

			return nil
		})
	}

	info, created, err := s.download(f, issue392Request("b"), imageDownloadArgs{
		ProjectName: "b",
		Alias:       remote.Fingerprint,
		Type:        "container",
		Budget:      -1,
	})
	require.Equal(mode == "success", created)
	_, exports, handlerErr := f.observations()
	require.NoError(handlerErr)
	location := f.address
	if mode == "success" {
		require.NoError(err)
		require.Equal(remote.Fingerprint, info.Fingerprint)
		location = ""
	} else {
		require.Error(err)
		require.Contains(err.Error(), "issue392 "+mode)
		require.Nil(info)
	}

	s.assertStored(f, "a", remote.Fingerprint, []int64{f.nodeID}, location)
	if mode == "removal" {
		require.Empty(exports)
		s.assertMissing(f, "b", remote.Fingerprint)
		_, err = os.Stat(filepath.Join(f.imageDir, remote.Fingerprint))
		require.ErrorIs(err, os.ErrNotExist)
		return
	}

	observationMu.Lock()
	observed := during
	observationMu.Unlock()
	require.NotNil(observed)
	require.Equal("b", observed.info.Project)
	require.Equal(remote.Fingerprint, observed.info.Fingerprint)
	require.Empty(observed.nodes)
	require.Equal(f.address, observed.location)
	require.Equal([]string{remote.Fingerprint + "?project=b"}, exports)
	s.assertBytes(f, remote.Fingerprint)
	var nodes []int64
	if mode == "success" {
		nodes = []int64{f.st.DB.Cluster.GetNodeID()}
	}

	s.assertStored(f, "b", remote.Fingerprint, nodes, location)
}

// TestClaimAfterTransfer checks possession before and after a successful transfer.
func (s *issue392ImageSuite) TestClaimAfterTransfer() {
	s.transferClaim("success")
}

// TestRegistrationFailure checks errors after files have been transferred.
func (s *issue392ImageSuite) TestRegistrationFailure() {
	s.transferClaim("registration")
}

// TestRemovalFailure checks rollback when the provisional claim cannot be removed.
func (s *issue392ImageSuite) TestRemovalFailure() {
	s.transferClaim("removal")
}
