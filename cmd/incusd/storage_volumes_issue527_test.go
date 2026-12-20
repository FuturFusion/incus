package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"os/exec"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/instancewriter"
	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/cluster"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/endpoints"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
	localtls "github.com/lxc/incus/v7/shared/tls"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
	"github.com/lxc/incus/v7/shared/units"
)

const (
	issue527Pool = "issue527pool"
	issue527Size = 4 * 1024 * 1024
	issue527Data = 1024 * 1024
)

// issue527IdmapLast is a valid on-disk idmap of a shifted filesystem volume.
const issue527IdmapLast = `[{"Isuid":true,"Isgid":false,"Hostid":1000000,"Nsid":0,"Maprange":1000000000},{"Isuid":false,"Isgid":true,"Hostid":1000000,"Nsid":0,"Maprange":1000000000}]`

// issue527Suite checks that custom volumes moved between cluster members keep their content type, config and description.
type issue527Suite struct {
	daemonTestSuite
}

// TestIssue527VolumeMoveMetadata runs the issue 527 tests.
func TestIssue527VolumeMoveMetadata(t *testing.T) {
	suite.Run(t, &issue527Suite{})
}

// issue527Proxy stands in for both cluster members, forwarding every request to the daemon's own unix socket.
type issue527Proxy struct {
	server *httptest.Server

	mu        sync.Mutex
	creates   []api.StorageVolumesPost
	suffix    string
	refuse    bool
	userAgent string
}

// newProxy starts a proxy using the cluster certificate.
func (s *issue527Suite) newProxy(cert *localtls.CertInfo) *issue527Proxy {
	p := &issue527Proxy{}
	socket := s.d.State().OS.GetUnixSocket()

	forward := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = "unix"
			pr.Out.Host = "unix"

			query := pr.Out.URL.Query()
			query.Del("target")
			pr.Out.URL.RawQuery = query.Encode()
		},
		Transport: &http.Transport{DialContext: func(ctx context.Context, _ string, _ string) (net.Conn, error) {
			var dialer net.Dialer

			return dialer.DialContext(ctx, "unix", socket)
		}},
	}

	p.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/volumes/custom") {
			req := api.StorageVolumesPost{}
			err := json.NewDecoder(r.Body).Decode(&req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			p.mu.Lock()
			refuse := p.refuse
			userAgent := p.userAgent
			if userAgent != "" {
				// The ordinary-pull control supplies metadata independently of the near-live builder.
				req.ContentType = "block"
				req.StorageVolumePut = api.StorageVolumePut{
					Config:      api.ConfigMap{"size": fmt.Sprintf("%d", issue527Size), "user.issue527": "kept", "dependent": "true"},
					Description: "issue527 near-live",
				}
			}

			p.creates = append(p.creates, req)
			req.Name += p.suffix
			p.mu.Unlock()

			if refuse {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusInternalServerError, Error: "Create refused by the test"})
				return
			}

			body, err := json.Marshal(req)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))

			if userAgent != "" {
				r.Header.Set("User-Agent", userAgent)
			}
		}

		forward.ServeHTTP(w, r)
	}))

	p.server.TLS = &tls.Config{Certificates: []tls.Certificate{cert.KeyPair()}}
	p.server.StartTLS()
	s.T().Cleanup(p.server.Close)

	return p
}

// set configures how the proxy handles the next volume creates.
func (p *issue527Proxy) set(suffix string, refuse bool, userAgent string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.creates = nil
	p.suffix = suffix
	p.refuse = refuse
	p.userAgent = userAgent
}

// requests returns the volume creates the proxy received.
func (p *issue527Proxy) requests() []api.StorageVolumesPost {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]api.StorageVolumesPost(nil), p.creates...)
}

// member returns a cluster member reached through the proxy.
func (p *issue527Proxy) member(name string) db.NodeInfo {
	return db.NodeInfo{Name: name, Address: p.server.Listener.Addr().String(), Heartbeat: time.Now()}
}

// issue527Instance is the instance whose dependent disks the near-live transfer moves.
type issue527Instance struct {
	instance.Instance
}

// Project returns the default project.
func (issue527Instance) Project() api.Project {
	return api.Project{Name: api.ProjectDefaultName}
}

// setup creates the dir pool and returns a state using the test cluster certificate.
func (s *issue527Suite) setup() (*state.State, *localtls.CertInfo) {
	cert := tlstest.TestingKeyPair(s.T())
	ctx := context.Background()
	st := s.d.State()

	_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, issue527Pool, "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.StoragePoolCreated(issue527Pool)
	})
	s.Req.NoError(err)

	for _, dir := range []string{"custom", "custom-snapshots"} {
		s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", issue527Pool, dir), 0o711))
	}

	return s.newState(cert), cert
}

// newState returns a fresh daemon state using the test cluster certificate.
func (s *issue527Suite) newState(cert *localtls.CertInfo) *state.State {
	st := s.d.State()
	st.Endpoints = &endpoints.Endpoints{}
	st.Endpoints.NetworkUpdateCert(cert)
	st.ServerCert = func() *localtls.CertInfo { return cert }

	return st
}

// realStorage runs f with the real storage drivers.
func (s *issue527Suite) realStorage(f func()) {
	mockMode := s.d.os.MockMode
	archiveWrapper := archive.RunWrapper
	rsyncWrapper := rsync.RunWrapper
	s.d.os.MockMode = false
	archive.RunWrapper = nil
	rsync.RunWrapper = nil

	defer func() {
		s.d.os.MockMode = mockMode
		archive.RunWrapper = archiveWrapper
		rsync.RunWrapper = rsyncWrapper
	}()

	f()
}

// createVolume creates a custom volume on the dir pool, filling a block or ISO volume with data.
func (s *issue527Suite) createVolume(name string, contentType storageDrivers.ContentType, config map[string]string, description string, data []byte) {
	pool, err := storagePools.LoadByName(s.d.State(), issue527Pool)
	s.Require().NoError(err)

	if contentType == storageDrivers.ContentTypeISO {
		s.Require().NoError(pool.CreateCustomVolumeFromISO(api.ProjectDefaultName, name, bytes.NewReader(data), int64(len(data)), nil))
		return
	}

	s.Require().NoError(pool.CreateCustomVolume(api.ProjectDefaultName, name, description, config, contentType, nil))

	if contentType == storageDrivers.ContentTypeBlock {
		s.writeBlock(name, data)
	}
}

// writeBlock writes data at the start of a block volume.
func (s *issue527Suite) writeBlock(name string, data []byte) {
	f, err := os.OpenFile(issue527DiskPath(name, storageDrivers.ContentTypeBlock), os.O_WRONLY, 0)
	s.Require().NoError(err)

	_, err = f.Write(data)
	s.Require().NoError(err)
	s.Require().NoError(f.Close())
}

// issue527DiskPath returns the file of a block or ISO volume on the dir pool.
func issue527DiskPath(name string, contentType storageDrivers.ContentType) string {
	volName := "default_" + name
	if contentType == storageDrivers.ContentTypeISO {
		volName += ".iso"
	}

	return internalUtil.VarPath("storage-pools", issue527Pool, "custom", volName, "root.img")
}

// issue527Pattern returns size bytes of a pattern.
func issue527Pattern(size int, value byte) []byte {
	return bytes.Repeat([]byte{value}, size)
}

// issue582ISO returns an ISO image ending in zeroes whose size isn't a multiple of the 8KiB volume files are rounded to.
func issue582ISO() []byte {
	return append(issue527Pattern(927744, 0xcd), make([]byte, 300*1024)...)
}

// issue582Export is a raw export of a volume kept in memory.
type issue582Export struct {
	bytes.Buffer
}

// Close does nothing.
func (*issue582Export) Close() error {
	return nil
}

// record returns the volume's record on the dir pool, or nil if it doesn't exist.
func (s *issue527Suite) record(name string) *db.StorageVolume {
	var vol *db.StorageVolume

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, issue527Pool)
		if err != nil {
			return err
		}

		vol, err = tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, name, true)

		return err
	})
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		return nil
	}

	s.Require().NoError(err)

	return vol
}

// foreignRecord records a volume of the same name on another cluster member.
func (s *issue527Suite) foreignRecord(name string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		nodeID, err := tx.CreateNode("issue527-other", "192.0.2.27:8443")
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, issue527Pool)
		if err != nil {
			return err
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = ? WHERE id = ?", nodeID, volID)

		return err
	})
	s.Require().NoError(err)
}

// requireSize checks that a config's size is the given number of bytes.
func (s *issue527Suite) requireSize(config map[string]string, size int64) {
	value, err := units.ParseByteSizeString(config["size"])
	s.Require().NoError(err)
	s.Require().Equal(size, value)
}

// issue527NewOps returns the volume copy operations that aren't in before.
func issue527NewOps(before map[string]*operations.Operation) []*operations.Operation {
	ops := []*operations.Operation{}
	for id, op := range operations.Clone() {
		_, ok := before[id]
		if ok || op.Type() != operationtype.VolumeCopy {
			continue
		}

		ops = append(ops, op)
	}

	return ops
}

// waitOps waits for operations with a bound and returns the first error.
func (s *issue527Suite) waitOps(ops []*operations.Operation) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var firstErr error
	for _, op := range ops {
		err := op.Wait(ctx)
		s.Require().NotErrorIs(err, context.DeadlineExceeded)

		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

// waitSource cancels and waits for the source operation a refused create named.
func (s *issue527Suite) waitSource(req api.StorageVolumesPost) {
	op, err := operations.OperationGetInternal(path.Base(req.Source.Operation))
	if err != nil {
		return
	}

	_, _ = op.Cancel()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	_ = op.Wait(ctx)
	s.Require().NoError(ctx.Err())
}

// TestMemberMove checks that the API member move creates the volume with its own content type, config and description.
func (s *issue527Suite) TestMemberMove() {
	st, cert := s.setup()
	proxy := s.newProxy(cert)

	blockData := issue527Pattern(issue527Data, 0xab)
	isoData := issue582ISO()

	tests := []struct {
		name        string
		contentType storageDrivers.ContentType
		config      map[string]string
		data        []byte
		refuse      bool
		wantConfig  map[string]string
	}{
		{
			name:        "block",
			contentType: storageDrivers.ContentTypeBlock,
			config:      map[string]string{"size": fmt.Sprintf("%d", issue527Size), "user.issue527": "kept"},
			data:        blockData,
			wantConfig:  map[string]string{"user.issue527": "kept"},
		},
		{
			name:        "iso",
			contentType: storageDrivers.ContentTypeISO,
			data:        isoData,
		},
		{
			name:        "block-dependent",
			contentType: storageDrivers.ContentTypeBlock,
			config:      map[string]string{"size": fmt.Sprintf("%d", issue527Size), "user.issue527": "kept", "dependent": "true"},
			data:        blockData,
			wantConfig:  map[string]string{"user.issue527": "kept"},
		},
		{
			name:        "filesystem-request",
			contentType: storageDrivers.ContentTypeFS,
			config:      map[string]string{"size": "64MiB", "user.issue527": "kept", "security.shifted": "true", "volatile.idmap.last": issue527IdmapLast, "dependent": "true"},
			refuse:      true,
			wantConfig:  map[string]string{"size": "64MiB", "user.issue527": "kept", "security.shifted": "true", "volatile.idmap.last": issue527IdmapLast},
		},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			srcName := "issue527-move-" + tt.name
			dstName := srcName + "-dst"
			description := "issue527 " + tt.name
			if tt.contentType == storageDrivers.ContentTypeISO {
				description = ""
			}

			proxy.set("", tt.refuse, "")

			// Another member's volume of the same name must not get in the way.
			if tt.refuse {
				s.foreignRecord(srcName)
			}

			s.realStorage(func() {
				s.createVolume(srcName, tt.contentType, tt.config, description, tt.data)
				srcRecord := s.record(srcName)
				s.Require().NotNil(srcRecord)

				srcPool, err := storagePools.LoadByName(st, issue527Pool)
				s.Require().NoError(err)

				r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+issue527Pool+"/volumes/custom/"+srcName, nil)
				run, err := storageVolumePostClusteringMigrate(st, r, srcPool, api.ProjectDefaultName, srcName, issue527Pool, "", dstName, proxy.member("m1"), proxy.member("m2"), false)
				s.Require().NoError(err)

				done := make(chan error, 1)
				go func() { done <- run(&operations.Operation{}) }()

				var moveErr error
				select {
				case moveErr = <-done:
				case <-time.After(2 * time.Minute):
					s.Require().FailNow("The move did not finish")
				}

				reqs := proxy.requests()
				s.Require().Len(reqs, 1)
				req := reqs[0]

				// The request describes the volume, standalone.
				s.Equal(srcRecord.ContentType, req.ContentType)
				s.Equal(description, req.Description)
				s.NotContains(req.Config, "dependent")
				for key, value := range tt.wantConfig {
					s.Equal(value, req.Config[key], key)
				}

				if tt.refuse {
					s.Require().ErrorContains(moveErr, "Create refused by the test")
					s.Equal(srcRecord, s.record(srcName), "The refused create must leave the source record unchanged")
					return
				}

				s.Require().NoError(moveErr)
				s.Require().Nil(s.record(srcName))

				dst := s.record(dstName)
				s.Require().NotNil(dst)
				s.Equal(string(tt.contentType), dst.ContentType)
				s.Equal(description, dst.Description)
				s.NotContains(dst.Config, "dependent")
				for key, value := range tt.wantConfig {
					s.Equal(value, dst.Config[key], key)
				}

				if tt.contentType == storageDrivers.ContentTypeBlock {
					s.requireSize(dst.Config, issue527Size)
				}

				got, err := os.ReadFile(issue527DiskPath(dstName, tt.contentType))
				s.Require().NoError(err)
				s.True(bytes.HasPrefix(got, tt.data), "The moved volume lost its data")

				if tt.contentType == storageDrivers.ContentTypeISO {
					s.requireSize(dst.Config, int64(len(tt.data)))

					export := &issue582Export{}
					s.Require().NoError(srcPool.BackupCustomVolume(api.ProjectDefaultName, dstName, instancewriter.NewInstanceRawWriter(export), "backup", false, false, nil))
					s.True(bytes.Equal(tt.data, export.Bytes()), "The export of the moved volume differs from the ISO")
				}
			})
		})
	}
}

// TestISOProjectMove checks that an ISO volume moved to another project within its pool keeps its data.
func (s *issue527Suite) TestISOProjectMove() {
	st, _ := s.setup()

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	defer client.Disconnect()

	err = st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "issue582"})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": "true"})
	})
	s.Req.NoError(err)

	data := issue582ISO()

	s.realStorage(func() {
		// On block backed pools the mount path of an ISO volume is empty, so rsync has nothing to copy.
		rsync.RunWrapper = func(cmd *exec.Cmd, source string, destination string) (func(), error) {
			*cmd = *exec.Command("true")

			return func() {}, nil
		}

		s.createVolume("iso", storageDrivers.ContentTypeISO, nil, "", data)

		op, _, err := client.RawOperation(http.MethodPost, "/storage-pools/"+issue527Pool+"/volumes/custom/iso", api.StorageVolumePost{Name: "iso", Pool: issue527Pool, Project: "issue582"}, "")
		s.Req.NoError(err)
		s.Req.NoError(op.Wait())
		s.Nil(s.record("iso"))

		got, err := os.ReadFile(internalUtil.VarPath("storage-pools", issue527Pool, "custom", "issue582_iso.iso", "root.img"))
		s.Req.NoError(err)
		s.True(bytes.HasPrefix(got, data), "The moved volume lost its data")
	})
}

// nearLiveTransfer returns a near-live transfer of one dependent disk through the proxy.
func (s *issue527Suite) nearLiveTransfer(st *state.State, cert *localtls.CertInfo, proxy *issue527Proxy, volName string) dependentDiskTransfer {
	client, err := cluster.Connect(proxy.server.Listener.Addr().String(), cert, cert, nil, true)
	s.Require().NoError(err)

	srcMember := proxy.member("m1")

	return dependentDiskTransfer{
		s:                  st,
		inst:               issue527Instance{},
		target:             client.UseProject(api.ProjectDefaultName),
		sourceMemberInfo:   &srcMember,
		op:                 &operations.Operation{},
		devs:               []deviceConfig.DeviceNamed{{Name: "data", Config: deviceConfig.Device{"type": "disk", "pool": issue527Pool, "source": volName, "path": "/mnt", "dependent": "true"}}},
		createdOnTarget:    map[string]bool{},
		storageProjectName: api.ProjectDefaultName,
	}
}

// TestNearLiveTransfer checks that the near-live transfer creates the target volume with its own properties, dependent.
func (s *issue527Suite) TestNearLiveTransfer() {
	st, cert := s.setup()
	proxy := s.newProxy(cert)

	size := fmt.Sprintf("%d", issue527Size)

	tests := []struct {
		name      string
		config    map[string]string
		userAgent string
		want      string
	}{
		{name: "member", config: map[string]string{"size": size, "user.issue527": "kept", "dependent": "true"}, want: "true"},
		{name: "lost-flag", config: map[string]string{"size": size, "user.issue527": "kept", "snapshots.schedule": "@daily", "snapshots.expiry": "1w", "snapshots.expiry.manual": "2w", "snapshots.pattern": "issue527-%d"}, want: "true"},
		{name: "other-client", config: map[string]string{"size": size, "user.issue527": "kept", "dependent": "true"}, userAgent: "issue527-client"},
	}

	for _, tt := range tests {
		s.Run(tt.name, func() {
			volName := "issue527-nearlive-" + tt.name
			dstName := volName + "-dst"

			s.realStorage(func() {
				s.createVolume(volName, storageDrivers.ContentTypeBlock, tt.config, "issue527 near-live", issue527Pattern(issue527Data, 0xab))
				srcRecord := s.record(volName)
				s.Require().NotNil(srcRecord)
				transfer := s.nearLiveTransfer(st, cert, proxy, volName)

				for _, refresh := range []bool{false, true} {
					data := issue527Pattern(issue527Data, 0xab)
					if refresh {
						data = issue527Pattern(issue527Data, 0xef)
						s.writeBlock(volName, data)
					}

					proxy.set("-dst", false, tt.userAgent)
					before := operations.Clone()

					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
					err := transfer.transfer(ctx, "", refresh)
					cancel()
					s.Require().NoError(err)
					s.Require().NoError(s.waitOps(issue527NewOps(before)))

					reqs := proxy.requests()
					s.Require().Len(reqs, 1)
					s.Equal("block", reqs[0].ContentType)
					s.Equal("issue527 near-live", reqs[0].Description)
					s.Equal("true", reqs[0].Config["dependent"])
					s.Equal("kept", reqs[0].Config["user.issue527"])

					dst := s.record(dstName)
					s.Require().NotNil(dst)
					s.Equal("block", dst.ContentType)
					s.Equal("issue527 near-live", dst.Description)
					s.Equal("kept", dst.Config["user.issue527"])
					s.Equal(tt.want, dst.Config["dependent"])
					s.requireSize(dst.Config, issue527Size)

					// A dependent volume follows its instance's snapshots.
					for _, config := range []api.ConfigMap{reqs[0].Config, dst.Config} {
						for key := range config {
							s.False(strings.HasPrefix(key, "snapshots."), "Unexpected snapshot setting %q", key)
						}
					}

					s.Equal(srcRecord, s.record(volName), "The transfer must leave the source record unchanged")

					got, err := os.ReadFile(issue527DiskPath(dstName, storageDrivers.ContentTypeBlock))
					s.Require().NoError(err)
					s.True(bytes.HasPrefix(got, data), "The target volume doesn't hold the transferred data")
				}
			})
		})
	}
}

// TestNearLiveTransferRequest checks the filesystem volume request of each near-live round, also when the volume lost its dependent flag.
func (s *issue527Suite) TestNearLiveTransferRequest() {
	st, cert := s.setup()
	proxy := s.newProxy(cert)

	volName := "issue527-nearlive-fs"
	config := map[string]string{"size": "64MiB", "user.issue527": "kept", "security.shifted": "true", "volatile.idmap.last": issue527IdmapLast}

	// Another member's volume of the same name must not get in the way.
	s.foreignRecord(volName)

	s.realStorage(func() {
		s.createVolume(volName, storageDrivers.ContentTypeFS, config, "issue527 filesystem", nil)
	})

	for _, refresh := range []bool{false, true} {
		s.Run(fmt.Sprintf("refresh-%v", refresh), func() {
			// The refused create leaves the source operation waiting for connections until this context ends.
			rowState := s.newState(cert)
			shutdownCtx, cancelShutdown := context.WithCancel(st.ShutdownCtx)
			rowState.ShutdownCtx = shutdownCtx
			defer cancelShutdown()

			proxy.set("-dst", true, "")
			transfer := s.nearLiveTransfer(rowState, cert, proxy, volName)

			var err error
			s.realStorage(func() {
				err = transfer.transfer(context.Background(), "", refresh)
			})

			s.Require().ErrorContains(err, "Create refused by the test")

			reqs := proxy.requests()
			s.Require().Len(reqs, 1)
			cancelShutdown()
			s.waitSource(reqs[0])

			req := reqs[0]
			s.Equal(refresh, req.Source.Refresh)
			s.Equal("filesystem", req.ContentType)
			s.Equal("issue527 filesystem", req.Description)
			s.Equal("true", req.Config["dependent"])
			for key, value := range config {
				s.Equal(value, req.Config[key], key)
			}

			// The source volume is left as it was.
			src := s.record(volName)
			s.Require().NotNil(src)
			s.NotContains(src.Config, "dependent")
		})
	}
}

// issue527PushSource is a fake migration source pushing a block volume to a sink.
type issue527PushSource struct {
	ctrl *websocket.Conn
	fs   *websocket.Conn
}

// push sends data as a block volume and ends the transfer like a source does.
func (src *issue527PushSource) push(data []byte) error {
	zero := uint32(0)
	size := int64(issue527Size)

	// A sink that stops answering fails the test instead of blocking it.
	deadline := time.Now().Add(time.Minute)
	_ = src.ctrl.SetReadDeadline(deadline)
	_ = src.fs.SetWriteDeadline(deadline)

	err := migration.ProtoSend(src.ctrl, &migration.MigrationHeader{Fs: migration.MigrationFSType_BLOCK_AND_RSYNC.Enum(), IndexHeaderVersion: &zero, VolumeSize: &size})
	if err != nil {
		return err
	}

	resp := migration.MigrationHeader{}
	err = migration.ProtoRecv(src.ctrl, &resp)
	if err != nil {
		return err
	}

	err = src.fs.WriteMessage(websocket.BinaryMessage, data)
	if err != nil {
		return err
	}

	err = src.fs.WriteMessage(websocket.TextMessage, []byte{})
	if err != nil {
		return err
	}

	ack := migration.MigrationControl{}
	err = migration.ProtoRecv(src.ctrl, &ack)
	if err != nil {
		return err
	}

	if !ack.GetSuccess() {
		return fmt.Errorf("Sink failed: %s", ack.GetMessage())
	}

	_ = src.ctrl.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	_ = src.ctrl.Close()
	_ = src.fs.Close()

	return nil
}

// TestOtherCreatesStayStandalone checks that a push migration or a copy sent by a cluster member doesn't keep the dependent flag.
func (s *issue527Suite) TestOtherCreatesStayStandalone() {
	st, _ := s.setup()

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), &incus.ConnectionArgs{UserAgent: clusterRequest.UserAgentNotifier})
	s.Req.NoError(err)

	config := map[string]string{"size": fmt.Sprintf("%d", issue527Size), "user.issue527": "kept", "dependent": "true"}
	data := issue527Pattern(issue527Data, 0xab)

	s.Run("push", func() {
		s.realStorage(func() {
			req := api.StorageVolumesPost{
				StorageVolumePut: api.StorageVolumePut{Config: config},
				Name:             "issue527-push",
				Type:             "custom",
				ContentType:      "block",
				Source:           api.StorageVolumeSource{Type: "migration", Mode: "push"},
			}

			op, _, err := client.RawOperation(http.MethodPost, "/storage-pools/"+issue527Pool+"/volumes/custom", req, "")
			s.Require().NoError(err)

			secrets := op.Get().Metadata
			ctrlSecret, ok := secrets[api.SecretNameControl].(string)
			s.Require().True(ok)

			fsSecret, ok := secrets[api.SecretNameFilesystem].(string)
			s.Require().True(ok)

			src := &issue527PushSource{}
			src.ctrl, err = client.GetOperationWebsocket(op.Get().ID, ctrlSecret)
			s.Require().NoError(err)

			defer func() { _ = src.ctrl.Close() }()

			src.fs, err = client.GetOperationWebsocket(op.Get().ID, fsSecret)
			s.Require().NoError(err)

			defer func() { _ = src.fs.Close() }()

			s.Require().NoError(src.push(data))

			sinkOp, err := operations.OperationGetInternal(op.Get().ID)
			s.Require().NoError(err)
			s.Require().NoError(s.waitOps([]*operations.Operation{sinkOp}))

			dst := s.record("issue527-push")
			s.Require().NotNil(dst)
			s.Equal("kept", dst.Config["user.issue527"])
			s.NotContains(dst.Config, "dependent")
		})
	})

	s.Run("copy", func() {
		s.realStorage(func() {
			s.createVolume("issue527-copy-src", storageDrivers.ContentTypeBlock, config, "", data)

			req := api.StorageVolumesPost{
				StorageVolumePut: api.StorageVolumePut{Config: config},
				Name:             "issue527-copy",
				Type:             "custom",
				ContentType:      "block",
				Source:           api.StorageVolumeSource{Type: "copy", Name: "issue527-copy-src", Pool: issue527Pool},
			}

			op, _, err := client.RawOperation(http.MethodPost, "/storage-pools/"+issue527Pool+"/volumes/custom", req, "")
			s.Require().NoError(err)

			copyOp, err := operations.OperationGetInternal(op.Get().ID)
			s.Require().NoError(err)
			s.Require().NoError(s.waitOps([]*operations.Operation{copyOp}))

			dst := s.record("issue527-copy")
			s.Require().NotNil(dst)
			s.Equal("kept", dst.Config["user.issue527"])
			s.NotContains(dst.Config, "dependent")
			s.Equal("true", s.record("issue527-copy-src").Config["dependent"])
		})
	})
}
