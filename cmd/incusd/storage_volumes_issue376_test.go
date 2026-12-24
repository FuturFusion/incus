package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.yaml.in/yaml/v4"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

// issue376Recorder allows every check and records the checked objects and the volumes registered with it.
type issue376Recorder struct {
	auth.Authorizer

	mu         sync.Mutex
	checked    []string
	registered []string
}

// add appends an entry to one of the recorder's lists.
func (r *issue376Recorder) add(list *[]string, entry string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	*list = append(*list, entry)
}

// lists returns copies of the checked and registered entries.
func (r *issue376Recorder) lists() ([]string, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string{}, r.checked...), append([]string{}, r.registered...)
}

// CheckPermission records the object and entitlement and allows them.
func (r *issue376Recorder) CheckPermission(_ context.Context, _ *http.Request, object auth.Object, entitlement auth.Entitlement) error {
	r.add(&r.checked, object.String()+"|"+string(entitlement))
	return nil
}

// GetPermissionChecker records every object it is asked about and allows it.
func (r *issue376Recorder) GetPermissionChecker(_ context.Context, _ *http.Request, entitlement auth.Entitlement, _ auth.ObjectType) (auth.PermissionChecker, error) {
	return func(object auth.Object) bool {
		r.add(&r.checked, object.String()+"|"+string(entitlement))
		return true
	}, nil
}

// AddStoragePoolVolume records the registered volume object.
func (r *issue376Recorder) AddStoragePoolVolume(_ context.Context, projectName string, poolName string, volType string, volName string, location string) error {
	r.add(&r.registered, "add "+auth.ObjectStorageVolume(projectName, poolName, volType, volName, location).String())
	return nil
}

// DeleteStoragePoolVolume records the removed volume object.
func (r *issue376Recorder) DeleteStoragePoolVolume(_ context.Context, projectName string, poolName string, volType string, volName string, location string) error {
	r.add(&r.registered, "delete "+auth.ObjectStorageVolume(projectName, poolName, volType, volName, location).String())
	return nil
}

// RenameStoragePoolVolume records the old and new volume objects.
func (r *issue376Recorder) RenameStoragePoolVolume(_ context.Context, projectName string, poolName string, volType string, oldName string, newName string, location string) error {
	r.add(&r.registered, "rename "+auth.ObjectStorageVolume(projectName, poolName, volType, oldName, location).String()+" "+auth.ObjectStorageVolume(projectName, poolName, volType, newName, location).String())
	return nil
}

type issue376Suite struct {
	daemonTestSuite
}

// TestIssue376Identity checks that storage volumes and buckets are registered and checked with one identity.
func TestIssue376Identity(t *testing.T) {
	suite.Run(t, &issue376Suite{})
}

// setup routes unix requests to a recorder, optionally in cluster mode, and creates the dir pool "dirpool".
func (s *issue376Suite) setup(clustered bool) *issue376Recorder {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	rec := &issue376Recorder{Authorizer: allow}
	s.Req.NoError(s.d.authorizer.Configure(map[string]string{"unix": "issue376"}, map[string]auth.Authorizer{"issue376": rec}, false))
	s.T().Cleanup(func() { _ = s.d.authorizer.Configure(nil, nil, false) })

	s.d.serverClustered = clustered
	s.T().Cleanup(func() { s.d.serverClustered = false })

	ctx := context.Background()
	st := s.d.State()
	_, err = dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.StoragePoolCreated("dirpool")
	})
	s.Req.NoError(err)

	for _, dir := range []string{"containers", "containers-snapshots", "custom", "custom-snapshots"} {
		s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", "dirpool", dir), 0o711))
	}

	return rec
}

// realStorage runs f with the real storage drivers.
func (s *issue376Suite) realStorage(f func()) {
	mockMode := s.d.os.MockMode
	runWrapper := archive.RunWrapper
	s.d.os.MockMode = false
	archive.RunWrapper = nil
	defer func() {
		s.d.os.MockMode = mockMode
		archive.RunWrapper = runWrapper
	}()

	f()
}

// importContainer imports an uncompressed backup of a container on the dir pool and returns the instance.
func (s *issue376Suite) importContainer(name string) instance.Instance {
	arch, err := osarch.ArchitectureGetLocal()
	s.Req.NoError(err)

	conf := backupConfig.Config{
		Container: &api.Instance{
			InstancePut: api.InstancePut{
				Architecture: arch,
				Config:       map[string]string{},
				Devices:      map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "dirpool"}},
				Profiles:     []string{"default"},
			},
			ExpandedConfig: map[string]string{"user.backup": "true"},
			Name:           name,
			Type:           string(api.InstanceTypeContainer),
		},
		Pool:   &api.StoragePool{Name: "dirpool", Driver: "dir"},
		Volume: &api.StorageVolume{Name: name, Type: "container"},
	}

	optimized := false
	index := backup.Info{Name: name, Backend: "dir", Pool: "dirpool", OptimizedStorage: &optimized, OptimizedHeader: &optimized, Type: backup.TypeContainer, Config: &conf}

	indexYaml, err := yaml.Dump(&index, yaml.WithV2Defaults())
	s.Req.NoError(err)

	confYaml, err := yaml.Dump(&conf, yaml.WithV2Defaults())
	s.Req.NoError(err)

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, dir := range []string{"backup/", "backup/container/", "backup/container/rootfs/"} {
		s.Req.NoError(tw.WriteHeader(&tar.Header{Name: dir, Typeflag: tar.TypeDir, Mode: 0o755, ModTime: time.Now()}))
	}

	for _, file := range []struct {
		name string
		data []byte
	}{{"backup/index.yaml", indexYaml}, {"backup/container/backup.yaml", confYaml}} {
		s.Req.NoError(tw.WriteHeader(&tar.Header{Name: file.name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(file.data)), ModTime: time.Now()}))
		_, err := tw.Write(file.data)
		s.Req.NoError(err)
	}

	s.Req.NoError(tw.Close())

	req := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
	req = req.WithContext(context.WithValue(context.WithValue(req.Context(), request.CtxUsername, "root"), request.CtxProtocol, "unix"))

	s.realStorage(func() {
		resp := createFromBackup(s.d.State(), req, api.ProjectDefaultName, bytes.NewReader(buf.Bytes()), "", "", "", "")
		s.Req.Equal(http.StatusAccepted, resp.Code())

		op, err := operations.OperationGetInternal(resp.String())
		s.Req.NoError(err)
		s.Req.NoError(resp.Render(httptest.NewRecorder()))

		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		s.Req.NoError(op.Wait(ctx))
	})

	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Req.NoError(err)

	return inst
}

// unixRequest returns a request of the recorder's unix client with the given path values.
func (s *issue376Suite) unixRequest(method string, url string, pathValues map[string]string) *http.Request {
	req := httptest.NewRequest(method, url, nil)
	for key, value := range pathValues {
		req.SetPathValue(key, value)
	}

	ctx := context.WithValue(req.Context(), request.CtxProtocol, "unix")
	ctx = context.WithValue(ctx, request.CtxUsername, "issue376")

	return req.WithContext(ctx)
}

// routeCheck returns the object the single-volume route checks for a GET of the volume.
func (s *issue376Suite) routeCheck(rec *issue376Recorder, poolName string, volType string, volName string) string {
	req := s.unixRequest(http.MethodGet, "/1.0/storage-pools/"+poolName+"/volumes/"+volType+"/"+volName, map[string]string{"poolName": poolName, "type": volType, "volumeName": volName})

	before, _ := rec.lists()
	resp := allowPermission(auth.ObjectTypeStorageVolume, auth.EntitlementCanView, "poolName", "type", "volumeName", "location")(s.d, req)
	s.Req.Equal(response.EmptySyncResponse, resp)

	checked, _ := rec.lists()
	s.Req.Len(checked, len(before)+1)

	return checked[len(before)]
}

// TestRootVolumeRegistration checks that a member-local root volume is registered, renamed and deleted with the object the API checks.
func (s *issue376Suite) TestRootVolumeRegistration() {
	rec := s.setup(true)
	member := s.d.State().ServerName

	c1 := s.importContainer("c1")
	c3 := s.importContainer("c3")

	object := func(name string) string {
		return auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "container", name, member).String()
	}

	s.Equal(object("c1")+"|can_view", s.routeCheck(rec, "dirpool", "container", "c1"))

	s.realStorage(func() {
		// The pool must be loaded with the real drivers, MockMode gives the mock backend.
		pool, err := storagePools.LoadByName(s.d.State(), "dirpool")
		s.Req.NoError(err)

		s.Req.NoError(pool.RenameInstance(c1, "c2", nil))
		s.Req.NoError(pool.DeleteInstance(c3, nil))
	})

	_, registered := rec.lists()
	s.Equal([]string{"add " + object("c1"), "add " + object("c3"), "rename " + object("c1") + " " + object("c2"), "delete " + object("c3")}, registered)
}

// TestRootVolumeRegistrationStandalone checks that a standalone server keeps registering root volumes without a member.
func (s *issue376Suite) TestRootVolumeRegistrationStandalone() {
	rec := s.setup(false)

	s.importContainer("c1")

	object := auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "container", "c1", "").String()
	s.Equal(object+"|can_view", s.routeCheck(rec, "dirpool", "container", "c1"))

	_, registered := rec.lists()
	s.Equal([]string{"add " + object}, registered)
}

// TestCustomVolumeRename checks that a renamed custom volume is registered under its new name, not its storage name.
func (s *issue376Suite) TestCustomVolumeRename() {
	rec := s.setup(true)
	member := s.d.State().ServerName

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})
		if err != nil {
			return err
		}

		return dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": "true"})
	})
	s.Req.NoError(err)

	s.realStorage(func() {
		pool, err := storagePools.LoadByName(s.d.State(), "dirpool")
		s.Req.NoError(err)

		for _, projectName := range []string{api.ProjectDefaultName, "p1"} {
			s.Req.NoError(pool.CreateCustomVolume(projectName, "vol1", "", nil, storageDrivers.ContentTypeFS, nil))
			s.Req.NoError(pool.RenameCustomVolume(projectName, "vol1", "vol2", nil))
		}
	})

	_, registered := rec.lists()
	for _, projectName := range []string{api.ProjectDefaultName, "p1"} {
		oldObject := auth.ObjectStorageVolume(projectName, "dirpool", "custom", "vol1", member).String()
		newObject := auth.ObjectStorageVolume(projectName, "dirpool", "custom", "vol2", member).String()
		s.Contains(registered, "rename "+oldObject+" "+newObject)
	}
}

// TestBucketProjects checks that the bucket list and the bucket's key disclosure are checked on the bucket's own project.
func (s *issue376Suite) TestBucketProjects() {
	rec := s.setup(true)
	member := s.d.State().ServerName

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p1"})
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
		if err != nil {
			return err
		}

		bucketID, err := tx.CreateStoragePoolBucket(ctx, poolID, api.ProjectDefaultName, true, api.StorageBucketsPost{Name: "bk"})
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolBucketKey(ctx, bucketID, api.StorageBucketKeysPost{Name: "admin", StorageBucketKeyPut: api.StorageBucketKeyPut{Role: "admin", AccessKey: "issue376-access", SecretKey: "issue376-secret"}})

		return err
	})
	s.Req.NoError(err)

	// Both responses list the bucket with its keys, which only callers allowed to edit it get.
	render := func(resp response.Response) {
		recorder := httptest.NewRecorder()
		s.Req.NoError(resp.Render(recorder))
		s.Req.Equal(http.StatusOK, recorder.Code, recorder.Body.String())

		var result api.Response
		s.Req.NoError(json.NewDecoder(recorder.Body).Decode(&result))
		s.Req.Contains(string(result.Metadata), `"name":"bk"`)
		s.Req.Contains(string(result.Metadata), "issue376-access")
		s.Req.Contains(string(result.Metadata), "issue376-secret")
	}

	s.realStorage(func() {
		render(storagePoolBucketsGet(s.d, s.unixRequest(http.MethodGet, "/1.0/storage-pools/dirpool/buckets?project=p1&recursion=2", map[string]string{"poolName": "dirpool"})))
		render(storagePoolBucketGet(s.d, s.unixRequest(http.MethodGet, "/1.0/storage-pools/dirpool/buckets/bk?project=p1&recursion=1", map[string]string{"poolName": "dirpool", "bucketName": "bk"})))
	})

	object := auth.ObjectStorageBucket(api.ProjectDefaultName, "dirpool", "bk", member).String()
	checked, _ := rec.lists()
	s.Equal([]string{object + "|can_view", object + "|can_edit", object + "|can_edit"}, checked)
}

// TestInventoryObjects checks the storage volume objects of the OpenFGA resource inventory.
func (s *issue376Suite) TestInventoryObjects() {
	s.setup(false)
	ctx := context.Background()

	err := s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
		if err != nil {
			return err
		}

		for _, volume := range []struct {
			name    string
			volType int
		}{{"c1", db.StoragePoolVolumeTypeContainer}, {"v1", db.StoragePoolVolumeTypeVM}, {"vol1", db.StoragePoolVolumeTypeCustom}, {"img1", db.StoragePoolVolumeTypeImage}, {"shared", db.StoragePoolVolumeTypeCustom}} {
			id, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volume.name, "", volume.volType, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}

			// A volume without a member, as on a remote pool.
			if volume.name == "shared" {
				_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", id)
				if err != nil {
					return err
				}
			}
		}

		return nil
	})
	s.Req.NoError(err)

	member := s.d.State().ServerName
	expected := func(clustered bool) []auth.Object {
		location := ""
		if clustered {
			location = member
		}

		return []auth.Object{
			auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "container", "c1", location),
			auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "virtual-machine", "v1", location),
			auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "custom", "vol1", location),
			auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "image", "img1", location),
			auth.ObjectStorageVolume(api.ProjectDefaultName, "dirpool", "custom", "shared", ""),
		}
	}

	for _, clustered := range []bool{true, false} {
		var objects []auth.Object
		err := s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			var err error

			objects, err = storageVolumeAuthorizationObjects(ctx, tx, clustered)

			return err
		})
		s.Req.NoError(err)
		s.ElementsMatch(expected(clustered), objects, "clustered=%v", clustered)
	}
}

// issue376Driver is a storage driver reporting whether it is remote.
type issue376Driver struct {
	storageDrivers.Driver

	remote bool
}

// Info returns the driver information with the remote flag.
func (d *issue376Driver) Info() storageDrivers.Info {
	return storageDrivers.Info{Name: "issue376", Remote: d.remote}
}

// issue376Pool is a storage pool with an issue376Driver.
type issue376Pool struct {
	storagePools.Pool

	driver *issue376Driver
}

// Driver returns the pool's driver.
func (p *issue376Pool) Driver() storageDrivers.Driver {
	return p.driver
}

// TestIssue376AuthorizationLocation checks that only member-local pools in a cluster name a member.
func TestIssue376AuthorizationLocation(t *testing.T) {
	for _, row := range []struct {
		clustered bool
		remote    bool
		want      string
	}{
		{clustered: true, remote: false, want: "member1"},
		{clustered: true, remote: true, want: ""},
		{clustered: false, remote: false, want: ""},
		{clustered: false, remote: true, want: ""},
	} {
		s := &state.State{ServerClustered: row.clustered, ServerName: "member1"}
		pool := &issue376Pool{driver: &issue376Driver{remote: row.remote}}
		got := storagePools.AuthorizationLocation(s, pool)
		if got != row.want {
			t.Errorf("clustered=%v remote=%v: got %q, want %q", row.clustered, row.remote, got, row.want)
		}
	}
}
