package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	localtls "github.com/lxc/incus/v7/shared/tls"
)

type issue474Suite struct {
	daemonTestSuite
}

// TestIssue474CopySourceLocation checks that a copy's source is authorized on the object its volume is registered under (issue 474).
func TestIssue474CopySourceLocation(t *testing.T) {
	suite.Run(t, &issue474Suite{})
}

// fake routes OIDC clients to a fresh recording authorizer.
func (s *issue474Suite) fake() *issue465Authorizer {
	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	fake := &issue465Authorizer{Authorizer: allow}
	s.Req.NoError(s.d.authorizer.Configure(map[string]string{"oidc": "issue474"}, map[string]auth.Authorizer{"issue474": fake}, false))
	s.T().Cleanup(func() { _ = s.d.authorizer.Configure(nil, nil, false) })

	return fake
}

// pools creates a dir pool and a shared ceph pool that both hold vol1, plus dst5 on the shared pool, and returns their IDs.
func (s *issue474Suite) pools() (int64, int64) {
	// Loading the ceph driver only looks up these tools and asks rbd for its version.
	binDir := s.T().TempDir()
	for _, name := range []string{"ceph", "rbd"} {
		s.Req.NoError(os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\necho 'ceph version 19.2.0 (0) squid (stable)'\n"), 0o755))
	}

	s.T().Setenv("PATH", binDir)

	ctx := context.Background()
	st := s.d.State()

	dirID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "dirpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Req.NoError(err)

	sharedID, err := dbStoragePoolCreateAndUpdateCache(ctx, st, "shared", "", "ceph", map[string]string{})
	s.Req.NoError(err)

	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		for _, poolID := range []int64{dirID, sharedID} {
			_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "dst5", "", db.StoragePoolVolumeTypeCustom, sharedID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Req.NoError(err)

	return dirID, sharedID
}

// edit returns the recorded key of alice's edit check on vol1 of the given pool and location.
func (s *issue474Suite) edit(pool string, location string) string {
	return "alice|" + auth.ObjectStorageVolume(api.ProjectDefaultName, pool, "custom", "vol1", location).String() + "|" + string(auth.EntitlementCanEdit)
}

// create returns the recorded key of alice's volume creation check in the default project.
func (s *issue474Suite) create() string {
	return "alice|" + auth.ObjectProject(api.ProjectDefaultName).String() + "|" + string(auth.EntitlementCanCreateStorageVolumes)
}

// copyVolume posts a copy and waits for any accepted operation; false means response validation failed or the wait timed out.
func (s *issue474Suite) copyVolume(user string, protocol string, destination string, name string, source api.StorageVolumeSource) (int, string, bool) {
	source.Type = "copy"
	body, err := json.Marshal(api.StorageVolumesPost{Name: name, Type: "custom", Source: source})
	if !s.NoError(err) {
		return 0, "", false
	}

	r := httptest.NewRequest(http.MethodPost, "/1.0/storage-pools/"+destination+"/volumes?project=default", bytes.NewReader(body))
	r.SetPathValue("poolName", destination)
	r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, user), request.CtxProtocol, protocol))

	recorder := httptest.NewRecorder()
	err = storagePoolVolumesPost(s.d, r).Render(recorder)
	if !s.NoError(err) {
		return recorder.Code, recorder.Body.String(), false
	}

	if recorder.Code != http.StatusAccepted {
		return recorder.Code, recorder.Body.String(), true
	}

	// Let the accepted copy end before the next row; its own result doesn't matter here.
	result := api.ResponseRaw{}
	err = json.Unmarshal(recorder.Body.Bytes(), &result)
	if !s.NoError(err) {
		return recorder.Code, recorder.Body.String(), false
	}

	metadata, ok := result.Metadata.(map[string]any)
	if !s.True(ok, recorder.Body.String()) {
		return recorder.Code, recorder.Body.String(), false
	}

	id, ok := metadata["id"].(string)
	if !s.True(ok, recorder.Body.String()) {
		return recorder.Code, recorder.Body.String(), false
	}

	op, err := operations.OperationGetInternal(id)
	if !s.NoError(err) {
		return recorder.Code, recorder.Body.String(), false
	}

	waitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_ = op.Wait(waitCtx)

	return recorder.Code, recorder.Body.String(), waitCtx.Err() == nil
}

// TestStandalone checks the source object of copies on a standalone server, which registers volumes without a location.
func (s *issue474Suite) TestStandalone() {
	fake := s.fake()
	s.pools()

	create := s.create()
	cases := []struct {
		name        string
		destination string
		source      api.StorageVolumeSource
		grants      []string
		status      int
		checks      []string
	}{
		// The CLI sends the server's host name.
		{name: "cli-host-name", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1", Location: "host1"}, grants: []string{s.edit("dirpool", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("dirpool", "")}},
		{name: "shared-other-name", destination: "shared", source: api.StorageVolumeSource{Pool: "shared", Name: "vol1", Location: "member2"}, grants: []string{s.edit("shared", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("shared", "")}},
		{name: "no-location", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1"}, grants: []string{s.edit("dirpool", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("dirpool", "")}},
		{name: "snapshot", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1/snap0", Location: "host1"}, grants: []string{s.edit("dirpool", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("dirpool", "")}},

		// A grant on the object the client named doesn't authorize the registered volume.
		{name: "client-object-only", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1", Location: "host1"}, grants: []string{s.edit("dirpool", "host1")}, status: http.StatusForbidden, checks: []string{create, s.edit("dirpool", "")}},

		// A standalone server doesn't look the source pool up for its location.
		{name: "missing-pool", destination: "dirpool", source: api.StorageVolumeSource{Pool: "missing", Name: "vol1", Location: "host1"}, status: http.StatusForbidden, checks: []string{create, s.edit("missing", "")}},
	}

	stopped := false
	for i, tc := range cases {
		if stopped {
			break
		}

		s.Run(tc.name, func() {
			fake.reset(append([]string{create}, tc.grants...), nil, nil)

			status, body, ended := s.copyVolume("alice", api.AuthenticationMethodOIDC, tc.destination, "copy"+string(rune('a'+i)), tc.source)
			if !ended {
				stopped = true
				s.Fail("Copy response validation or operation wait failed")
				return
			}

			s.Equal(tc.status, status, body)
			s.Equal(tc.checks, fake.recorded())
		})
	}
}

// TestClustered checks the source object of copies in a cluster, where only member-local volumes carry their member.
func (s *issue474Suite) TestClustered() {
	fake := s.fake()
	dirID, sharedID := s.pools()

	ctx := context.Background()
	st := s.d.State()

	var local string
	err := st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		local, err = tx.GetLocalNodeName(ctx)
		if err != nil {
			return err
		}

		// A member without an address is offline, so nothing can be pulled from it.
		_, err = tx.CreateNode("member2", "")

		return err
	})
	s.Req.NoError(err)

	// The shared volume has no member, the member-local one is on this member.
	var remote bool
	var sharedLocation, dirLocation string
	err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		remote, err = tx.IsRemoteStorage(ctx, sharedID)
		if err != nil {
			return err
		}

		vol, err := tx.GetStoragePoolVolume(ctx, sharedID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "vol1", true)
		if err != nil {
			return err
		}

		sharedLocation = vol.Location

		vol, err = tx.GetStoragePoolVolume(ctx, dirID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, "vol1", true)
		if err != nil {
			return err
		}

		dirLocation = vol.Location

		return nil
	})
	s.Req.NoError(err)
	s.Req.True(remote)
	s.Req.Empty(sharedLocation)
	s.Req.Equal(local, dirLocation)

	previousClustered := s.d.serverClustered
	previousName := s.d.serverName
	s.d.serverClustered = true
	s.d.serverName = local
	defer func() {
		s.d.serverClustered = previousClustered
		s.d.serverName = previousName
	}()

	create := s.create()

	// The refresh also needs edit access to the volume it overwrites.
	refreshed := "alice|" + auth.ObjectStorageVolume(api.ProjectDefaultName, "shared", "custom", "dst5", "").String() + "|" + string(auth.EntitlementCanEdit)
	cases := []struct {
		name        string
		destination string
		copyName    string
		source      api.StorageVolumeSource
		grants      []string
		status      int
		checks      []string
	}{
		// The CLI sends the member it is connected to for a shared volume, which has no member.
		{name: "shared-this-member", destination: "dirpool", source: api.StorageVolumeSource{Pool: "shared", Name: "vol1", Location: local}, grants: []string{s.edit("shared", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("shared", "")}},
		{name: "shared-other-member", destination: "dirpool", source: api.StorageVolumeSource{Pool: "shared", Name: "vol1", Location: "member2"}, grants: []string{s.edit("shared", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("shared", "")}},
		{name: "shared-no-location", destination: "shared", source: api.StorageVolumeSource{Pool: "shared", Name: "vol1"}, grants: []string{s.edit("shared", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("shared", "")}},
		{name: "shared-snapshot", destination: "shared", source: api.StorageVolumeSource{Pool: "shared", Name: "vol1/snap0", Location: local}, grants: []string{s.edit("shared", "")}, status: http.StatusAccepted, checks: []string{create, s.edit("shared", "")}},

		// A member-local copy naming no member reads this member's volume.
		{name: "local-no-location", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1"}, grants: []string{s.edit("dirpool", local)}, status: http.StatusAccepted, checks: []string{create, s.edit("dirpool", local)}},
		{name: "local-refresh-into-shared", destination: "shared", copyName: "dst5", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1", Refresh: true}, grants: []string{refreshed, s.edit("dirpool", local)}, status: http.StatusAccepted, checks: []string{create, refreshed, s.edit("dirpool", local)}},
		{name: "local-this-member", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1", Location: local}, grants: []string{s.edit("dirpool", local)}, status: http.StatusAccepted, checks: []string{create, s.edit("dirpool", local)}},

		// The volume of the member the copy names is authorized, not this member's.
		{name: "local-other-member", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1", Location: "member2"}, grants: []string{s.edit("dirpool", local)}, status: http.StatusForbidden, checks: []string{create, s.edit("dirpool", "member2")}},

		// A grant on an object other than the registered one doesn't authorize the copy.
		{name: "shared-member-object-only", destination: "dirpool", source: api.StorageVolumeSource{Pool: "shared", Name: "vol1", Location: local}, grants: []string{s.edit("shared", local)}, status: http.StatusForbidden, checks: []string{create, s.edit("shared", "")}},
		{name: "local-unlocated-object-only", destination: "dirpool", source: api.StorageVolumeSource{Pool: "dirpool", Name: "vol1"}, grants: []string{s.edit("dirpool", "")}, status: http.StatusForbidden, checks: []string{create, s.edit("dirpool", local)}},

		// A source pool that can't be classified is refused before any source check.
		{name: "missing-pool", destination: "dirpool", source: api.StorageVolumeSource{Pool: "missing", Name: "vol1", Location: local}, status: http.StatusNotFound, checks: []string{create}},

		// An omitted source pool is the destination pool.
		{name: "default-pool", destination: "shared", source: api.StorageVolumeSource{Name: "vol1", Location: local}, status: http.StatusForbidden, checks: []string{create, s.edit("shared", "")}},
	}

	stopped := false
	for i, tc := range cases {
		if stopped {
			break
		}

		s.Run(tc.name, func() {
			fake.reset(append([]string{create}, tc.grants...), nil, nil)

			name := tc.copyName
			if name == "" {
				name = "copy" + string(rune('a'+i))
			}

			status, body, ended := s.copyVolume("alice", api.AuthenticationMethodOIDC, tc.destination, name, tc.source)
			if !ended {
				stopped = true
				s.Fail("Copy response validation or operation wait failed")
				return
			}

			s.Equal(tc.status, status, body)
			s.Equal(tc.checks, fake.recorded())
		})
	}

	if stopped {
		return
	}

	// A restricted certificate goes through the TLS authorizer, which doesn't use the location.
	s.Run("tls-restricted", func() {
		certPEM, keyPEM, err := localtls.GenerateMemCert(true, false)
		s.Require().NoError(err)

		cert, err := localtls.KeyPairFromRaw(certPEM, keyPEM)
		s.Require().NoError(err)

		s.d.clientCerts.SetCertificates([]*api.Certificate{{Fingerprint: cert.Fingerprint(), CertificatePut: api.CertificatePut{Name: "restricted", Type: api.CertificateTypeClient, Restricted: true, Projects: []string{api.ProjectDefaultName}, Certificate: string(cert.PublicKey())}}})
		fake.reset(nil, nil, nil)

		status, body, ended := s.copyVolume(cert.Fingerprint(), api.AuthenticationMethodTLS, "shared", "tls1", api.StorageVolumeSource{Pool: "shared", Name: "vol1", Location: local})
		if !s.True(ended, "Copy response validation or operation wait failed") {
			return
		}

		s.Equal(http.StatusAccepted, status, body)
		s.Empty(fake.recorded())
	})
}
