package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/tls/tlstest"
)

type issue473AuthorizationSuite struct {
	daemonTestSuite
}

func TestAuthorizationIssue473(t *testing.T) {
	suite.Run(t, &issue473AuthorizationSuite{})
}

func issue473Projects(t *testing.T, d *Daemon) map[string]map[string]string {
	t.Helper()
	configs := map[string]map[string]string{}
	for _, name := range []string{"own", "inherit", "shr", "lim", "blk"} {
		config := map[string]string{}
		for _, feature := range []string{"features.images", "features.profiles", "features.storage.volumes", "features.storage.buckets", "features.networks", "features.networks.zones"} {
			config[feature] = "true"
			if name == "inherit" {
				config[feature] = "false"
			}
		}

		configs[name] = config
	}

	for _, name := range []string{"shr", "lim", "blk"} {
		configs[name]["restricted"] = "true"
		configs[name]["restricted.networks.access"] = "br-shared"
	}

	configs["lim"]["features.networks"] = "false"
	configs["lim"]["restricted.networks.access"] = "br-allowed"
	configs["blk"]["restricted.devices.nic"] = "block"
	err := d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		for name, config := range configs {
			id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: name})
			if err != nil {
				return err
			}

			err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, config)
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)
	return configs
}

func issue473TLSRequest(t *testing.T, d *Daemon, method string, target string, body io.Reader, projects []string, restricted bool) *http.Request {
	t.Helper()
	key := tlstest.TestingAltKeyPair(t)
	d.clientCerts.SetCertificates([]*api.Certificate{{
		Fingerprint: key.Fingerprint(),
		CertificatePut: api.CertificatePut{
			Name:        "issue473",
			Type:        api.CertificateTypeClient,
			Restricted:  restricted,
			Projects:    projects,
			Certificate: string(key.PublicKey()),
		},
	}})
	r := httptest.NewRequest(method, target, body)
	ctx := context.WithValue(r.Context(), request.CtxUsername, key.Fingerprint())
	ctx = context.WithValue(ctx, request.CtxProtocol, api.AuthenticationMethodTLS)
	return r.WithContext(ctx)
}

func (s *issue473AuthorizationSuite) TestDefaultObjectMatrix() {
	issue473Projects(s.T(), s.d)
	objects := []struct {
		name   string
		object auth.Object
	}{
		{"image", auth.ObjectImage("default", "image473")},
		{"profile", auth.ObjectProfile("default", "default")},
		{"custom", auth.ObjectStorageVolume("default", "pool", "custom", "vol", "")},
		{"image-volume", auth.ObjectStorageVolume("default", "pool", "image", "vol", "")},
		{"container", auth.ObjectStorageVolume("default", "pool", "container", "vol", "")},
		{"vm", auth.ObjectStorageVolume("default", "pool", "virtual-machine", "vol", "")},
		{"bucket", auth.ObjectStorageBucket("default", "pool", "bucket", "")},
		{"shared", auth.ObjectNetwork("default", "br-shared")},
		{"allowed", auth.ObjectNetwork("default", "br-allowed")},
		{"hidden", auth.ObjectNetwork("default", "br-hidden")},
		{"zone", auth.ObjectNetworkZone("default", "example.test")},
	}

	inherited := []string{"image", "profile", "custom", "image-volume", "bucket", "shared", "allowed", "hidden", "zone"}
	all := append(slices.Clone(inherited), "container", "vm")
	cases := []struct {
		name       string
		projects   []string
		project    string
		restricted bool
		allowed    []string
	}{
		{"own", []string{"own"}, "own", true, []string{"image-volume"}},
		{"inherited", []string{"inherit"}, "inherit", true, inherited},
		{"multi", []string{"own", "inherit"}, "own", true, inherited},
		{"shared", []string{"shr"}, "shr", true, []string{"image-volume", "shared"}},
		{"blocked", []string{"blk"}, "blk", true, []string{"image-volume"}},
		{"limited", []string{"own", "lim"}, "own", true, []string{"image-volume", "allowed"}},
		{"empty", []string{}, "own", true, nil},
		{"default", []string{"default"}, "default", true, all},
		{"unrestricted", nil, "own", false, all},
	}

	for _, tc := range cases {
		for _, allProjects := range []bool{false, true} {
			name := tc.name + "/project"
			target := "/1.0?project=" + tc.project
			if allProjects {
				name = tc.name + "/all-projects"
				target = "/1.0?all-projects=true"
			}

			s.Run(name, func() {
				r := issue473TLSRequest(s.T(), s.d, http.MethodGet, target, nil, tc.projects, tc.restricted)
				for _, entry := range objects {
					want := slices.Contains(tc.allowed, entry.name)
					err := s.d.authorizer.CheckPermission(r.Context(), r, entry.object, auth.EntitlementCanView)
					wantCheck := want && (!allProjects || !tc.restricted)
					s.Equal(wantCheck, err == nil, entry.name)
					if !wantCheck {
						s.True(api.StatusErrorCheck(err, http.StatusForbidden), "%s: %v", entry.name, err)
					}

					check, err := s.d.authorizer.GetPermissionChecker(r.Context(), r, auth.EntitlementCanView, entry.object.Type())
					s.Require().NoError(err)
					s.Equal(want, check(entry.object), entry.name)
				}
			})
		}
	}
}

func (s *issue473AuthorizationSuite) TestCopyAndRefresh() {
	issue473Projects(s.T(), s.d)
	err := s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, daemonTestSuiteDefaultStoragePool)
		if err != nil {
			return err
		}

		for _, volume := range []struct{ project, name string }{{"default", "source473"}, {"own", "source473"}, {"own", "refresh473"}} {
			_, err = tx.CreateStoragePoolVolume(ctx, volume.project, volume.name, "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)
	// Inherited access is read-only, while a copy takes edit access on its source.
	cases := []struct {
		name       string
		projects   []string
		source     string
		refresh    bool
		restricted bool
		code       int
	}{
		{"default-source", []string{"own"}, "default", false, true, http.StatusForbidden},
		{"untrusted-inheriting-source", []string{"own"}, "inherit", false, true, http.StatusForbidden},
		{"refresh473", []string{"own"}, "default", true, true, http.StatusForbidden},
		{"trusted-inheriting-source", []string{"own", "inherit"}, "inherit", false, true, http.StatusForbidden},
		{"readable-default-source", []string{"own", "inherit"}, "default", false, true, http.StatusForbidden},
		{"own-source", []string{"own"}, "", false, true, http.StatusAccepted},
		{"unrestricted-source", nil, "default", false, false, http.StatusAccepted},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			body, err := json.Marshal(api.StorageVolumesPost{
				Name: tc.name,
				Type: "custom",
				Source: api.StorageVolumeSource{
					Type:    "copy",
					Name:    "source473",
					Pool:    daemonTestSuiteDefaultStoragePool,
					Project: tc.source,
					Refresh: tc.refresh,
				},
			})
			s.Require().NoError(err)
			r := issue473TLSRequest(s.T(), s.d, http.MethodPost, "/1.0/storage-pools/"+daemonTestSuiteDefaultStoragePool+"/volumes/custom?project=own", bytes.NewReader(body), tc.projects, tc.restricted)
			r.SetPathValue("poolName", daemonTestSuiteDefaultStoragePool)
			r.SetPathValue("type", "custom")
			s.Equal(tc.code, storagePoolVolumesPost(s.d, r).Code())
		})
	}
}

func (s *issue473AuthorizationSuite) TestProfileListing() {
	issue473Projects(s.T(), s.d)
	for _, tc := range []struct {
		name     string
		projects []string
		target   string
		visible  bool
	}{
		{"own-all", []string{"own"}, "/1.0/profiles?all-projects=true&recursion=1", false},
		{"multi-all", []string{"own", "inherit"}, "/1.0/profiles?all-projects=true&recursion=1", true},
		{"inherited", []string{"inherit"}, "/1.0/profiles?project=inherit&recursion=1", true},
	} {
		s.Run(tc.name, func() {
			r := issue473TLSRequest(s.T(), s.d, http.MethodGet, tc.target, nil, tc.projects, true)
			w := httptest.NewRecorder()
			err := profilesGet(s.d, r).Render(w)
			s.Require().NoError(err)
			s.Require().Equal(http.StatusOK, w.Code)
			var result struct {
				Metadata []api.Profile
			}

			err = json.Unmarshal(w.Body.Bytes(), &result)
			s.Require().NoError(err)
			found := false
			for _, profile := range result.Metadata {
				if profile.Name == "default" {
					found = true
					s.NotEmpty(profile.Devices)
				}
			}

			s.Equal(tc.visible, found)
		})
	}
}

func (s *issue473AuthorizationSuite) TestUsedBy() {
	issue473Projects(s.T(), s.d)
	entries := []string{
		"/1.0/images/image473?project=default",
		"/1.0/profiles/default?project=default",
		"/1.0/storage-pools/testrunPool/volumes/custom/source473?project=default",
		"/1.0/storage-pools/testrunPool/buckets/bucket473?project=default",
		"/1.0/networks/br-shared?project=default",
	}

	for _, name := range []string{"own", "inherit"} {
		s.Run(name, func() {
			r := issue473TLSRequest(s.T(), s.d, http.MethodGet, "/1.0/storage-pools/testrunPool?project="+name, nil, []string{name}, true)
			got := project.FilterUsedBy(s.d.authorizer, r, entries)
			if name == "own" {
				s.Empty(got)
			} else {
				s.ElementsMatch(entries, got)
			}
		})
	}
}

// Network address sets and zones aren't entity types, but their entries must still show.
func (s *issue473AuthorizationSuite) TestUsedByCollections() {
	issue473Projects(s.T(), s.d)
	own := []string{
		"/1.0/instances/c473?project=own",
		"/1.0/network-address-sets/set473?project=own",
		"/1.0/network-zones/zone473.example?project=own",
	}

	entries := append([]string{
		"/1.0/instances/c473?project=lim",
		"/1.0/network-address-sets/set473?project=lim",
		"/1.0/network-zones/zone473.example?project=lim",
	}, own...)

	r := issue473TLSRequest(s.T(), s.d, http.MethodGet, "/1.0/projects/own", nil, []string{"own"}, true)
	s.Equal(own, project.FilterUsedBy(s.d.authorizer, r, entries))
}

func (s *issue473AuthorizationSuite) TestNetworkVisibility() {
	issue473Projects(s.T(), s.d)
	for _, tc := range []struct {
		name     string
		projects []string
		target   string
		network  string
		visible  bool
	}{
		{"default-all", []string{"own"}, "/1.0/networks/br-hidden?project=default&all-projects=true", "br-hidden", false},
		{"limited-hidden", []string{"own", "lim"}, "/1.0/networks?project=own&all-projects=true", "br-hidden", false},
		{"limited-allowed", []string{"own", "lim"}, "/1.0/networks?project=own&all-projects=true", "br-allowed", true},
	} {
		s.Run(tc.name, func() {
			r := issue473TLSRequest(s.T(), s.d, http.MethodGet, tc.target, nil, tc.projects, true)
			reqProjects, err := networkRequestProjects(s.d.State(), r, nil, true)
			s.Require().NoError(err)
			visible, err := canAccessNetwork(s.d.State(), r, "default", reqProjects, tc.network, true)
			s.Require().NoError(err)
			s.Equal(tc.visible, visible)
		})
	}
}
