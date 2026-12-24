package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

// TestProjectMoveVolumeAccess checks that a project move needs no access to the dependent volumes which it creates.
func (s *instanceMoveTestSuite) TestProjectMoveVolumeAccess() {
	const pool = daemonTestSuiteDefaultStoragePool
	s.createDependentInstance("c1", pool, map[string]map[string]string{
		"data": {"type": "disk", "pool": pool, "source": "data594", "path": "/data", "dependent": "true"},
	})

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		id, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p594"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), id, map[string]string{"features.storage.volumes": "true"})
		if err != nil {
			return err
		}

		poolID, err := tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		_, err = tx.CreateStoragePoolVolume(ctx, "p594", "other594", "", db.StoragePoolVolumeTypeCustom, poolID, nil, db.StoragePoolVolumeContentTypeFS, time.Now())

		return err
	})
	s.Req.NoError(err)

	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	fake := &issue465Authorizer{Authorizer: allow}
	s.Req.NoError(s.d.authorizer.Configure(map[string]string{"oidc": "issue594"}, map[string]auth.Authorizer{"issue594": fake}, false))
	defer func() { _ = s.d.authorizer.Configure(nil, nil, false) }()

	target := "alice|" + auth.ObjectProject("p594").String() + "|"
	instances := target + string(auth.EntitlementCanCreateInstances)
	volumes := target + string(auth.EntitlementCanCreateStorageVolumes)
	profile := "alice|" + auth.ObjectProfile(api.ProjectDefaultName, api.ProjectDefaultName).String() + "|" + string(auth.EntitlementCanView)

	for _, tc := range []struct {
		name    string
		grants  []string
		devices string
		refused string // Part of the refused check, empty if the move passes them all.
	}{
		{name: "allowed", grants: []string{instances, volumes, profile}},
		{name: "no-new-volumes", grants: []string{instances, profile}, refused: string(auth.EntitlementCanCreateStorageVolumes)},
		{
			name:    "existing-volume",
			grants:  []string{instances, volumes, profile},
			devices: `, "devices": {"data": {"type": "disk", "pool": "` + pool + `", "source": "other594", "path": "/data", "dependent": "true"}}`,
			refused: "other594|" + string(auth.EntitlementCanEdit),
		},
	} {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, nil)

			// The live refresh is refused right after the access checks.
			body := `{"migration": true, "project": "p594", "live": true, "refresh": true` + tc.devices + `}`
			r := httptest.NewRequest(http.MethodPost, "/1.0/instances/c1", strings.NewReader(body))
			r.SetPathValue("name", "c1")
			r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, "alice"), request.CtxProtocol, "oidc"))
			resp := instancePost(s.d, r)

			if tc.refused == "" {
				s.Equal(http.StatusBadRequest, resp.Code(), resp.String())
				s.Contains(resp.String(), "Refresh migration can't be used")
				return
			}

			s.Equal(http.StatusForbidden, resp.Code(), resp.String())
			s.Contains(resp.String(), tc.refused)
		})
	}
}
