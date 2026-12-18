package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/request"
	scriptletLoad "github.com/lxc/incus/v7/internal/server/scriptlet/load"
)

// TestIssue485PlacementProfileProject checks that a move's placement scriptlet gets the profiles of the destination's effective profile project.
func (s *instanceMoveTestSuite) TestIssue485PlacementProfileProject() {
	st := s.d.State()
	script := "def instance_placement(request, candidate_members):\n    fail(\"issue485 project=%s profiles=%s marker=%s\" % (request.project, request.profiles, request.config.get(\"user.issue485\", \"none\")))\n"

	var newConfig *clusterConfig.Config
	err := st.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "p"})
		if err != nil {
			return err
		}

		qID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "q"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), qID, map[string]string{"features.profiles": "true"})
		if err != nil {
			return err
		}

		qProfileID, err := dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: "q", Name: "default"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProfileConfig(ctx, tx.Tx(), qProfileID, map[string]string{"user.issue485": "q-default"})
		if err != nil {
			return err
		}

		devices, err := dbCluster.APIToDevices(map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProfileDevices(ctx, tx.Tx(), qProfileID, devices)
		if err != nil {
			return err
		}

		rID, err := dbCluster.CreateProject(ctx, tx.Tx(), dbCluster.Project{Name: "r"})
		if err != nil {
			return err
		}

		err = dbCluster.CreateProjectConfig(ctx, tx.Tx(), rID, map[string]string{"features.profiles": "true"})
		if err != nil {
			return err
		}

		defaultProfile, err := dbCluster.GetProfile(ctx, tx.Tx(), "default", "default")
		if err != nil {
			return err
		}

		err = dbCluster.CreateProfileConfig(ctx, tx.Tx(), int64(defaultProfile.ID), map[string]string{"user.issue485": "default-default"})
		if err != nil {
			return err
		}

		err = tx.UpdateClusterConfig(map[string]string{"instances.placement.scriptlet": script})
		if err != nil {
			return err
		}

		newConfig, err = clusterConfig.Load(ctx, tx)

		return err
	})

	s.Req.NoError(err)

	createInstance := func(name, projectName string, wantProfiles []string) {
		inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instancetype.Container, Name: name, Project: projectName}, nil, true, true, false)
		s.Req.NoError(err)
		op.Done(nil)

		profilePairs := make([]string, 0, len(inst.Profiles()))
		for _, profile := range inst.Profiles() {
			profilePairs = append(profilePairs, profile.Project+"/"+profile.Name)
		}

		s.Req.Equal(wantProfiles, profilePairs)
	}

	createInstance("c1", "p", []string{"default/default"})
	createInstance("c2", "q", []string{"q/default"})
	createInstance("c3", "default", []string{"default/default"})

	s.d.globalConfigMu.Lock()
	oldConfig := s.d.globalConfig
	s.d.globalConfig = newConfig
	s.d.globalConfigMu.Unlock()

	oldGateway := s.d.gateway
	oldClustered := s.d.serverClustered
	defer func() {
		s.d.globalConfigMu.Lock()
		s.d.globalConfig = oldConfig
		s.d.globalConfigMu.Unlock()

		s.d.gateway = oldGateway
		s.d.serverClustered = oldClustered
		s.NoError(scriptletLoad.InstancePlacementSet(oldConfig.InstancesPlacementScriptlet()))
	}()

	s.d.gateway = &issue251Gateway{Gateway: oldGateway, leader: st.LocalConfig.ClusterAddress()}
	s.d.serverClustered = true
	s.Req.NoError(scriptletLoad.InstancePlacementSet(script))

	checkMove := func(label, name, sourceProject, targetProject string, target bool, wantCode int, wantMessage string) {
		s.Run(label, func() {
			uri := "/1.0/instances/" + name + "?project=" + sourceProject
			if target {
				uri += "&target=" + s.d.State().ServerName
			}

			body := fmt.Sprintf(`{"name":%q,"migration":true}`, name)
			if targetProject != "" {
				body = fmt.Sprintf(`{"name":%q,"migration":true,"project":%q}`, name, targetProject)
			}

			req := httptest.NewRequest(http.MethodPost, uri, strings.NewReader(body))
			req.SetPathValue("name", name)

			ctx := context.WithValue(req.Context(), request.CtxProtocol, "unix")
			ctx = context.WithValue(ctx, request.CtxUsername, "issue485")
			resp := instancePost(s.d, req.WithContext(ctx))

			s.Equal(wantCode, resp.Code())
			s.Equal(wantMessage, resp.String())
		})
	}

	const placementPrefix = "Failed instance placement scriptlet: Failed to run: fail: issue485 "
	inheritedMessage := placementPrefix + `project=p profiles=["default"] marker=default-default`
	ownMessage := placementPrefix + `project=q profiles=["default"] marker=q-default`
	defaultMessage := placementPrefix + `project=default profiles=["default"] marker=default-default`
	missingMessage := `Requested profile "default" doesn't exist`

	checkMove("inherited", "c1", "p", "", true, http.StatusBadRequest, inheritedMessage)
	checkMove("own-profiles", "c2", "q", "", true, http.StatusBadRequest, ownMessage)
	checkMove("default-project", "c3", "default", "", true, http.StatusBadRequest, defaultMessage)
	checkMove("into-own-profile-project", "c1", "p", "q", false, http.StatusBadRequest, ownMessage)
	checkMove("into-inheriting-project", "c2", "q", "p", false, http.StatusBadRequest, inheritedMessage)
	checkMove("default-into-inheriting", "c3", "default", "p", false, http.StatusBadRequest, inheritedMessage)
	checkMove("genuine-missing-profile", "c1", "p", "r", false, http.StatusInternalServerError, missingMessage)

	s.execSQL("INSERT INTO projects_config (project_id, key, value) SELECT id, 'features.profiles', 'false' FROM projects WHERE name = 'p'")
	checkMove("explicit-false", "c1", "p", "", true, http.StatusBadRequest, inheritedMessage)
}
