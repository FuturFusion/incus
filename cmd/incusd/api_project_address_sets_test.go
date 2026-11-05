package main

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
)

type projectAddressSetsTestSuite struct {
	daemonTestSuite
}

func TestProjectAddressSets(t *testing.T) {
	suite.Run(t, &projectAddressSetsTestSuite{})
}

func (s *projectAddressSetsTestSuite) TestPlainDelete() {
	projectName, setName := s.fixture()

	req := s.newRequest(http.MethodDelete, "/1.0/projects/"+projectName, nil)
	req.SetPathValue("name", projectName)
	code, result := s.render(projectDelete(s.d, req))
	s.Equal(http.StatusInternalServerError, code, result.Error)
	s.Equal("Only empty projects can be removed.", result.Error)
	s.NotNil(s.project(projectName))
	s.assertContents(projectName, []string{setName}, nil)
}

func (s *projectAddressSetsTestSuite) TestUsedBy() {
	projectName, setName := s.fixture()

	req := s.newRequest(http.MethodGet, "/1.0/projects/"+projectName, nil)
	req.SetPathValue("name", projectName)
	code, result := s.render(projectGet(s.d, req))
	s.Require().Equal(http.StatusOK, code, result.Error)

	var project api.Project
	s.Require().NoError(json.Unmarshal(result.Metadata, &project))
	s.Contains(project.UsedBy, "/1.0/network-address-sets/"+setName+"?project="+projectName)
}

func (s *projectAddressSetsTestSuite) TestRename() {
	projectName, setName := s.fixture()
	newName := projectName + "-renamed"
	req := s.newRequest(http.MethodPost, "/1.0/projects/"+projectName, api.ProjectPost{Name: newName})
	req.SetPathValue("name", projectName)
	resp := projectPost(s.d, req)
	s.Require().Equal(http.StatusAccepted, resp.Code())

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().NoError(resp.Render(httptest.NewRecorder()))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	s.EqualError(op.Wait(ctx), "Only empty projects can be renamed")
	s.NotNil(s.project(projectName))
	s.Nil(s.project(newName))
	s.assertContents(projectName, []string{setName}, nil)
}

func (s *projectAddressSetsTestSuite) TestDisableNetworks() {
	projectName, setName := s.fixture()
	project := s.project(projectName)
	s.Require().NotNil(project)
	config := maps.Clone(project.Config)
	config["features.networks"] = "false"
	req := s.newRequest(http.MethodPut, "/1.0/projects/"+projectName, api.ProjectPut{Description: project.Description, Config: config})
	req.SetPathValue("name", projectName)
	code, result := s.render(projectPut(s.d, req))
	s.Equal(http.StatusBadRequest, code, result.Error)
	s.Equal(`Project feature "features.networks" cannot be disabled on non-empty projects`, result.Error)
	project = s.project(projectName)
	s.Require().NotNil(project)
	s.Equal("true", project.Config["features.networks"])
	s.assertContents(projectName, []string{setName}, nil)
}

func (s *projectAddressSetsTestSuite) TestForceDelete() {
	projectName, setName := s.fixture()
	defaultSet := "p243-default"
	s.createAddressSet(api.ProjectDefaultName, defaultSet)
	aclName := "p243-acl"
	acl := api.NetworkACLsPost{
		NetworkACLPost: api.NetworkACLPost{Name: aclName},
		NetworkACLPut: api.NetworkACLPut{
			Ingress: []api.NetworkACLRule{{
				Action: "allow",
				Source: "$" + setName,
				State:  "enabled",
			}},
		},
	}

	code, result := s.render(networkACLsPost(s.d, s.newRequest(http.MethodPost, "/1.0/network-acls?project="+projectName, acl)))
	s.Require().Equal(http.StatusCreated, code, result.Error)

	eventCtx, cancelEvents := context.WithTimeout(context.Background(), 10*time.Second)
	serverEnd, clientEnd := memorypipe.NewPipePair(eventCtx)
	listener, err := s.d.events.AddListener(projectName, false, false, nil, events.NewSimpleListenerConnection(serverEnd), []string{api.EventTypeLifecycle}, nil, nil, nil, nil)
	defer func() {
		cancelEvents()
		if listener != nil {
			listener.Close()
		}
	}()
	s.Require().NoError(err)

	req := s.newRequest(http.MethodDelete, "/1.0/projects/"+projectName+"?force=1", nil)
	req.SetPathValue("name", projectName)
	code, result = s.render(projectDelete(s.d, req))
	s.Require().Equal(http.StatusOK, code, result.Error)
	s.Nil(s.project(projectName))
	s.assertContents(projectName, nil, nil)
	s.assertContents(api.ProjectDefaultName, []string{defaultSet}, nil)

	source := "/1.0/network-address-sets/" + setName + "?project=" + projectName
	decoder := json.NewDecoder(clientEnd)
	for {
		var event api.Event
		err := decoder.Decode(&event)
		s.Require().NoError(err, "Waiting for deletion event %q", source)
		if event.Type != api.EventTypeLifecycle {
			continue
		}

		var lifecycle api.EventLifecycle
		err = json.Unmarshal(event.Metadata, &lifecycle)
		s.Require().NoError(err)
		if lifecycle.Action == api.EventLifecycleNetworkAddressSetDeleted && lifecycle.Source == source {
			break
		}
	}
}

func (s *projectAddressSetsTestSuite) TestStranded() {
	projectName, setName := s.fixture()
	s.setNetworks(projectName, false)
	defaultSet := "p243-default"
	s.createAddressSet(api.ProjectDefaultName, defaultSet)

	req := s.newRequest(http.MethodDelete, "/1.0/projects/"+projectName, nil)
	req.SetPathValue("name", projectName)
	code, result := s.render(projectDelete(s.d, req))
	s.Require().Equal(http.StatusInternalServerError, code, result.Error)
	s.Equal("Only empty projects can be removed.", result.Error)
	s.NotNil(s.project(projectName))
	s.assertContents(projectName, []string{setName}, nil)

	req = s.newRequest(http.MethodDelete, "/1.0/projects/"+projectName+"?force=1", nil)
	req.SetPathValue("name", projectName)
	code, result = s.render(projectDelete(s.d, req))
	s.Require().Equal(http.StatusOK, code, result.Error)
	s.Nil(s.project(projectName))
	s.assertContents(projectName, nil, nil)
	s.assertContents(api.ProjectDefaultName, []string{defaultSet}, nil)
}

func (s *projectAddressSetsTestSuite) TestEmptyControl() {
	projectName := "p243-empty"
	s.createProject(projectName)
	req := s.newRequest(http.MethodDelete, "/1.0/projects/"+projectName, nil)
	req.SetPathValue("name", projectName)
	code, result := s.render(projectDelete(s.d, req))
	s.Equal(http.StatusOK, code, result.Error)
	s.Nil(s.project(projectName))
}

func (s *projectAddressSetsTestSuite) fixture() (string, string) {
	projectName := "p243"
	setName := "p243-set"
	s.createProject(projectName)
	s.setNetworks(projectName, true)
	s.createAddressSet(projectName, setName)

	return projectName, setName
}

func (s *projectAddressSetsTestSuite) createProject(name string) {
	req := s.newRequest(http.MethodPost, "/1.0/projects", api.ProjectsPost{Name: name})
	code, result := s.render(projectsPost(s.d, req))
	s.Require().Equal(http.StatusCreated, code, result.Error)
}

func (s *projectAddressSetsTestSuite) createAddressSet(projectName string, name string) {
	body := api.NetworkAddressSetsPost{
		NetworkAddressSetPost: api.NetworkAddressSetPost{Name: name},
		NetworkAddressSetPut:  api.NetworkAddressSetPut{Addresses: []string{"192.0.2.1"}},
	}

	req := s.newRequest(http.MethodPost, "/1.0/network-address-sets?project="+projectName, body)
	code, result := s.render(networkAddressSetsPost(s.d, req))
	s.Require().Equal(http.StatusCreated, code, result.Error)
}

func (s *projectAddressSetsTestSuite) setNetworks(projectName string, enabled bool) {
	project := s.project(projectName)
	s.Require().NotNil(project)
	config := maps.Clone(project.Config)
	config["features.networks"] = strconv.FormatBool(enabled)
	put := api.ProjectPut{Description: project.Description, Config: config}
	err := s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return cluster.UpdateProject(ctx, tx.Tx(), projectName, put)
	})
	s.Require().NoError(err)
}

func (s *projectAddressSetsTestSuite) project(name string) *api.Project {
	var project *api.Project
	err := s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		record, err := cluster.GetProject(ctx, tx.Tx(), name)
		if response.IsNotFoundError(err) {
			return nil
		}

		if err != nil {
			return err
		}

		project, err = record.ToAPI(ctx, tx.Tx())
		return err
	})
	s.Require().NoError(err)

	return project
}

func (s *projectAddressSetsTestSuite) assertContents(projectName string, wantSets []string, wantACLs []string) {
	var sets, acls []string
	err := s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		records, err := cluster.GetNetworkAddressSets(ctx, tx.Tx(), cluster.NetworkAddressSetFilter{Project: &projectName})
		if err != nil {
			return err
		}

		for _, record := range records {
			sets = append(sets, record.Name)
		}

		aclRecords, err := cluster.GetNetworkACLs(ctx, tx.Tx(), cluster.NetworkACLFilter{Project: &projectName})
		if err != nil {
			return err
		}

		for _, record := range aclRecords {
			acls = append(acls, record.Name)
		}

		return nil
	})
	s.Require().NoError(err)
	s.ElementsMatch(wantSets, sets)
	s.ElementsMatch(wantACLs, acls)
}

func (s *projectAddressSetsTestSuite) newRequest(method string, path string, value any) *http.Request {
	var body []byte
	if value != nil {
		var err error
		body, err = json.Marshal(value)
		s.Require().NoError(err)
	}

	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	ctx := context.WithValue(req.Context(), request.CtxUsername, "root")
	ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
	return req.WithContext(ctx)
}

func (s *projectAddressSetsTestSuite) render(resp response.Response) (int, api.Response) {
	recorder := httptest.NewRecorder()
	s.Require().NoError(resp.Render(recorder))

	var result api.Response
	s.Require().NoError(json.NewDecoder(recorder.Body).Decode(&result))

	return recorder.Code, result
}
