package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
)

type projectRenameTestSuite struct {
	daemonTestSuite
}

func TestProjectRename(t *testing.T) {
	suite.Run(t, &projectRenameTestSuite{})
}

// render renders a synchronous response and returns its HTTP status and error text.
func (s *projectRenameTestSuite) render(resp response.Response) (int, string) {
	recorder := httptest.NewRecorder()
	s.Require().NoError(resp.Render(recorder))

	result := api.Response{}
	s.Require().NoError(json.NewDecoder(recorder.Body).Decode(&result))

	return recorder.Code, result.Error
}

// createProject creates a project through the API handler and returns the HTTP status and error text.
func (s *projectRenameTestSuite) createProject(name string) (int, string) {
	body, err := json.Marshal(api.ProjectsPost{Name: name})
	s.Require().NoError(err)

	return s.render(projectsPost(s.d, httptest.NewRequest(http.MethodPost, "/1.0/projects", bytes.NewReader(body))))
}

// renameProject renames a project through the API handler and returns the HTTP status, the error text and the operation error.
func (s *projectRenameTestSuite) renameProject(oldName string, newName string) (int, string, error) {
	body, err := json.Marshal(api.ProjectPost{Name: newName})
	s.Require().NoError(err)

	req := httptest.NewRequest(http.MethodPost, "/1.0/projects/"+url.PathEscape(oldName), bytes.NewReader(body))
	req.SetPathValue("name", oldName)

	resp := projectPost(s.d, req)
	if resp.Code() != http.StatusAccepted {
		code, errText := s.render(resp)
		return code, errText, nil
	}

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().NoError(resp.Render(httptest.NewRecorder()))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return http.StatusAccepted, "", op.Wait(ctx)
}

// projectID returns the ID of the named project, or -1 if no such project exists.
func (s *projectRenameTestSuite) projectID(name string) int64 {
	id := int64(-1)
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		p, err := cluster.GetProject(ctx, tx.Tx(), name)
		if response.IsNotFoundError(err) {
			return nil
		}

		if err != nil {
			return err
		}

		id = int64(p.ID)
		return nil
	})
	s.Require().NoError(err)

	return id
}

// TestRefusesInvalidNewName checks that a rename refuses every new name that creation refuses, with the same error.
func (s *projectRenameTestSuite) TestRefusesInvalidNewName() {
	cases := []struct {
		label   string
		newName string
	}{
		{label: "traversal", newName: "p/../default"},
		{label: "slash", newName: "x/y"},
		{label: "empty", newName: ""},
		{label: "space", newName: "a b"},
		{label: "leading-dash", newName: "-x"},
		{label: "dollar", newName: "x$y"},
		{label: "asterisk", newName: "x*y"},
		{label: "question-mark", newName: "x?y"},
		{label: "too-long", newName: strings.Repeat("a", 65)},
		{label: "underscore", newName: "bar_banned"},
	}

	for i, c := range cases {
		s.Run(c.label, func() {
			oldName := fmt.Sprintf("src%d", i)
			code, errText := s.createProject(oldName)
			s.Require().Equal(http.StatusCreated, code, errText)
			oldID := s.projectID(oldName)

			createCode, createErr := s.createProject(c.newName)
			s.Require().Equal(http.StatusBadRequest, createCode, "creation must refuse %q", c.newName)

			renameCode, renameErr, opErr := s.renameProject(oldName, c.newName)
			s.Equal(http.StatusBadRequest, renameCode, "operation error: %v", opErr)
			s.Equal(createErr, renameErr)
			s.Equal(oldID, s.projectID(oldName), "project %q must keep its name", oldName)
			s.Equal(int64(-1), s.projectID(c.newName), "no project named %q may exist", c.newName)
		})
	}
}

// TestRenamesFromInvalidOldName checks that an empty project stored under an invalid name can be renamed to a valid one.
func (s *projectRenameTestSuite) TestRenamesFromInvalidOldName() {
	cases := []struct {
		label   string
		oldName string
	}{
		{label: "valid", oldName: "valid-old"},
		{label: "traversal", oldName: "legacy/../project"},
		{label: "leading-dash", oldName: "-legacy"},
	}

	for i, c := range cases {
		s.Run(c.label, func() {
			var oldID int64
			err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				oldID, err = cluster.CreateProject(ctx, tx.Tx(), cluster.Project{Name: c.oldName})
				return err
			})
			s.Require().NoError(err)

			newName := fmt.Sprintf("valid-new-%d", i)
			code, errText, opErr := s.renameProject(c.oldName, newName)
			s.Equal(http.StatusAccepted, code, errText)
			s.NoError(opErr)
			s.Equal(int64(-1), s.projectID(c.oldName), "project %q must be gone", c.oldName)
			s.Equal(oldID, s.projectID(newName), "project %q must carry the old ID", newName)
		})
	}
}
