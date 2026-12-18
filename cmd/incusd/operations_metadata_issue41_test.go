package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.yaml.in/yaml/v4"

	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
)

type operationsMetadataIssue41Suite struct {
	daemonTestSuite
}

// TestOperationsMetadataIssue41 checks that the REST API spec describes the operation lists as the server returns them.
func TestOperationsMetadataIssue41(t *testing.T) {
	suite.Run(t, &operationsMetadataIssue41Suite{})
}

// TestMetadataShape compares the documented metadata schema of both operation list forms with real responses.
func (s *operationsMetadataIssue41Suite) TestMetadataShape() {
	release := make(chan struct{})
	op, err := operations.OperationCreate(s.d.State(), api.ProjectDefaultName, operations.OperationClassTask, operationtype.InstanceUpdate, nil, nil, func(*operations.Operation) error {
		<-release
		return nil
	}, nil, nil, nil)
	s.Require().NoError(err)
	s.Require().NoError(op.Start())

	defer func() {
		close(release)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		s.NoError(op.Wait(ctx))
	}()

	data, err := os.ReadFile("../../doc/rest-api.yaml")
	s.Require().NoError(err)

	var spec map[string]any
	s.Require().NoError(yaml.Unmarshal(data, &spec))

	// Walk down the spec, failing on a missing node.
	child := func(node map[string]any, keys ...string) map[string]any {
		for _, key := range keys {
			next, ok := node[key].(map[string]any)
			s.Require().True(ok, "Missing spec node %q", key)
			node = next
		}

		return node
	}

	cases := []struct {
		url       string
		recursion bool
		items     map[string]any
	}{
		{url: "/1.0/operations", items: map[string]any{"type": "string"}},
		{url: "/1.0/operations?recursion=1", recursion: true, items: map[string]any{"$ref": "#/definitions/Operation"}},
	}

	for _, c := range cases {
		metadata := child(spec, "paths", c.url, "get", "responses", "200", "schema", "properties", "metadata")
		s.Equal("object", metadata["type"], c.url)
		lists := child(metadata, "additionalProperties")
		s.Equal("array", lists["type"], c.url)
		s.Equal(c.items, lists["items"], c.url)

		r := httptest.NewRequest(http.MethodGet, c.url, nil)
		ctx := context.WithValue(r.Context(), request.CtxUsername, "root")
		ctx = context.WithValue(ctx, request.CtxProtocol, "unix")
		rec := httptest.NewRecorder()
		s.Require().NoError(operationsGet(s.d, r.WithContext(ctx)).Render(rec))
		s.Require().Equal(http.StatusOK, rec.Code, rec.Body.String())

		var resp struct {
			Metadata json.RawMessage `json:"metadata"`
		}

		s.Require().NoError(json.Unmarshal(rec.Body.Bytes(), &resp))

		if !c.recursion {
			var urls map[string][]string
			s.Require().NoError(json.Unmarshal(resp.Metadata, &urls), c.url)
			s.Contains(urls["running"], op.URL(), c.url)
			continue
		}

		var ops map[string][]api.Operation
		s.Require().NoError(json.Unmarshal(resp.Metadata, &ops), c.url)
		s.True(slices.ContainsFunc(ops["running"], func(entry api.Operation) bool {
			return "/1.0/operations/"+entry.ID == op.URL() && entry.Status == "Running"
		}), c.url)
	}
}
