package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
)

// issue417Op creates an operation that stays listed until the test ends.
func issue417Op(t *testing.T, projectName string, class operations.OperationClass, opType operationtype.Type, creator *http.Request) *operations.Operation {
	t.Helper()

	release := make(chan struct{})
	var run func(*operations.Operation) error
	if class != operations.OperationClassToken {
		run = func(*operations.Operation) error {
			<-release
			return nil
		}
	}

	op, err := operations.OperationCreate(nil, projectName, class, opType, nil, nil, run, nil, nil, creator)
	require.NoError(t, err)
	require.NoError(t, op.Start())

	t.Cleanup(func() {
		close(release)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if class == operations.OperationClassToken {
			done, err := op.Cancel()
			require.NoError(t, err)

			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				require.FailNow(t, "Timed out cancelling token operation")
			}

			return
		}

		require.NoError(t, op.Wait(ctx))
	})

	return op
}

// issue417Listed returns the IDs that one operation listing returns.
func issue417Listed(t *testing.T, d *Daemon, r *http.Request) []string {
	t.Helper()

	rec := httptest.NewRecorder()
	require.NoError(t, operationsGet(d, r).Render(rec))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	resp := struct {
		Metadata json.RawMessage `json:"metadata"`
	}{}

	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))

	ids := []string{}
	if strings.Contains(r.URL.RawQuery, "recursion=1") {
		lists := map[string][]api.Operation{}
		require.NoError(t, json.Unmarshal(resp.Metadata, &lists))
		for _, list := range lists {
			for _, op := range list {
				ids = append(ids, op.ID)
			}
		}

		return ids
	}

	lists := map[string][]string{}
	require.NoError(t, json.Unmarshal(resp.Metadata, &lists))
	for _, list := range lists {
		for _, u := range list {
			ids = append(ids, path.Base(u))
		}
	}

	return ids
}

// TestIssue417ProjectlessOperationList checks that the operation list shows project-less operations to their requestor and to operation viewers of the default project, as their view by ID does.
func TestIssue417ProjectlessOperationList(t *testing.T) {
	router, certs := issue416Router(t, &issue416FGA{grants: map[string][]string{
		"bob":   {"project:p1|can_view_operations"},
		"carol": {"project:default|can_view_operations"},
		"erin":  {"project:default|can_view_events"},
	}}, []string{api.ProjectDefaultName}, []string{"p1"})

	d := &Daemon{authorizer: router}

	bob := issue416Identity{user: "bob", protocol: api.AuthenticationMethodOIDC}
	bobTLS := issue416Identity{user: "bob", protocol: api.AuthenticationMethodTLS}
	carol := issue416Identity{user: "carol", protocol: api.AuthenticationMethodOIDC}
	erin := issue416Identity{user: "erin", protocol: api.AuthenticationMethodOIDC}
	member := issue416Identity{user: "issue417-member", protocol: "cluster"}
	certDefault := certs[0]
	certP1 := certs[1]

	names := map[string]string{
		issue417Op(t, "", operations.OperationClassTask, operationtype.ImagesUpdate, nil).ID():                                                                             "task",
		issue417Op(t, "", operations.OperationClassTask, operationtype.ProjectRename, bob.request(http.MethodPost, "/1.0/projects/p1")).ID():                               "rename",
		issue417Op(t, "", operations.OperationClassTask, operationtype.ProjectRename, bobTLS.request(http.MethodPost, "/1.0/projects/p1")).ID():                            "rename-tls",
		issue417Op(t, "p1", operations.OperationClassTask, operationtype.InstanceUpdate, nil).ID():                                                                         "p1",
		issue417Op(t, api.ProjectDefaultName, operations.OperationClassToken, operationtype.CertificateAddToken, carol.request(http.MethodPost, "/1.0/certificates")).ID(): "token",
	}

	projectless := []string{"task", "rename", "rename-tls"}
	cases := []struct {
		name      string
		id        issue416Identity
		forwarded *issue416Identity
		query     string
		want      []string
	}{
		{name: "default viewer, default", id: carol, query: "project=default", want: projectless},
		{name: "default viewer, p1", id: carol, query: "project=p1", want: projectless},
		{name: "default viewer, all projects", id: carol, query: "all-projects=1", want: projectless},
		{name: "restricted default certificate, default", id: certDefault, query: "project=default", want: projectless},
		{name: "restricted default certificate, all projects", id: certDefault, query: "all-projects=1", want: projectless},
		{name: "requestor, p1", id: bob, query: "project=p1", want: []string{"rename", "p1"}},
		{name: "requestor, all projects", id: bob, query: "all-projects=1", want: []string{"rename", "p1"}},
		{name: "default event viewer only", id: erin, query: "all-projects=1", want: []string{}},
		{name: "restricted p1 certificate, p1", id: certP1, query: "project=p1", want: []string{"p1"}},
		{name: "restricted p1 certificate, all projects", id: certP1, query: "all-projects=1", want: []string{"p1"}},
		{name: "cluster notification for a default viewer", id: member, forwarded: &carol, query: "all-projects=1", want: projectless},
	}

	for _, c := range cases {
		for _, form := range []string{"urls", "recursion"} {
			query := c.query
			if form == "recursion" {
				query += "&recursion=1"
			}

			t.Run(c.name+", "+form, func(t *testing.T) {
				r := c.id.request(http.MethodGet, "/1.0/operations?"+query)
				if c.forwarded != nil {
					r.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
					ctx := context.WithValue(r.Context(), request.CtxForwardedUsername, c.forwarded.user)
					r = r.WithContext(context.WithValue(ctx, request.CtxForwardedProtocol, c.forwarded.protocol))
				}

				got := []string{}
				for _, id := range issue417Listed(t, d, r) {
					name, ok := names[id]
					if ok {
						got = append(got, name)
					}
				}

				assert.ElementsMatch(t, c.want, got)
			})
		}
	}
}
