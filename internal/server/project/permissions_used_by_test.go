package project_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// usedByAuthorizer only grants the objects it lists.
type usedByAuthorizer struct {
	auth.Authorizer
	granted []auth.Object
}

// CheckPermission denies access to every other object.
func (a *usedByAuthorizer) CheckPermission(_ context.Context, _ *http.Request, object auth.Object, _ auth.Entitlement) error {
	for _, granted := range a.granted {
		if object == granted {
			return nil
		}
	}

	return api.StatusErrorf(http.StatusForbidden, "Denied %s", object)
}

// TestFilterUsedBy checks that each entry is judged by its own object in its own project.
func TestFilterUsedBy(t *testing.T) {
	for _, tt := range []struct {
		entry  string
		object auth.Object
	}{
		{"/1.0/networks/net/peers/peer?project=p1", auth.ObjectNetwork("p1", "net")},
		{"/1.0/networks/net/peers/peer", auth.ObjectNetwork(api.ProjectDefaultName, "net")},
		{"/1.0/network-address-sets/set?project=p1", auth.ObjectNetworkAddressSet("p1", "set")},
		{"/1.0/network-zones/zone?project=p1", auth.ObjectNetworkZone("p1", "zone")},
		{"/1.0/network-acls/acl?project=p1", auth.ObjectNetworkACL("p1", "acl")},
		{"/1.0/instances/c1?project=p1", auth.ObjectInstance("p1", "c1")},
	} {
		t.Run(tt.entry, func(t *testing.T) {
			entries := []string{"/1.0/instances/hidden?project=p1", tt.entry, "/1.0/networks/net/peers/peer?project=p2", "/1.0/unknown/x"}
			r := httptest.NewRequest(http.MethodGet, "/1.0/networks/x?project=p3", nil)

			require.Equal(t, []string{tt.entry}, project.FilterUsedBy(&usedByAuthorizer{granted: []auth.Object{tt.object}}, r, entries))
		})
	}
}
