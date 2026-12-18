package main

import (
	"bytes"
	"encoding/json"
	"net/http"

	"github.com/lxc/incus/v7/internal/jmap"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/shared/api"
)

// allowInstancePost returns the access handler of an instance or instance snapshot POST.
func allowInstancePost(snapshot bool) func(d *Daemon, r *http.Request) response.Response {
	entitlement := auth.EntitlementCanEdit
	if snapshot {
		entitlement = auth.EntitlementCanManageSnapshots
	}

	return allowPermissionWithFallback(auth.ObjectTypeInstance, entitlement, auth.EntitlementCanView, func(r *http.Request) bool {
		return isInstanceCopySourceExport(r, snapshot)
	}, "name")
}

// isInstanceCopySourceExport reports whether a request is the stateless pull export a member sends for a copy.
func isInstanceCopySourceExport(r *http.Request, snapshot bool) bool {
	// Only a member's request without a target can be an export for a copy, so other bodies aren't read.
	if r.Method != http.MethodPost || r.Context().Value(request.CtxProtocol) != "cluster" || request.QueryParam(r, "target") != "" {
		return false
	}

	body, err := readRequestBodyForAuthorization(r)
	if err != nil {
		return false
	}

	if snapshot {
		// The snapshot handler only exports when the raw request holds a true migration flag.
		raw := jmap.Map{}
		err = json.NewDecoder(bytes.NewReader(body)).Decode(&raw)
		if err != nil {
			return false
		}

		var migration bool
		migration, err = raw.GetBool("migration")
		if err != nil || !migration {
			return false
		}
	}

	// Decode the body as the handlers do.
	req := api.InstancePost{}
	err = json.NewDecoder(bytes.NewReader(body)).Decode(&req)
	if err != nil {
		return false
	}

	return isInstanceCopySourceExportRequest(r, req, snapshot)
}

// isInstanceCopySourceExportRequest reports whether a decoded instance or snapshot export request is a member's stateless pull for a copy.
func isInstanceCopySourceExportRequest(r *http.Request, req api.InstancePost, snapshot bool) bool {
	// Only another member's own request or a request it forwarded after checking it can use the export allowance.
	if r.Context().Value(request.CtxProtocol) != "cluster" {
		return false
	}

	// A target query makes a migration request a move to that member.
	if request.QueryParam(r, "target") != "" {
		return false
	}

	// A push target is outside the pull allowance, and a live or move export hands over or stops the running source.
	if req.Target != nil || req.Live || req.Move {
		return false
	}

	if snapshot {
		return true
	}

	// Without the migration flag the instance is renamed, and a pool or project moves it.
	return req.Migration && req.Pool == "" && req.Project == ""
}
