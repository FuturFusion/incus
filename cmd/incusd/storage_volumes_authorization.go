package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// storageVolumeExportBodyLimit bounds how much of a request body the access check reads, as the handlers do.
const storageVolumeExportBodyLimit = 1024 * 1024

// allowStorageVolumePost returns the access handler of a custom volume or volume snapshot POST.
// A rename or move needs the mutation entitlement, while the export that a cluster member pulls as the source of a
// copy only needs the copy's own source entitlement.
func allowStorageVolumePost(snapshot bool) func(d *Daemon, r *http.Request) response.Response {
	entitlement := auth.EntitlementCanEdit
	if snapshot {
		entitlement = auth.EntitlementCanManageSnapshots
	}

	return allowPermissionWithFallback(auth.ObjectTypeStorageVolume, entitlement, auth.EntitlementCanView, func(r *http.Request) bool {
		return isStorageVolumeCopySourceExport(r, snapshot)
	}, "poolName", "type", "volumeName", "location")
}

// isStorageVolumeCopySourceExport reports whether a request is a cluster member's pull-mode export of a custom
// volume or snapshot, which is how a copy reads its source on another member.
// The request body is read up to the handlers' limit and handed back to the handler unchanged.
func isStorageVolumeCopySourceExport(r *http.Request, snapshot bool) bool {
	// Only another member's own request or a request it forwarded after checking it can use the export allowance.
	if r.Method != http.MethodPost || r.Context().Value(request.CtxProtocol) != "cluster" {
		return false
	}

	// A target makes a migration request a move to that member.
	if r.PathValue("type") != db.StoragePoolVolumeTypeNameCustom || request.QueryParam(r, "target") != "" {
		return false
	}

	original := r.Body
	if original == nil {
		return false
	}

	prefix, err := io.ReadAll(io.LimitReader(original, storageVolumeExportBodyLimit))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(prefix), original), original}

	if err != nil {
		return false
	}

	// Decode the body as the handler does.
	decoder := json.NewDecoder(bytes.NewReader(prefix))
	if snapshot {
		req := api.StorageVolumeSnapshotPost{}
		err = decoder.Decode(&req)

		return err == nil && req.Migration && req.Target == nil
	}

	req := api.StorageVolumePost{}
	err = decoder.Decode(&req)

	return err == nil && req.Migration && req.Target == nil
}

// storageVolumeCopySourceCheck checks that the caller may view the source volume of a copy and returns the source's
// effective project and pool. A snapshot is authorized on its parent volume, as on the snapshot endpoints.
func storageVolumeCopySourceCheck(s *state.State, r *http.Request, destinationProject string, destinationPool string, source api.StorageVolumeSource) (string, string, error) {
	sourceProject := destinationProject
	if source.Project != "" {
		var err error
		sourceProject, err = project.StorageVolumeProject(s.DB.Cluster, source.Project, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return "", "", err
		}
	}

	sourcePool := source.Pool
	if sourcePool == "" {
		sourcePool = destinationPool
	}

	volumeName, _, _ := api.GetParentAndSnapshotName(source.Name)

	err := s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectStorageVolume(sourceProject, sourcePool, db.StoragePoolVolumeTypeNameCustom, volumeName, source.Location), auth.EntitlementCanView)
	if err != nil {
		return "", "", err
	}

	return sourceProject, sourcePool, nil
}
