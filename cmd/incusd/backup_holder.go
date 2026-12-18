package main

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/cluster"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/util"
)

// init lets the storage backend find the member holding a stored backup's file.
func init() {
	storagePools.BackupFileHolder = func(s *state.State, probeURL string) (incus.InstanceServer, []string, error) {
		connect := func(address string) (incus.InstanceServer, error) {
			return cluster.Connect(address, s.Endpoints.NetworkCert(), s.ServerCert(), nil, true)
		}

		return backup.FileHolder(s.ShutdownCtx, s, probeURL, connect)
	}
}

// backupHolderResponse hands a stored-backup request whose file is not here to the member holding it, or reports the file missing and the members not checked.
func backupHolderResponse(s *state.State, r *http.Request, filePath string, probeURL string) (resp response.Response, missing bool, unchecked []string) {
	if util.PathExists(filePath) {
		return nil, false, nil
	}

	if isClusterNotification(r) {
		return response.NotFound(errors.New("Backup file not found on this member")), false, nil
	}

	if !s.ServerClustered {
		return nil, false, nil
	}

	connect := func(address string) (incus.InstanceServer, error) {
		return cluster.Connect(address, s.Endpoints.NetworkCert(), s.ServerCert(), r, true)
	}

	holder, unchecked, err := backup.FileHolder(r.Context(), s, probeURL, connect)
	if err != nil {
		return response.SmartError(err), false, nil
	}

	if holder == nil {
		return nil, true, unchecked
	}

	// Hand the request over as a notification without a target, so that the holder serves it from its own file.
	handedOver := r.Clone(r.Context())
	query := handedOver.URL.Query()
	query.Del("target")
	handedOver.URL.RawQuery = query.Encode()
	handedOver.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)

	return response.ForwardedResponse(holder, handedOver), false, nil
}

// backupFileProbeResponse answers a member looking for the holder of a backup's file, from this member's own file.
func backupFileProbeResponse(filePath string) response.Response {
	if !util.PathExists(filePath) {
		return response.NotFound(errors.New("Backup file not found on this member"))
	}

	return response.EmptySyncResponse
}

// backupFileMissingResponse refuses a request whose backup file is on no cluster member that was checked.
func backupFileMissingResponse(unchecked []string) response.Response {
	if len(unchecked) > 0 {
		return response.Unavailable(fmt.Errorf("Backup file not found on any reachable cluster member (not checked: %s)", strings.Join(unchecked, ", ")))
	}

	return response.NotFound(errors.New("Backup file not found on any cluster member"))
}

// warnBackupFileUnchecked logs a deleted backup record whose file may remain on a cluster member that could not be checked.
func warnBackupFileUnchecked(projectName string, name string, unchecked []string) {
	if len(unchecked) == 0 {
		return
	}

	logger.Warn("Deleted backup record whose file may remain on a cluster member that could not be checked", logger.Ctx{"project": projectName, "backup": name, "members": strings.Join(unchecked, ", ")})
}
