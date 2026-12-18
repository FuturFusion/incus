package backup

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	incus "github.com/lxc/incus/v7/client"
	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// fileHolderProbeTimeout bounds the wait for one member's answer to a holder probe.
const fileHolderProbeTimeout = 10 * time.Second

// FileHolder asks every other cluster member whether it holds a stored backup's file, and returns the one holder's client or the members that could not be checked.
func FileHolder(ctx context.Context, s *state.State, probeURL string, connect func(address string) (incus.InstanceServer, error)) (incus.InstanceServer, []string, error) {
	var members []db.NodeInfo

	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		members, err = tx.GetNodes(ctx)

		return err
	})
	if err != nil {
		return nil, nil, fmt.Errorf("Failed getting cluster members: %w", err)
	}

	var holder incus.InstanceServer
	var holders []string
	var unchecked []string

	for _, member := range members {
		if member.Name == s.ServerName {
			continue
		}

		if member.IsOffline(s.GlobalConfig.OfflineThreshold()) {
			unchecked = append(unchecked, member.Name)
			continue
		}

		client, err := connect(member.Address)
		if err != nil {
			unchecked = append(unchecked, member.Name)
			continue
		}

		holds, err := probeFileHolder(ctx, client, probeURL)
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil, ctx.Err()
			}

			unchecked = append(unchecked, member.Name)
			continue
		}

		if holds {
			holder = client
			holders = append(holders, member.Name)
		}
	}

	// A second copy is a stale archive left by an earlier delete: refuse rather than pick one.
	if len(holders) > 1 {
		return nil, nil, api.StatusErrorf(http.StatusConflict, "Backup file found on more than one cluster member: %s", strings.Join(holders, ", "))
	}

	if holder != nil {
		return holder, nil, nil
	}

	return nil, unchecked, ctx.Err()
}

// probeFileHolder asks one member whether it holds a stored backup's file.
func probeFileHolder(ctx context.Context, client incus.InstanceServer, probeURL string) (bool, error) {
	info, err := client.GetConnectionInfo()
	if err != nil {
		return false, err
	}

	httpClient, err := client.GetHTTPClient()
	if err != nil {
		return false, err
	}

	ctx, cancel := context.WithTimeout(ctx, fileHolderProbeTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, info.Addresses[0]+probeURL, nil)
	if err != nil {
		return false, err
	}

	req.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)

	resp, err := httpClient.Do(req)
	if err != nil {
		return false, err
	}

	_ = resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	}

	return false, fmt.Errorf("Unexpected status code %d", resp.StatusCode)
}
