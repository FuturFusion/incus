package main

import (
	"context"
	"maps"
	"path"
	"sync"
	"time"

	"github.com/google/uuid"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
)

// localRefreshWindow is how long after a refresh the update that clients send next is expected.
const localRefreshWindow = time.Minute

// localRefresh is a completed refresh of an instance from another one on this server or cluster.
type localRefresh struct {
	source map[string]string // Identity of the source.
}

// localRefreshes holds the last such refresh of each instance, by instance ID, until the instance's next update or the end of the window.
// Clients update a refreshed instance with the whole config of its source, which is only right for a replica on another server.
var localRefreshes sync.Map

// instanceIdentity returns the part of an instance's config that describes the instance rather than its data.
func instanceIdentity(config map[string]string) map[string]string {
	identity := map[string]string{}
	for key, value := range config {
		if key == "volatile.uuid.generation" || internalInstance.IsVolatileInstanceKey(key) {
			identity[key] = value
		}
	}

	return identity
}

// localRefreshSource returns the identity of the source of a refresh on this server or cluster, nil if the request isn't one of another instance.
func localRefreshSource(source instance.Instance, projectName string, req *api.InstancesPost) map[string]string {
	if !req.Source.Refresh || source.IsSnapshot() || (source.Project().Name == projectName && source.Name() == req.Name) {
		return nil
	}

	return instanceIdentity(source.LocalConfig())
}

// dropSourceIdentity removes the source's identity from the config of a new replica, leaving values given by the user.
func dropSourceIdentity(config map[string]string, source map[string]string) {
	maps.DeleteFunc(config, func(key string, value string) bool {
		sourceValue, ok := source[key]

		return ok && value == sourceValue
	})
}

// recordRefresh announces the client's update after a refresh, source is nil if the source isn't on this server or cluster.
func recordRefresh(inst instance.Instance, source map[string]string) {
	instID := inst.ID()
	if source == nil {
		localRefreshes.Delete(instID)
		return
	}

	refresh := &localRefresh{source: source}
	localRefreshes.Store(instID, refresh)
	time.AfterFunc(localRefreshWindow, func() { localRefreshes.CompareAndDelete(instID, refresh) })
}

// keepIdentityAfterRefresh puts the instance's own identity in the place of its source's in the client's update after a local refresh.
// What the instance shared with its source is replaced, the returned value tells whether that was a MAC address.
func keepIdentityAfterRefresh(inst instance.Instance, config map[string]string) bool {
	entry, _ := localRefreshes.Load(inst.ID())
	refresh, ok := entry.(*localRefresh)
	if !ok {
		return false
	}

	own := instanceIdentity(inst.LocalConfig())
	newMAC := false
	newUUID := uuid.New().String()
	for key, sourceValue := range refresh.source {
		value, ok := config[key]
		if !ok || value != sourceValue {
			continue
		}

		ownValue, ok := own[key]
		if !ok {
			delete(config, key)
			continue
		}

		if ownValue != sourceValue {
			config[key] = ownValue
			continue
		}

		switch key {
		case "volatile.uuid", "volatile.uuid.generation":
			config[key] = newUUID
		case "volatile.cloud-init.instance-id":
			config[key] = uuid.New().String()
		default:
			delete(config, key)
			newMAC = newMAC || internalInstance.IsVolatileIdentityKey(key)
		}
	}

	// The source's config lacks what only the instance has.
	for key, value := range own {
		_, inSource := refresh.source[key]
		_, inUpdate := config[key]
		if !inSource && !inUpdate && (key == "volatile.uuid.generation" || internalInstance.IsVolatileIdentityKey(key)) {
			config[key] = value
		}
	}

	return newMAC
}

// isOwnOperation returns whether the URL is that of an operation running on this server or cluster.
func isOwnOperation(ctx context.Context, s *state.State, operationURL string) (bool, error) {
	opUUID := path.Base(operationURL)
	var ops []cluster.Operation
	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		ops, err = cluster.GetOperations(ctx, tx.Tx(), cluster.OperationFilter{UUID: &opUUID})

		return err
	})

	return len(ops) > 0, err
}
