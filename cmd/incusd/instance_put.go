package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"strings"

	"github.com/google/uuid"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/device/nictype"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/network"
	"github.com/lxc/incus/v7/internal/server/operations"
	projecthelpers "github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/state"
	localUtil "github.com/lxc/incus/v7/internal/server/util"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/units"
	"github.com/lxc/incus/v7/shared/util"
)

// swagger:operation PUT /1.0/instances/{name} instances instance_put
//
//	Update the instance
//
//	Updates the instance configuration or trigger a snapshot restore.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: path
//	    name: name
//	    description: Instance name
//	    type: string
//	    required: true
//	  - in: query
//	    name: project
//	    description: Project name
//	    type: string
//	    x-example: default
//	  - in: body
//	    name: instance
//	    description: Update request
//	    schema:
//	      $ref: "#/definitions/InstancePut"
//	responses:
//	  "202":
//	    $ref: "#/responses/Operation"
//	  "400":
//	    $ref: "#/responses/BadRequest"
//	  "403":
//	    $ref: "#/responses/Forbidden"
//	  "404":
//	    $ref: "#/responses/NotFound"
//	  "409":
//	    $ref: "#/responses/Conflict"
//	  "412":
//	    $ref: "#/responses/PreconditionFailed"
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func instancePut(d *Daemon, r *http.Request) response.Response {
	// Don't mess with instance while in setup mode.
	<-d.waitReady.Done()

	s := d.State()

	projectName := request.ProjectParam(r)

	// Get the container
	name, err := pathVar(r, "name")
	if err != nil {
		return response.SmartError(err)
	}

	if internalInstance.IsSnapshot(name) {
		return response.BadRequest(errors.New("Invalid instance name"))
	}

	// Handle requests targeted to a container on a different node
	resp, err := forwardedResponseIfInstanceIsRemote(s, r, projectName, name)
	if err != nil {
		return response.SmartError(err)
	}

	if resp != nil {
		return resp
	}

	// Parse the request before locking and loading the instance, so it can't be applied to an outdated copy.
	configRaw := api.InstancePut{}
	err = json.NewDecoder(r.Body).Decode(&configRaw)
	if err != nil {
		return response.BadRequest(err)
	}

	reverter := revert.New()
	defer reverter.Fail()

	unlock, err := instanceOperationLock(s.ShutdownCtx, projectName, name)
	if err != nil {
		return response.SmartError(err)
	}

	reverter.Add(func() {
		unlock()
	})

	inst, err := instance.LoadByProjectAndName(s, projectName, name)
	if err != nil {
		return response.SmartError(err)
	}

	// Validate the ETag
	err = localUtil.EtagCheck(r, inst.ETag())
	if err != nil {
		return response.PreconditionFailed(err)
	}

	architecture, err := osarch.ArchitectureID(configRaw.Architecture)
	if err != nil {
		architecture = 0
	}

	var do func(*operations.Operation) error
	var opType operationtype.Type
	if configRaw.Restore == "" {
		curProfiles := make([]string, 0, len(inst.Profiles()))
		for _, profile := range inst.Profiles() {
			curProfiles = append(curProfiles, profile.Name)
		}

		err = checkAttachedAccess(s, r, projectName, configRaw.Profiles, curProfiles, configRaw.Devices, inst.LocalDevices().CloneNative())
		if err != nil {
			return response.SmartError(err)
		}

		if configRaw.Config == nil {
			configRaw.Config = map[string]string{}
		}

		// Older clients send the host MAC addresses of the source after a refresh, a restricted project keeps the instance's own.
		if internalInstance.IsVolatileConfigRestricted(inst.Project(), inst.Type().ToAPI()) {
			isHostMAC := func(key string, _ string) bool {
				return strings.HasPrefix(key, internalInstance.ConfigVolatilePrefix) && strings.HasSuffix(key, ".hwaddr") && !internalInstance.IsSafeVolatileKey(key)
			}

			maps.DeleteFunc(configRaw.Config, isHostMAC)
			for key, value := range inst.LocalConfig() {
				if isHostMAC(key, value) {
					configRaw.Config[key] = value
				}
			}
		}

		// Check project limits.
		apiProfiles := make([]api.Profile, 0, len(configRaw.Profiles))
		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			profiles, err := cluster.GetProfilesIfEnabled(ctx, tx.Tx(), projectName, configRaw.Profiles)
			if err != nil {
				return err
			}

			profileConfigs, err := cluster.GetReferencedProfileConfigs(ctx, tx.Tx(), profiles)
			if err != nil {
				return err
			}

			profileDevices, err := cluster.GetReferencedProfileDevices(ctx, tx.Tx(), profiles)
			if err != nil {
				return err
			}

			for _, profile := range profiles {
				apiProfile, err := profile.ToAPI(ctx, tx.Tx(), profileConfigs, profileDevices)
				if err != nil {
					return err
				}

				apiProfiles = append(apiProfiles, *apiProfile)
			}

			return projecthelpers.AllowInstanceUpdateInPlace(tx, projectName, name, inst.ID(), configRaw)
		})
		if err != nil {
			return response.SmartError(err)
		}

		// Users of a restricted project can't change these keys themselves, so this comes after the check.
		newMAC := keepIdentityAfterRefresh(inst, configRaw.Config)

		// Update container configuration
		do = func(op *operations.Operation) error {
			inst.SetOperation(op)
			defer unlock()

			args := db.InstanceArgs{
				Architecture: architecture,
				Config:       configRaw.Config,
				Description:  configRaw.Description,
				Devices:      deviceConfig.NewDevices(configRaw.Devices),
				Ephemeral:    configRaw.Ephemeral,
				Profiles:     apiProfiles,
				Project:      projectName,
			}

			err = inst.Update(args, true)
			if err != nil {
				return err
			}

			localRefreshes.Delete(inst.ID())

			// Replace the DHCP entries with the source's MAC addresses, as after a snapshot restore.
			if newMAC {
				return network.UpdateDNSMasqStatic(s, "")
			}

			return nil
		}

		opType = operationtype.InstanceUpdate
	} else {
		// Snapshot Restore
		if configRaw.DiskOnly && configRaw.Stateful {
			return response.BadRequest(errors.New("Cannot use option disk_only and stateful together on snapshot restore"))
		}

		do = func(op *operations.Operation) error {
			defer unlock()

			return instanceSnapRestore(s, projectName, name, configRaw.Restore, configRaw.Stateful, configRaw.DiskOnly, op)
		}

		opType = operationtype.SnapshotRestore
	}

	resources := map[string][]api.URL{}
	resources["instances"] = []api.URL{*api.NewURL().Path(version.APIVersion, "instances", name)}

	op, err := operations.OperationCreate(s, projectName, operations.OperationClassTask, opType, resources, nil, do, nil, nil, r)
	if err != nil {
		return response.InternalError(err)
	}

	reverter.Success()
	return operations.OperationResponse(op)
}

// snapshotRestoreConfig returns the configuration that the instance has after the restore of a snapshot.
// A disk-only restore keeps the instance's own one, but its root disk can keep the size of the snapshot where that is larger.
func snapshotRestoreConfig(inst instance.Instance, source instance.Instance, diskOnly bool) api.InstancePut {
	kept := source
	if diskOnly {
		kept = inst
	}

	restored := api.InstancePut{
		Config:   kept.LocalConfig(),
		Devices:  kept.LocalDevices().CloneNative(),
		Profiles: make([]string, 0, len(kept.Profiles())),
	}

	for _, profile := range kept.Profiles() {
		restored.Profiles = append(restored.Profiles, profile.Name)
	}

	if !diskOnly {
		return restored
	}

	name, root, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
	if err != nil {
		return restored
	}

	_, sourceRoot, _ := internalInstance.GetRootDiskDevice(source.ExpandedDevices().CloneNative())
	for key, current := range map[string]string{"size": root["size"], "size.state": cmp.Or(root["size.state"], deviceConfig.DefaultVMBlockFilesystemSize)} {
		size, _ := units.ParseByteSizeString(current)
		sourceSize, _ := units.ParseByteSizeString(sourceRoot[key])
		if sourceSize > size {
			root[key] = sourceRoot[key]
			restored.Devices[name] = root
		}
	}

	return restored
}

// snapshotRestoreCheckRoutes checks that the OVN external routes a restore brings back aren't used by another instance.
func snapshotRestoreCheckRoutes(s *state.State, inst instance.Instance, source instance.Instance) error {
	oldDevices := inst.ExpandedDevices()

	for name, dev := range source.ExpandedDevices() {
		// A device the restore leaves as is can't add a conflict.
		if maps.Equal(oldDevices[name], dev) {
			continue
		}

		nicType, err := nictype.NICType(s, inst.Project().Name, dev)
		if err != nil || nicType != "ovn" {
			continue
		}

		var routes []*net.IPNet
		for _, key := range []string{"ipv4.routes.external", "ipv6.routes.external"} {
			if dev[key] == "" {
				continue
			}

			routes, err = network.SubnetParseAppend(routes, util.SplitNTrimSpace(dev[key], ",", -1, false)...)
			if err != nil {
				return fmt.Errorf("Device validation failed for %q: %w", name, err)
			}
		}

		if len(routes) == 0 {
			continue
		}

		networkProjectName, _, err := projecthelpers.NetworkProjectForName(s.DB.Cluster, inst.Project().Name, dev["network"])
		if err != nil {
			return fmt.Errorf("Failed loading network project name: %w", err)
		}

		n, err := network.LoadByName(s, networkProjectName, dev["network"])
		if err != nil {
			return fmt.Errorf("Failed loading network %q: %w", dev["network"], err)
		}

		ovnNet, ok := n.(interface {
			InstanceDevicePortValidateExternalRoutes(instanceProject api.Project, deviceInstance instance.Instance, deviceName string, externalRoutes []*net.IPNet) error
		})
		if !ok {
			continue
		}

		// The restore replaces all of the instance's NICs, so none of the current ones is a conflict.
		err = ovnNet.InstanceDevicePortValidateExternalRoutes(inst.Project(), inst, "", routes)
		if err != nil {
			return fmt.Errorf("Device validation failed for %q: %w", name, err)
		}
	}

	return nil
}

func instanceSnapRestore(s *state.State, projectName string, name string, snap string, stateful bool, diskOnly bool, op *operations.Operation) error {
	// Keep backups out of the whole restore, as the instance's own restore lock ends before it does.
	release, err := operationlock.ReserveSnapshotRestore(projectName, name)
	if err != nil {
		return err
	}

	defer release()

	// normalize snapshot name
	if !internalInstance.IsSnapshot(snap) {
		snap = name + internalInstance.SnapshotDelimiter + snap
	}

	// Only the instance's own snapshots can be restored.
	parentName, _, _ := api.GetParentAndSnapshotName(snap)
	if parentName != name {
		return fmt.Errorf("Snapshot %q doesn't belong to instance %q", snap, name)
	}

	// Lock the snapshot against its deletion, which holds the same lock.
	snapOp, err := operationlock.Create(projectName, snap, op, operationlock.ActionRestoreSource, false, false)
	if err != nil {
		return fmt.Errorf("Snapshot %q can't be restored: %w", snap, err)
	}

	defer snapOp.Done(nil)

	inst, err := loadReservedInstance(s, projectName, name)
	if err != nil {
		return err
	}

	inst.SetOperation(op)

	source, err := instance.LoadByProjectAndName(s, projectName, snap)
	if err != nil {
		switch {
		case response.IsNotFoundError(err):
			return fmt.Errorf("Snapshot %s does not exist", snap)
		default:
			return err
		}
	}

	source.SetOperation(op)

	// A snapshot of another instance, as a copy or an import has them, must not bring back that instance's identity.
	if !diskOnly && source.LocalConfig()["volatile.uuid"] != inst.LocalConfig()["volatile.uuid"] {
		maps.DeleteFunc(source.LocalConfig(), func(key string, _ string) bool { return internalInstance.IsVolatileInstanceKey(key) })

		for key, value := range inst.LocalConfig() {
			if internalInstance.IsVolatileIdentityKey(key) {
				source.LocalConfig()[key] = value
			}
		}
	}

	// Ensure the restored config doesn't violate project limits and restrictions, adjusting the volatile.* keys of a snapshot as needed.
	restored := snapshotRestoreConfig(inst, source, diskOnly)

	err = s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		return projecthelpers.AllowSnapshotRestore(tx, projectName, name, inst.ID(), restored)
	})
	if err != nil {
		return err
	}

	// Snapshot devices aren't validated on creation, so validate them before applying them to the instance.
	if !diskOnly {
		err = instance.ValidDevices(s, inst.Project(), inst.Type(), source.LocalDevices(), nil)
		if err != nil {
			return fmt.Errorf("Invalid devices: %w", err)
		}

		err = snapshotRestoreCheckRoutes(s, inst, source)
		if err != nil {
			return fmt.Errorf("Invalid devices: %w", err)
		}
	}

	// Generate a new `volatile.uuid.generation` to differentiate this instance restored from a snapshot from the original instance.
	source.LocalConfig()["volatile.uuid.generation"] = uuid.New().String()

	// Keep backups of the dependent volumes out too, before the instance is stopped or any of its volumes is restored.
	releaseVolumes, err := reserveCustomVolumeChange(dependentVolumeKeys(inst)...)
	if err != nil {
		return err
	}

	defer releaseVolumes()

	err = inst.Restore(source, stateful, diskOnly)
	if err != nil {
		return err
	}

	return nil
}
