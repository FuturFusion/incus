package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"

	petname "github.com/dustinkirkland/golang-petname"
	"github.com/gorilla/websocket"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	internalIO "github.com/lxc/incus/v7/internal/io"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	"github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/db/operationtype"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/lifecycle"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	"github.com/lxc/incus/v7/internal/server/scriptlet"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/internal/version"
	"github.com/lxc/incus/v7/shared/api"
	apiScriptlet "github.com/lxc/incus/v7/shared/api/scriptlet"
	"github.com/lxc/incus/v7/shared/archive"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
	"github.com/lxc/incus/v7/shared/revert"
	"github.com/lxc/incus/v7/shared/util"
)

func ensureDownloadedImageFitWithinBudget(ctx context.Context, s *state.State, r *http.Request, op *operations.Operation, p api.Project, imgAlias string, source api.InstanceSource, imgType string) (*api.Image, error) {
	var autoUpdate bool
	var err error
	if p.Config["images.auto_update_cached"] != "" {
		autoUpdate = util.IsTrue(p.Config["images.auto_update_cached"])
	} else {
		autoUpdate = s.GlobalConfig.ImagesAutoUpdateCached()
	}

	var budget int64
	err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		budget, err = project.GetImageSpaceBudget(tx, p.Name)
		return err
	})
	if err != nil {
		return nil, err
	}

	imgDownloaded, created, err := imageDownload(ctx, r, s, op, &imageDownloadArgs{
		Server:       source.Server,
		Protocol:     source.Protocol,
		Certificate:  source.Certificate,
		Secret:       source.Secret,
		Alias:        imgAlias,
		SetCached:    true,
		Type:         imgType,
		AutoUpdate:   autoUpdate,
		Public:       false,
		PreferCached: true,
		ProjectName:  p.Name,
		Budget:       budget,
	})
	if err != nil {
		return nil, err
	}

	if created {
		// Add the image to the authorizer, under the project that holds it.
		imageProjectName := project.ImageProjectFromRecord(&p)
		err = s.Authorizer.AddImage(s.ShutdownCtx, imageProjectName, imgDownloaded.Fingerprint)
		if err != nil {
			logger.Error("Failed to add image to authorizer", logger.Ctx{"fingerprint": imgDownloaded.Fingerprint, "project": imageProjectName, "error": err})
		}

		s.Events.SendLifecycle(p.Name, lifecycle.ImageCreated.Event(imgDownloaded.Fingerprint, p.Name, op.Requestor(), logger.Ctx{"type": imgDownloaded.Type}))
	}

	return imgDownloaded, nil
}

func createFromImage(s *state.State, r *http.Request, p api.Project, profiles []api.Profile, img *api.Image, imgAlias string, req *api.InstancesPost) response.Response {
	if s.ServerClustered && s.DB.Cluster.LocalNodeIsEvacuated() {
		return response.Forbidden(errors.New("Cluster member is evacuated"))
	}

	dbType, err := instancetype.New(string(req.Type))
	if err != nil {
		return response.BadRequest(err)
	}

	run := func(op *operations.Operation) error {
		devices := deviceConfig.NewDevices(req.Devices)

		args := db.InstanceArgs{
			Project:     p.Name,
			Config:      req.Config,
			Type:        dbType,
			Description: req.Description,
			Devices:     deviceConfig.ApplyDeviceInitialValues(devices, profiles),
			Ephemeral:   req.Ephemeral,
			Name:        req.Name,
			Profiles:    profiles,
		}

		if req.Source.Server != "" {
			img, err = ensureDownloadedImageFitWithinBudget(context.TODO(), s, r, op, p, imgAlias, req.Source, string(req.Type))
			if err != nil {
				return err
			}
		} else if img != nil {
			err := ensureImageIsLocallyAvailable(context.TODO(), s, r, img, args.Project)
			if err != nil {
				return err
			}
		} else {
			return errors.New("Image not provided for instance creation")
		}

		args.Architecture, err = osarch.ArchitectureID(img.Architecture)
		if err != nil {
			return err
		}

		// Actually create the instance.
		err = instanceCreateFromImage(context.TODO(), s, img, args, op)
		if err != nil {
			return err
		}

		return instanceCreateFinish(s, req, args, op)
	}

	resources := map[string][]api.URL{}
	resources["instances"] = []api.URL{*api.NewURL().Path(version.APIVersion, "instances", req.Name)}

	op, err := operations.OperationCreate(s, p.Name, operations.OperationClassTask, operationtype.InstanceCreate, resources, nil, run, nil, nil, r)
	if err != nil {
		return response.InternalError(err)
	}

	return operations.OperationResponse(op)
}

func createFromNone(s *state.State, r *http.Request, projectName string, profiles []api.Profile, req *api.InstancesPost) response.Response {
	if s.ServerClustered && s.DB.Cluster.LocalNodeIsEvacuated() {
		return response.Forbidden(errors.New("Cluster member is evacuated"))
	}

	dbType, err := instancetype.New(string(req.Type))
	if err != nil {
		return response.BadRequest(err)
	}

	devices := deviceConfig.NewDevices(req.Devices)

	args := db.InstanceArgs{
		Project:     projectName,
		Config:      req.Config,
		Type:        dbType,
		Description: req.Description,
		Devices:     deviceConfig.ApplyDeviceInitialValues(devices, profiles),
		Ephemeral:   req.Ephemeral,
		Name:        req.Name,
		Profiles:    profiles,
	}

	if req.Architecture != "" {
		architecture, err := osarch.ArchitectureID(req.Architecture)
		if err != nil {
			return response.InternalError(err)
		}

		args.Architecture = architecture
	}

	run := func(op *operations.Operation) error {
		// Actually create the instance.
		_, err := instanceCreateAsEmpty(s, args, op)
		if err != nil {
			return err
		}

		return instanceCreateFinish(s, req, args, op)
	}

	resources := map[string][]api.URL{}
	resources["instances"] = []api.URL{*api.NewURL().Path(version.APIVersion, "instances", req.Name)}

	op, err := operations.OperationCreate(s, projectName, operations.OperationClassTask, operationtype.InstanceCreate, resources, nil, run, nil, nil, r)
	if err != nil {
		return response.InternalError(err)
	}

	return operations.OperationResponse(op)
}

// migrationClusterMoveSource returns the source instance name if the request is an internal cluster move.
func migrationClusterMoveSource(r *http.Request, req *api.InstancesPost) string {
	if r == nil || !isClusterNotification(r) {
		return ""
	}

	// Requests forwarded for a client also come as notifications, but carry the client's protocol.
	forwardedProtocol, ok := r.Context().Value(request.CtxForwardedProtocol).(string)
	if !ok || forwardedProtocol != "" {
		return ""
	}

	return req.Source.Source
}

// checkDependentVolumesAccess checks that the requestor may create custom volumes for an instance in the project.
func checkDependentVolumesAccess(s *state.State, r *http.Request, projectName string) error {
	volProjectName, err := project.StorageVolumeProject(s.DB.Cluster, projectName, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	// Access to the instance's own project was checked already.
	if volProjectName == projectName {
		return nil
	}

	// Authorize against the project the volumes are actually created in.
	return s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectProject(volProjectName), auth.EntitlementCanCreateStorageVolumes)
}

// migrationBaseImageAllowed returns whether the requestor may view the base image of a migrated instance.
func migrationBaseImageAllowed(ctx context.Context, s *state.State, r *http.Request, inst instance.Instance) (bool, error) {
	fingerprint := inst.ExpandedConfig()["volatile.base_image"]
	if fingerprint == "" {
		return false, nil
	}

	projectName := inst.Project().Name

	var img *api.Image

	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		_, img, err = tx.GetImage(ctx, fingerprint, dbCluster.ImageFilter{Project: &projectName})

		return err
	})
	if err != nil {
		if response.IsNotFoundError(err) {
			return false, nil
		}

		return false, err
	}

	if img.Public {
		return true, nil
	}

	err = s.Authorizer.CheckPermission(ctx, r, auth.ObjectImage(projectName, img.Fingerprint), auth.EntitlementCanView)
	if err != nil {
		if auth.IsDenied(err) {
			return false, nil
		}

		return false, err
	}

	return true, nil
}

func createFromMigration(ctx context.Context, s *state.State, r *http.Request, projectName string, profiles []api.Profile, req *api.InstancesPost) response.Response {
	return createFromMigrationSource(ctx, s, r, projectName, profiles, req, false, nil)
}

// createFromMigrationSource receives an instance. An internal request is a cluster copy, checked already and only kept for its requestor.
// localSource is the identity of a refresh's source known to be on this server or cluster.
func createFromMigrationSource(ctx context.Context, s *state.State, r *http.Request, projectName string, profiles []api.Profile, req *api.InstancesPost, internal bool, localSource map[string]string) response.Response {
	if s.ServerClustered && !internal && r.Context().Value(request.CtxProtocol) != "cluster" && s.DB.Cluster.LocalNodeIsEvacuated() {
		return response.Forbidden(errors.New("Cluster member is evacuated"))
	}

	// Validate migration mode.
	if req.Source.Mode != "pull" && req.Source.Mode != "push" {
		return response.NotImplemented(fmt.Errorf("Mode %q not implemented", req.Source.Mode))
	}

	// Parse the architecture name
	architecture, err := osarch.ArchitectureID(req.Architecture)
	if err != nil {
		return response.BadRequest(err)
	}

	dbType, err := instancetype.New(string(req.Type))
	if err != nil {
		return response.BadRequest(err)
	}

	if dbType != instancetype.Container && dbType != instancetype.VM {
		return response.BadRequest(fmt.Errorf("Instance type not supported %q", req.Type))
	}

	// Prepare the instance creation request.
	args := db.InstanceArgs{
		Project:      projectName,
		Architecture: architecture,
		BaseImage:    req.Source.BaseImage,
		Config:       req.Config,
		Type:         dbType,
		Devices:      deviceConfig.NewDevices(req.Devices),
		Description:  req.Description,
		Ephemeral:    req.Ephemeral,
		Name:         req.Name,
		Profiles:     profiles,
		Stateful:     req.Stateful,
	}

	var inst instance.Instance
	var instOp *operationlock.InstanceOperation
	var cleanup revert.Hook

	// Decide if this is an internal cluster move request.
	clusterMoveSourceName := ""
	if !internal {
		clusterMoveSourceName = migrationClusterMoveSource(r, req)
	}

	// Later transfers of the same move are refreshes.
	if clusterMoveSourceName != "" && !req.Source.Refresh {
		noteInstanceArrival(projectName, clusterMoveSourceName)
	}

	// A same-name cluster move keeps the instance's records, its snapshots included.
	sameNameMove := clusterMoveSourceName != "" && clusterMoveSourceName == req.Name

	// A missing target turns the refresh into a creation below.
	clientRefresh := req.Source.Refresh && clusterMoveSourceName == ""

	// A client that has this server or cluster as two remotes lets it pull from its own operation.
	if clientRefresh && !internal && req.Source.Mode == "pull" {
		local, err := isOwnOperation(ctx, s, req.Source.Operation)
		if err != nil {
			return response.SmartError(err)
		}

		if local {
			localSource = instanceIdentity(req.Config)
			dropSourceIdentity(req.Config, localSource)
		}
	}

	// Early check for refresh and cluster same name move to check instance exists.
	if req.Source.Refresh || sameNameMove {
		inst, err = instance.LoadByProjectAndName(s, projectName, req.Name)
		if err != nil {
			if !response.IsNotFoundError(err) {
				return response.SmartError(err)
			}

			if clusterMoveSourceName != "" {
				// Cluster move doesn't allow renaming as part of migration so fail here.
				return response.SmartError(errors.New("Cluster move doesn't allow renaming"))
			}

			req.Source.Refresh = false
		}
	}

	// Refuse to migrate onto an existing instance of a different type.
	if inst != nil && inst.Type() != dbType {
		return response.Conflict(fmt.Errorf("Instance %q already exists with a different type", req.Name))
	}

	var storagePool string

	if inst != nil && clusterMoveSourceName == "" {
		// An ordinary refresh receives into the existing instance's own volume, so it keeps that pool.
		storagePool, err = inst.StoragePool()
		if err != nil {
			return response.SmartError(err)
		}
	} else {
		requestPool, storagePoolProfile, localRootDiskDeviceKey, localRootDiskDevice, resp := instanceFindStoragePool(ctx, s, projectName, req)
		if resp != nil {
			return resp
		}

		storagePool = requestPool
		if storagePool == "" {
			return response.BadRequest(errors.New("Can't find a storage pool for the instance to use"))
		}

		if localRootDiskDeviceKey == "" && storagePoolProfile == "" {
			// Give the container it's own local root disk device with a pool property.
			rootDev := map[string]string{}
			rootDev["type"] = "disk"
			rootDev["path"] = "/"
			rootDev["pool"] = storagePool
			if args.Devices == nil {
				args.Devices = deviceConfig.Devices{}
			}

			// Do not overwrite an existing device named "root".
			rootDevName := "root"
			for i := range 100 {
				if args.Devices[rootDevName] == nil {
					break
				}

				rootDevName = fmt.Sprintf("root%d", i)
				continue
			}

			args.Devices[rootDevName] = rootDev
		} else if localRootDiskDeviceKey != "" && localRootDiskDevice["pool"] == "" {
			args.Devices[localRootDiskDeviceKey]["pool"] = storagePool
		}
	}

	reverter := revert.New()
	defer reverter.Fail()

	instanceOnly := req.Source.InstanceOnly
	releaseRefresh := func() {}

	if inst == nil {
		_, err := storagePools.LoadByName(s, storagePool)
		if err != nil {
			return response.InternalError(err)
		}

		// Create the instance DB record for main instance.
		// Note: At this stage we do not yet know if snapshots are going to be received and so we cannot
		// create their DB records. This will be done if needed in the migrationSink.do() function called
		// as part of the operation below.
		inst, instOp, cleanup, err = instance.CreateInternal(s, args, nil, true, false, true)
		if err != nil {
			return response.InternalError(fmt.Errorf("Failed creating instance record: %w", err))
		}

		reverter.Add(cleanup)
	} else {
		// Keep backups out of the whole refresh, as the instance's own lock ends before it does.
		if req.Source.Refresh && !sameNameMove {
			releaseRefresh, err = operationlock.ReserveRefresh(inst.Project().Name, inst.Name())
			if err != nil {
				return response.SmartError(fmt.Errorf("Failed getting exclusive access to instance: %w", err))
			}

			reverter.Add(releaseRefresh)

			// The refresh also writes the instance's dependent volumes, so none of them may be backed up or changed meanwhile.
			releaseVolumes, err := reserveDependentVolumesRefresh(s, inst.Project().Name, inst.Name())
			if err != nil {
				return response.SmartError(fmt.Errorf("Failed getting exclusive access to instance: %w", err))
			}

			previousRelease := releaseRefresh
			releaseRefresh = func() {
				releaseVolumes()
				previousRelease()
			}

			reverter.Add(releaseVolumes)
		}

		instOp, err = inst.LockExclusive()
		if err != nil {
			return response.SmartError(fmt.Errorf("Failed getting exclusive access to instance: %w", err))
		}
	}

	reverter.Add(func() { instOp.Done(err) })

	push := false
	var dialer *websocket.Dialer

	if req.Source.Mode == "push" {
		push = true
	} else {
		dialer, err = setupWebsocketDialer(req.Source.Certificate)
		if err != nil {
			return response.SmartError(fmt.Errorf("Failed setting up websocket dialer for migration sink connections: %w", err))
		}
	}

	// An ordinary refresh receives into the target's existing dependent disks as they are, the request only adds new ones.
	refreshExisting := req.Source.Refresh && clusterMoveSourceName == ""

	// Override existing devices with values provided in the request.
	devs := inst.LocalDevices().CloneNative()

	// The receivers read the dependent disks from the local devices, so a refreshed disk from a profile gets an entry for the receive only.
	var receiveOnly []string
	if refreshExisting {
		err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
			if devs[dev.Name] == nil {
				devs[dev.Name] = maps.Clone(dev.Config)
				receiveOnly = append(receiveOnly, dev.Name)
			}

			return nil
		})
		if err != nil {
			return response.InternalError(err)
		}
	}

	// The snapshot disks of a same-name move follow each dependent volume to where it's received.
	movedVolumes := &instance.DiskVolumeMap{}
	volumesMoved := false

	if req.Devices != nil {
		if !refreshExisting {
			err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
				received := dev.Config
				reqDevice, ok := req.Devices[dev.Name]
				if ok {
					// A disk from a profile gets a local device for the override.
					if devs[dev.Name] == nil {
						devs[dev.Name] = maps.Clone(dev.Config)
					}

					maps.Copy(devs[dev.Name], reqDevice)
					received = devs[dev.Name]
				}

				if sameNameMove {
					oldVolName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
					newVolName, _ := internalInstance.SplitVolumeSource(received["source"])
					oldVol := instance.DiskVolume{Pool: dev.Config["pool"], Name: oldVolName}
					newVol := instance.DiskVolume{Pool: received["pool"], Name: newVolName}

					// Unchanged volumes are mapped too, so a volume two devices take to different places stays unmapped.
					movedVolumes.Add(oldVol, newVol)
					if newVol != oldVol {
						volumesMoved = true
					}
				}

				return nil
			})
			if err != nil {
				return response.InternalError(err)
			}
		}

		// A refresh receives the dependent disks the target doesn't have yet where the request puts them.
		if refreshExisting {
			added := false
			targetDevices := inst.ExpandedDevices()
			for devName, reqDevice := range req.Devices {
				if reqDevice["type"] != "disk" || util.IsFalseOrEmpty(reqDevice["dependent"]) || reqDevice["path"] == "/" || reqDevice["pool"] == "" {
					continue
				}

				_, ok := targetDevices[devName]
				if ok {
					continue
				}

				devs[devName] = maps.Clone(reqDevice)
				added = true
			}

			// Check the project restrictions and limits for the added disks, before any data is received.
			if added {
				newDevices := maps.Clone(devs)
				for _, devName := range receiveOnly {
					delete(newDevices, devName)
				}

				profileNames := make([]string, 0, len(inst.Profiles()))
				for _, profile := range inst.Profiles() {
					profileNames = append(profileNames, profile.Name)
				}

				err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return project.AllowInstanceUpdateInPlace(tx, inst.Project().Name, inst.Name(), inst.ID(), api.InstancePut{
						Config:   inst.LocalConfig(),
						Devices:  newDevices,
						Profiles: profileNames,
					})
				})
				if err != nil {
					return response.SmartError(err)
				}
			}
		}
	}

	// Update devices for the target instance without saving changes to the database,
	// as the same instance is still being used by the source.
	err = inst.UpdateDevices(deviceConfig.NewDevices(devs))
	if err != nil {
		return response.InternalError(fmt.Errorf("Failed to update instance %q: %w", inst.Name(), err))
	}

	// The source picks the dependent volumes, so record whether the requestor may create any.
	// An internal request is a cluster copy, which createFromCopy has checked already.
	allowDependentVolumes := true
	if !internal {
		err = checkDependentVolumesAccess(s, r, projectName)
		if err != nil && !auth.IsDenied(err) {
			return response.SmartError(err)
		}

		allowDependentVolumes = err == nil
	}

	// The base image is unpacked ahead of an rsync transfer, so record whether the requestor may view it.
	allowBaseImage := true
	if !internal {
		allowBaseImage, err = migrationBaseImageAllowed(ctx, s, r, inst)
		if err != nil {
			return response.SmartError(err)
		}
	}

	migrationArgs := migrationSinkArgs{
		URL:                   req.Source.Operation,
		Dialer:                dialer,
		Instance:              inst,
		Secrets:               req.Source.Websockets,
		Push:                  push,
		Live:                  req.Source.Live,
		InstanceOnly:          instanceOnly,
		ClusterMoveSourceName: clusterMoveSourceName,
		Refresh:               req.Source.Refresh,
		RefreshExcludeOlder:   req.Source.RefreshExcludeOlder,
		AllowDependentVolumes: allowDependentVolumes,
		AllowBaseImage:        allowBaseImage,
		StoragePool:           storagePool,
	}

	// Check if the pool is changing at all.
	if !internal && isClusterNotification(r) && inst != nil {
		_, currentPool, _ := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
		if currentPool["pool"] == storagePool {
			migrationArgs.StoragePool = ""
		}
	}

	// A cluster move on unchanged shared storage is handed over even if this side fails, so its guest must keep running.
	keepRunningOnFailure := false
	if clusterMoveSourceName != "" && migrationArgs.StoragePool == "" {
		pool, err := storagePools.LoadByName(s, storagePool)
		if err == nil {
			keepRunningOnFailure = pool.Driver().Info().Remote
		}
	}

	sink, err := newMigrationSink(&migrationArgs)
	if err != nil {
		return response.InternalError(err)
	}

	// Copy reverter so far so we can use it inside run after this function has finished.
	runReverter := reverter.Clone()

	run := func(op *operations.Operation) (retErr error) {
		// A stop while receiving, including the cleanup of a failed start, must not delete the instance; released last.
		releaseStop := operationlock.ReserveMigrationStop(inst.Project().Name, inst.Name())
		defer releaseStop()

		defer releaseRefresh()

		defer runReverter.Fail()

		// Cleared once the migration itself is complete, a later start request has its own outcome.
		stopOnFailure := true

		sink.instance.SetOperation(op)

		// And finally run the migration.
		err = sink.do(instOp)

		// Skip creation rollback once a live VM may have run on the target.
		if migrationArgs.Live && inst.Type() == instancetype.VM && (err == nil || errors.Is(err, instance.ErrMigrationTargetExecutionCommitted)) {
			runReverter.Success()

			defer func() {
				if retErr == nil {
					return
				}

				if !errors.Is(retErr, instance.ErrMigrationTargetExecutionCommitted) {
					retErr = fmt.Errorf("%w: %w", instance.ErrMigrationTargetExecutionCommitted, retErr)
				}

				// A failed migration must not leave its guest running here; the receive's stop scope keeps an ephemeral instance.
				if stopOnFailure && !keepRunningOnFailure && inst.IsRunning() {
					stopErr := inst.Stop(false)
					if stopErr != nil {
						logger.Warn("Failed stopping migration target after receive failure", logger.Ctx{
							"project":  inst.Project().Name,
							"instance": inst.Name(),
							"err":      stopErr,
						})
					}
				}
			}()
		}

		if err != nil {
			err = fmt.Errorf("Error transferring instance data: %w", err)
			instOp.Done(err) // Complete operation that was created earlier, to release lock.

			return err
		}

		// Reconcile saved state after a completed non-live refresh.
		if migrationArgs.Refresh && !migrationArgs.Live {
			_, err = instanceRefreshState(s, inst, args)
			if err != nil {
				instOp.Done(err)

				return err
			}
		}

		instOp.Done(nil) // Complete operation that was created earlier, to release lock.

		if migrationArgs.StoragePool != "" || req.Devices != nil {
			// Update root device for the instance if needed.
			updateNeeded := false

			devs := inst.LocalDevices().CloneNative()
			rootDevKey, _, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
			if err != nil {
				if !errors.Is(err, internalInstance.ErrNoRootDisk) {
					return err
				}

				rootDev := map[string]string{}
				rootDev["type"] = "disk"
				rootDev["path"] = "/"
				rootDev["pool"] = storagePool

				devs["root"] = rootDev

				updateNeeded = true
			} else {
				// Copy the device if not a local device.
				_, ok := devs[rootDevKey]
				if !ok {
					devs[rootDevKey] = inst.ExpandedDevices().CloneNative()[rootDevKey]
				}

				// Apply the override.
				if devs[rootDevKey]["pool"] != storagePool {
					devs[rootDevKey]["pool"] = storagePool
					updateNeeded = true
				}
			}

			if req.Devices != nil {
				err = inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
					updateNeeded = true
					reqDevice, ok := req.Devices[dev.Name]
					if !ok || refreshExisting {
						return nil
					}

					if devs[dev.Name] == nil {
						devs[dev.Name] = maps.Clone(dev.Config)
					}

					maps.Copy(devs[dev.Name], reqDevice)

					return nil
				})
				if err != nil {
					return err
				}

				// On a cluster move onto a differently named instance, as done by near-live
				// migration, dependent volumes on shared storage aren't transferred, they're taken
				// over from the source once its last transfer has landed. That's when their devices
				// appear in the request. A same-name move needs none of this as the devices already
				// belong to the very record being received into.
				if clusterMoveSourceName != "" && clusterMoveSourceName != req.Name {
					for devName, devConfig := range req.Devices {
						if devConfig["type"] != "disk" || util.IsFalseOrEmpty(devConfig["dependent"]) || devConfig["path"] == "/" || devConfig["pool"] == "" {
							continue
						}

						_, ok := devs[devName]
						if ok {
							continue
						}

						devs[devName] = devConfig
						updateNeeded = true
					}
				}
			}

			// The entries made for the receive only don't belong in the record.
			for _, devName := range receiveOnly {
				delete(devs, devName)
			}

			// A same-name move keeps the snapshot records, so their disks follow the volumes it moved.
			type snapshotDevices struct {
				id      int
				name    string
				devices map[string]dbCluster.Device
			}

			var snapshotUpdates []snapshotDevices
			rootPoolMoved := sameNameMove && migrationArgs.StoragePool != ""
			if volumesMoved || rootPoolMoved {
				snapshots, err := inst.Snapshots()
				if err != nil {
					return err
				}

				for _, snap := range snapshots {
					snapDevices := snap.LocalDevices().Clone()
					changed := movedVolumes.Remap(snapDevices)

					// The snapshot's root follows the instance's to its new pool.
					if rootPoolMoved {
						rootKey, root, err := internalInstance.GetRootDiskDevice(snap.ExpandedDevices().CloneNative())
						if err == nil && root["pool"] != storagePool {
							root["pool"] = storagePool
							snapDevices[rootKey] = root
							changed = true
						}
					}

					if !changed {
						continue
					}

					devices, err := dbCluster.APIToDevices(snapDevices.CloneNative())
					if err != nil {
						return fmt.Errorf("Failed converting devices of instance snapshot %q: %w", snap.Name(), err)
					}

					snapshotUpdates = append(snapshotUpdates, snapshotDevices{id: snap.ID(), name: snap.Name(), devices: devices})
					updateNeeded = true
				}
			}

			if updateNeeded {
				devices, err := dbCluster.APIToDevices(devs)
				if err != nil {
					return err
				}

				err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					id, err := dbCluster.GetInstanceID(ctx, tx.Tx(), inst.Project().Name, inst.Name())
					if err != nil {
						return fmt.Errorf("Failed to get ID of moved instance: %w", err)
					}

					err = dbCluster.UpdateInstanceDevices(ctx, tx.Tx(), int64(id), devices)
					if err != nil {
						return err
					}

					for _, snapshot := range snapshotUpdates {
						err = dbCluster.UpdateDevices(ctx, tx.Tx(), "instances_snapshots", "instance_snapshot", snapshot.id, snapshot.devices)
						if err != nil {
							return fmt.Errorf("Failed updating devices of instance snapshot %q: %w", snapshot.name, err)
						}
					}

					return nil
				})
				if err != nil {
					return err
				}
			}

			// A move between shared pools receives no backup file and writes none before the devices are recorded.
			if rootPoolMoved {
				logger.WarnOnError(func() error {
					movedInst, err := instance.LoadByProjectAndName(s, inst.Project().Name, inst.Name())
					if err != nil {
						return err
					}

					return movedInst.UpdateBackupFile()
				}, "Failed writing the backup file of the moved instance", logger.Ctx{"project": inst.Project().Name, "instance": inst.Name()})
			}
		}

		runReverter.Success()
		stopOnFailure = false

		// The refresh is complete, and a snapshot at the start would be refused during it.
		releaseRefresh()

		err = instanceCreateFinish(s, req, args, op)
		if err != nil {
			return err
		}

		if clientRefresh {
			recordRefresh(inst, localSource)
		}

		return nil
	}

	resources := map[string][]api.URL{}
	resources["instances"] = []api.URL{*api.NewURL().Path(version.APIVersion, "instances", req.Name)}

	var op *operations.Operation
	if push {
		op, err = operations.OperationCreate(s, projectName, operations.OperationClassWebsocket, operationtype.InstanceCreate, resources, sink.Metadata(), run, sink.Cancel, sink.Connect, r)
		if err != nil {
			return response.InternalError(err)
		}
	} else {
		// A cluster move is finished or failed by its source, whose requestor may lack the right to create instances here.
		cancel := sink.Cancel
		if clusterMoveSourceName != "" {
			cancel = nil
		}

		op, err = operations.OperationCreate(s, projectName, operations.OperationClassTask, operationtype.InstanceCreate, resources, nil, run, cancel, nil, r)
		if err != nil {
			return response.InternalError(err)
		}
	}

	reverter.Success()
	return operations.OperationResponse(op)
}

// checkCopiedVolumesAccess checks that the caller may create the dependent volumes that a copy or move brings along.
// It returns the other devices, whose volumes already exist and need the access of any attached volume.
func checkCopiedVolumesAccess(s *state.State, r *http.Request, projectName string, devices map[string]map[string]string) (map[string]map[string]string, error) {
	existing := make(map[string]map[string]string, len(devices))
	createsVolume := false

	volProject, err := project.StorageVolumeProject(s.DB.Cluster, projectName, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return nil, err
	}

	for name, dev := range devices {
		if dev["type"] != "disk" || util.IsFalseOrEmpty(dev["dependent"]) || dev["path"] == "/" || dev["pool"] == "" || dev["source"] == "" {
			existing[name] = dev
			continue
		}

		volName, _ := internalInstance.SplitVolumeSource(dev["source"])

		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			poolID, err := tx.GetStoragePoolID(ctx, dev["pool"])
			if err != nil {
				return err
			}

			_, err = tx.GetStoragePoolVolume(ctx, poolID, volProject, db.StoragePoolVolumeTypeCustom, volName, false)

			return err
		})
		if response.IsNotFoundError(err) {
			createsVolume = true
			continue
		}

		// A name found on more than one member exists too.
		if err != nil && !api.StatusErrorCheck(err, http.StatusConflict) {
			return nil, err
		}

		existing[name] = dev
	}

	if createsVolume {
		err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectProject(volProject), auth.EntitlementCanCreateStorageVolumes)
		if err != nil {
			return nil, err
		}
	}

	return existing, nil
}

// validateDependentVolumes validates dependent volumes during copy.
func validateDependentVolumes(s *state.State, source instance.Instance, targetProject string, req *api.InstancesPost) error {
	srcVolProject, err := project.StorageVolumeProject(s.DB.Cluster, source.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	dstVolProject, err := project.StorageVolumeProject(s.DB.Cluster, targetProject, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	// Volume names can't collide when the two projects have separate storage volumes.
	if srcVolProject != dstVolProject {
		return nil
	}

	// Fetch all dependent devices belonging to the instance.
	dependentVolumes := []string{}
	err = source.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		dependentVolumes = append(dependentVolumes, dev.Name)
		return nil
	})
	if err != nil {
		return err
	}

	sourceDevices := source.ExpandedDevices()
	for _, key := range dependentVolumes {
		newDevice, exists := req.Devices[key]
		if !exists {
			return fmt.Errorf("Missing device %s in request", key)
		}

		oldDevice, exists := sourceDevices[key]
		if !exists {
			return fmt.Errorf("Missing device %s on source", key)
		}

		if newDevice["pool"] != "" && oldDevice["pool"] != newDevice["pool"] {
			continue
		}

		// Check if the source was overridden.
		oldVolName, _ := internalInstance.SplitVolumeSource(oldDevice["source"])
		newVolName, _ := internalInstance.SplitVolumeSource(newDevice["source"])
		if oldVolName == newVolName {
			return fmt.Errorf("Device source name should be different during copy for dependent disk: %s", key)
		}
	}

	return nil
}

// validateRefreshNewDependentDisks checks the source's dependent disks that a local refresh target lacks.
// Storage receives such a disk under the source's pool and volume name in the target's storage project, which is
// where the request puts it only when it keeps that pool and name, the storage projects differ and the root pools
// differ (a refresh within one root pool can't add a disk at all).
func validateRefreshNewDependentDisks(s *state.State, source instance.Instance, target instance.Instance, req *api.InstancesPost, disks []deviceConfig.DeviceNamed) error {
	srcVolProject, err := project.StorageVolumeProject(s.DB.Cluster, source.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	dstVolProject, err := project.StorageVolumeProject(s.DB.Cluster, target.Project().Name, db.StoragePoolVolumeTypeCustom)
	if err != nil {
		return err
	}

	srcPool, err := source.StoragePool()
	if err != nil {
		return err
	}

	dstPool, err := target.StoragePool()
	if err != nil {
		return err
	}

	for _, dev := range disks {
		reqDevice := req.Devices[dev.Name]
		srcVolName, _ := internalInstance.SplitVolumeSource(dev.Config["source"])
		reqVolName, _ := internalInstance.SplitVolumeSource(reqDevice["source"])
		if srcVolProject != dstVolProject && srcPool != dstPool && reqDevice["pool"] == dev.Config["pool"] && reqVolName == srcVolName {
			continue
		}

		return api.StatusErrorf(http.StatusBadRequest, "Cannot refresh instance %q: dependent disk %q is missing on the target, add it to the target first or copy without --refresh", target.Name(), dev.Name)
	}

	return nil
}

// ErrPoolNotRemote indicates the pool is not remote.
var ErrPoolNotRemote = errors.New("Pool is not remote")

// copyNeedsSourceMember returns true for an online member if the source has dependent disks or its state isn't Stopped.
func copyNeedsSourceMember(r *http.Request, s *state.State, inst instance.Instance, dependent bool) (bool, error) {
	var member db.NodeInfo
	err := s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		member, err = tx.GetNodeByName(ctx, inst.Location())

		return err
	})
	if err != nil {
		return false, fmt.Errorf("Failed loading instance's member: %w", err)
	}

	if member.IsOffline(s.GlobalConfig.OfflineThreshold()) {
		return false, nil
	}

	// Migration tracks newly created volumes for cleanup and can add missing disks during a refresh.
	if dependent {
		return true, nil
	}

	client, err := cluster.Connect(member.Address, s.Endpoints.NetworkCert(), s.ServerCert(), r, false)
	if err != nil {
		return false, err
	}

	// The state endpoint refuses snapshot names, so a snapshot's instance is asked instead.
	instName, _, _ := api.GetParentAndSnapshotName(inst.Name())
	instState, _, err := client.UseProject(inst.Project().Name).GetInstanceState(instName)
	if err != nil {
		return false, err
	}

	return instState.StatusCode != api.Stopped, nil
}

// checkVolumesOnRemoteStorage checks that the root and all dependent disks use remote storage drivers.
func checkVolumesOnRemoteStorage(ctx context.Context, tx *db.ClusterTx, pool *api.StoragePool, inst instance.Instance) error {
	if !slices.Contains(db.StorageRemoteDriverNames(), pool.Driver) {
		return ErrPoolNotRemote
	}

	err := inst.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
		_, diskPool, _, err := tx.GetStoragePoolInAnyState(ctx, dev.Config["pool"])
		if err != nil {
			return fmt.Errorf("Failed loading storage pool: %w", err)
		}

		if !slices.Contains(db.StorageRemoteDriverNames(), diskPool.Driver) {
			return ErrPoolNotRemote
		}

		return nil
	})
	if err != nil {
		return err
	}

	return nil
}

// isMoveTemporaryCopy returns whether a copy uses the source's move temporary name in its own project, which a move renames back to the source's name.
func isMoveTemporaryCopy(source instance.Instance, projectName string, name string) bool {
	if source.IsSnapshot() || source.Project().Name != projectName || source.LocalConfig()["volatile.uuid"] == "" {
		return false
	}

	tempName, err := instance.MoveTemporaryName(source)
	if err != nil {
		return false
	}

	return name == tempName
}

func createFromCopy(ctx context.Context, s *state.State, r *http.Request, projectName string, profiles []api.Profile, req *api.InstancesPost) response.Response {
	if s.ServerClustered && r.Context().Value(request.CtxProtocol) != "cluster" && s.DB.Cluster.LocalNodeIsEvacuated() {
		return response.Forbidden(errors.New("Cluster member is evacuated"))
	}

	if req.Source.Source == "" {
		return response.BadRequest(errors.New("Must specify a source instance"))
	}

	sourceProject := req.Source.Project
	if sourceProject == "" {
		sourceProject = projectName
	}

	targetProject := projectName

	source, err := instance.LoadByProjectAndName(s, sourceProject, req.Source.Source)
	if err != nil {
		return response.SmartError(err)
	}

	// A refresh clears the instance it writes into before it reads its source.
	if req.Source.Refresh && source.Project().Name == targetProject && source.Name() == req.Name {
		return response.BadRequest(fmt.Errorf("Instance %q can't be refreshed from itself", req.Name))
	}

	// A snapshot has no snapshots itself, so a refresh from one keeps the instance's own snapshots instead of deleting them all.
	if req.Source.Refresh && source.IsSnapshot() {
		req.Source.InstanceOnly = true
	}

	// An existing refresh target keeps its own devices, so the request's devices are put aside for it.
	var (
		refreshExisting bool
		refreshDevices  map[string]map[string]string
		refreshTarget   instance.Instance
		refreshNewDisks []deviceConfig.DeviceNamed
	)

	// When refreshing, the target keeps its own dependent volumes unless the request overrides them.
	if req.Source.Refresh {
		target, err := instance.LoadByProjectAndName(s, targetProject, req.Name)
		if err == nil {
			refreshExisting = true
			refreshTarget = target
			sourceDevices := source.ExpandedDevices()
			targetDevices := target.ExpandedDevices()

			err = source.ForEachDependentDiskType(func(dev deviceConfig.DeviceNamed) error {
				targetDevice, ok := targetDevices[dev.Name]
				if !ok {
					refreshNewDisks = append(refreshNewDisks, dev)
					return nil
				}

				reqDevice := req.Devices[dev.Name]
				if reqDevice != nil && (reqDevice["source"] != sourceDevices[dev.Name]["source"] || reqDevice["pool"] != sourceDevices[dev.Name]["pool"]) {
					return nil
				}

				if req.Devices == nil {
					req.Devices = map[string]map[string]string{}
				}

				req.Devices[dev.Name] = maps.Clone(targetDevice)

				return nil
			})
			if err != nil {
				return response.SmartError(err)
			}

			refreshDevices = maps.Clone(req.Devices)
		}
	}

	err = validateDependentVolumes(s, source, targetProject, req)
	if err != nil {
		return response.SmartError(err)
	}

	// The source's dependent volumes get copied along with the instance.
	hasDependentDisk := source.HasDependentDisk()
	if hasDependentDisk {
		err = checkDependentVolumesAccess(s, r, targetProject)
		if err != nil {
			return response.SmartError(err)
		}
	}

	// Merge the source's config and devices before the cluster redirects below, so that a copy
	// turned into a migration gets them too and the restriction check below covers every path.

	// Config override
	sourceConfig := source.LocalConfig()
	if req.Config == nil {
		req.Config = make(map[string]string)
	}

	for key, value := range sourceConfig {
		if !internalInstance.InstanceIncludeWhenCopying(key, false, req.Stateful) {
			logger.Debug("Skipping key from copy source", logger.Ctx{"key": key, "sourceProject": source.Project().Name, "sourceInstance": source.Name(), "project": targetProject, "instance": req.Name})
			continue
		}

		_, exists := req.Config[key]
		if exists {
			continue
		}

		req.Config[key] = value
	}

	// Devices override
	sourceDevices := source.LocalDevices()

	if req.Devices == nil {
		req.Devices = make(map[string]map[string]string)
	}

	for key, value := range sourceDevices {
		_, exists := req.Devices[key]
		if exists {
			continue
		}

		// Store a copy, as the request's devices may be modified further on.
		req.Devices[key] = maps.Clone(value)
	}

	// Re-check project restrictions against the fully merged config, as the source
	// instance's config and devices (including restricted keys) are only merged in above.
	err = s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return project.AllowInstanceCreation(tx, targetProject, *req)
	})
	if err != nil {
		return response.SmartError(err)
	}

	// If "security.secureboot" has changed, force an NVRAM reset (VMs only).
	if source.Type() == instancetype.VM && util.IsTrueOrEmpty(source.ExpandedConfig()["security.secureboot"]) != instanceSecureBootEnabled(req.Config, profiles) {
		req.Config["volatile.apply_nvram"] = "true"
	}

	// The source's devices were only merged in for the check above, they mustn't steer a refresh.
	if refreshExisting {
		req.Devices = refreshDevices
	}

	// Validate stateful copy names before contacting another cluster member.
	if req.Stateful {
		sourceName, _, _ := api.GetParentAndSnapshotName(source.Name())
		if sourceName != req.Name && !isMoveTemporaryCopy(source, targetProject, req.Name) {
			return response.BadRequest(fmt.Errorf("Instance name cannot be changed during stateful copy (%q to %q)", sourceName, req.Name))
		}
	}

	// Next to its source, a replica is another instance with the same data.
	localSource := localRefreshSource(source, targetProject, req)
	dropSourceIdentity(req.Config, localSource)

	// When clustered, use the node name, otherwise use the hostname.
	if s.ServerClustered {
		serverName := s.ServerName

		if serverName != source.Location() {
			// Check if we are copying from a remote storage instance.
			_, rootDevice, _ := internalInstance.GetRootDiskDevice(source.ExpandedDevices().CloneNative())
			sourcePoolName := rootDevice["pool"]

			destPoolName, _, _, _, resp := instanceFindStoragePool(r.Context(), s, targetProject, req)
			if resp != nil {
				return resp
			}

			if sourcePoolName != destPoolName {
				// Redirect to migration
				return clusterCopyContainerInternal(ctx, s, r, source, projectName, profiles, req)
			}

			var pool *api.StoragePool

			err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, pool, _, err = tx.GetStoragePoolInAnyState(ctx, sourcePoolName)
				if err != nil {
					return fmt.Errorf("Failed to fetch instance's pool info: %w", err)
				}

				return checkVolumesOnRemoteStorage(ctx, tx, pool, source)
			})
			if err != nil {
				if errors.Is(err, ErrPoolNotRemote) {
					// Redirect to migration
					return clusterCopyContainerInternal(ctx, s, r, source, projectName, profiles, req)
				}

				return response.SmartError(err)
			}

			// Copying a running instance's volumes here would mount them on two members, on lvmcluster also for a snapshot.
			if !source.IsSnapshot() || pool.Driver == "lvmcluster" || hasDependentDisk {
				needsSourceMember, err := copyNeedsSourceMember(r, s, source, hasDependentDisk)
				if err != nil {
					return response.SmartError(err)
				}

				if needsSourceMember {
					// Redirect to migration
					return clusterCopyContainerInternal(ctx, s, r, source, projectName, profiles, req)
				}
			}
		}
	}

	// A local refresh can't put a dependent disk the target lacks where the request says, except in one case.
	if len(refreshNewDisks) > 0 {
		err = validateRefreshNewDependentDisks(s, source, refreshTarget, req, refreshNewDisks)
		if err != nil {
			return response.SmartError(err)
		}
	}

	dbType, err := instancetype.New(string(req.Type))
	if err != nil {
		return response.BadRequest(err)
	}

	// If type isn't specified, match the source type.
	if req.Type == "" {
		dbType = source.Type()
	}

	if dbType != instancetype.Any && dbType != source.Type() {
		return response.BadRequest(errors.New("Instance type should not be specified or should match source type"))
	}

	args := db.InstanceArgs{
		Project:      targetProject,
		Architecture: source.Architecture(),
		BaseImage:    req.Source.BaseImage,
		Config:       req.Config,
		Type:         source.Type(),
		Description:  req.Description,
		Devices:      deviceConfig.NewDevices(req.Devices),
		Ephemeral:    req.Ephemeral,
		Name:         req.Name,
		Profiles:     profiles,
		Stateful:     req.Stateful,
	}

	run := func(op *operations.Operation) error {
		// Actually create the instance.
		inst, err := instanceCreateAsCopy(s, instanceCreateAsCopyOpts{
			sourceInstance:       source,
			targetInstance:       args,
			instanceOnly:         req.Source.InstanceOnly,
			refresh:              req.Source.Refresh,
			refreshExcludeOlder:  req.Source.RefreshExcludeOlder,
			applyTemplateTrigger: true,
			allowInconsistent:    req.Source.AllowInconsistent,
		}, op)
		if err != nil {
			return err
		}

		err = instanceCreateFinish(s, req, args, op)
		if err != nil {
			return err
		}

		if req.Source.Refresh {
			recordRefresh(inst, localSource)
		}

		return nil
	}

	resources := map[string][]api.URL{}
	resources["instances"] = []api.URL{*api.NewURL().Path(version.APIVersion, "instances", req.Name), *api.NewURL().Path(version.APIVersion, "instances", req.Source.Source)}

	op, err := operations.OperationCreate(s, targetProject, operations.OperationClassTask, operationtype.InstanceCreate, resources, nil, run, nil, nil, r)
	if err != nil {
		return response.InternalError(err)
	}

	return operations.OperationResponse(op)
}

// instanceSecureBootEnabled returns whether a record with this local config and these profiles has secure boot enabled.
func instanceSecureBootEnabled(config map[string]string, profiles []api.Profile) bool {
	// An empty local value isn't stored, so the profiles decide.
	secureBoot := config["security.secureboot"]
	if secureBoot == "" {
		for _, profile := range profiles {
			value, exists := profile.Config["security.secureboot"]
			if exists {
				secureBoot = value
			}
		}
	}

	return util.IsTrueOrEmpty(secureBoot)
}

func createFromBackup(s *state.State, r *http.Request, projectName string, data io.Reader, pool string, instanceName string, config string, device string) response.Response {
	if s.ServerClustered && s.DB.Cluster.LocalNodeIsEvacuated() {
		return response.Forbidden(errors.New("Cluster member is evacuated"))
	}

	// The instance is restored on this member, so the project must be allowed to use it.
	if s.ServerClustered {
		err := s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			return project.CheckMemberAllowed(ctx, tx, projectName, s.ServerName)
		})
		if err != nil {
			return response.SmartError(err)
		}
	}

	reverter := revert.New()
	defer reverter.Fail()

	// Create temporary file to store uploaded backup data.
	backupFile, err := os.CreateTemp(internalUtil.VarPath("backups"), fmt.Sprintf("%s_", backup.WorkingDirPrefix))
	if err != nil {
		return response.InternalError(err)
	}

	defer logger.WarnOnError(func() error { return os.Remove(backupFile.Name()) }, "Failed to remove backup file")
	reverter.Add(func() { _ = backupFile.Close() })

	// Get disk budget for the project if any.
	var budget int64

	err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		// The instance's dependent volumes may go to other pools, each volume's quota gets checked when it's restored.
		budget, err = project.GetSpaceBudget(tx, projectName, "")
		if err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	// Stream uploaded backup data into temporary file.
	_, err = util.SafeCopy(internalIO.NewQuotaWriter(backupFile, budget), data)
	if err != nil {
		return response.InternalError(err)
	}

	// Detect squashfs compression and convert to tarball.
	_, err = backupFile.Seek(0, io.SeekStart)
	if err != nil {
		return response.InternalError(err)
	}

	_, algo, decomArgs, err := archive.DetectCompressionFile(backupFile)
	if err != nil {
		return response.InternalError(err)
	}

	if algo == ".squashfs" {
		// Pass the temporary file as program argument to the decompression command.
		decomArgs := append(decomArgs, backupFile.Name())

		// Create temporary file to store the decompressed tarball in.
		tarFile, err := os.CreateTemp(internalUtil.VarPath("backups"), fmt.Sprintf("%s_decompress_", backup.WorkingDirPrefix))
		if err != nil {
			return response.InternalError(err)
		}

		defer logger.WarnOnError(func() error { return os.Remove(tarFile.Name()) }, "Failed to remove tarball file")

		// Decompress to tarFile temporary file, within the project's disk budget.
		err = backupDecompress(decomArgs, tarFile, budget)
		if err != nil {
			return response.InternalError(err)
		}

		// We don't need the original squashfs file anymore.
		_ = backupFile.Close()
		_ = os.Remove(backupFile.Name())

		// Replace the backup file handle with the handle to the tar file.
		backupFile = tarFile
	}

	// Parse the backup information.
	_, err = backupFile.Seek(0, io.SeekStart)
	if err != nil {
		return response.InternalError(err)
	}

	bInfo, err := backup.GetInfo(backupFile, s.OS, backupFile.Name(), budget)
	if err != nil {
		return response.BadRequest(err)
	}

	// Detect broken legacy backups.
	if bInfo.Config == nil || bInfo.Config.Container == nil {
		return response.BadRequest(errors.New("Backup file is missing required information"))
	}

	// Early project permissions check (pre-override and pre-backup.yaml).
	var req api.InstancesPost
	err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		req = api.InstancesPost{
			InstancePut: bInfo.Config.Container.InstancePut,
			Name:        bInfo.Name,
			Source:      api.InstanceSource{Type: "backup"},
			Type:        api.InstanceType(bInfo.Config.Container.Type),
		}

		return project.AllowInstanceCreation(tx, projectName, req)
	})
	if err != nil {
		return response.SmartError(err)
	}

	bInfo.Project = projectName

	// Dependent volumes are created in the effective storage project, check that's allowed.
	if len(bInfo.Config.DependentVolumes) > 0 {
		storageProjectName, err := project.StorageVolumeProject(s.DB.Cluster, projectName, db.StoragePoolVolumeTypeCustom)
		if err != nil {
			return response.SmartError(err)
		}

		err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectProject(storageProjectName), auth.EntitlementCanCreateStorageVolumes)
		if err != nil {
			return response.SmartError(err)
		}
	}

	// Override pool.
	if pool != "" {
		bInfo.Pool = pool
	}

	// Override instance name.
	if instanceName != "" {
		bInfo.Name = instanceName
	}

	// Validate the instance and snapshot names to avoid path traversal when used as path segments.
	err = instance.ValidName(bInfo.Name, false)
	if err != nil {
		return response.BadRequest(err)
	}

	for _, snapName := range bInfo.Snapshots {
		err = instance.ValidName(bInfo.Name+internalInstance.SnapshotDelimiter+snapName, true)
		if err != nil {
			return response.BadRequest(err)
		}
	}

	// Snapshots may not be allowed in the project.
	if len(bInfo.Snapshots) > 0 {
		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			dbProject, err := dbCluster.GetProject(ctx, tx.Tx(), projectName)
			if err != nil {
				return err
			}

			p, err := dbProject.ToAPI(ctx, tx.Tx())
			if err != nil {
				return err
			}

			return project.AllowSnapshotCreation(p)
		})
		if err != nil {
			return response.SmartError(err)
		}
	}

	// Override config.
	configMap := map[string]string{}
	if config != "" {
		configOverride := strings.SplitSeq(config, " ")
		for entry := range configOverride {
			key, value, found := strings.Cut(entry, "=")
			if !found {
				return response.BadRequest(fmt.Errorf("Failed to parse config <key>=<value>: %q", entry))
			}

			configMap[key] = value
		}
	}

	// Override device.
	deviceMap := map[string]map[string]string{}
	if device != "" {
		deviceOverride := strings.SplitSeq(device, " ")
		for entry := range deviceOverride {
			if !strings.Contains(entry, "=") || !strings.Contains(entry, ",") {
				return response.BadRequest(fmt.Errorf("Failed to parse device <device>,<key>=<value>: %q", entry))
			}

			deviceFields := strings.SplitN(entry, ",", 2)
			keyFields := strings.SplitN(deviceFields[1], "=", 2)

			if deviceMap[deviceFields[0]] == nil {
				deviceMap[deviceFields[0]] = map[string]string{}
			}

			deviceMap[deviceFields[0]][keyFields[0]] = keyFields[1]
		}
	}

	// The device overrides also decide which pool and name each dependent volume is imported as.
	bInfo.DeviceOverrides = deviceMap

	logger.Debug("Backup file info loaded", logger.Ctx{
		"type":      bInfo.Type,
		"name":      bInfo.Name,
		"project":   bInfo.Project,
		"backend":   bInfo.Backend,
		"pool":      bInfo.Pool,
		"optimized": *bInfo.OptimizedStorage,
		"snapshots": bInfo.Snapshots,
	})

	err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		// Check storage pool exists.
		_, _, _, err = tx.GetStoragePoolInAnyState(ctx, bInfo.Pool)

		return err
	})
	if response.IsNotFoundError(err) {
		// The storage pool doesn't exist. If backup is in binary format (so we cannot alter
		// the backup.yaml) or the pool has been specified directly from the user restoring
		// the backup then we cannot proceed so return an error.
		if *bInfo.OptimizedStorage || pool != "" {
			return response.InternalError(fmt.Errorf("Storage pool not found: %w", err))
		}

		var profile *api.Profile

		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			// Otherwise try and restore to the project's default profile pool.
			_, profile, err = tx.GetProfile(ctx, bInfo.Project, "default")

			return err
		})
		if err != nil {
			return response.InternalError(fmt.Errorf("Failed to get default profile: %w", err))
		}

		_, v, err := internalInstance.GetRootDiskDevice(profile.Devices)
		if err != nil {
			return response.InternalError(fmt.Errorf("Failed to get root disk device: %w", err))
		}

		// Use the default-profile's root pool.
		bInfo.Pool = v["pool"]
	} else if err != nil {
		return response.InternalError(err)
	}

	// Refuse before unpacking a disk that would name a pool or volume other than where its data is restored.
	importedVolumes, err := validateBackupImportDevices(s, *bInfo)
	if err != nil {
		return response.SmartError(err)
	}

	// Copy reverter so far so we can use it inside run after this function has finished.
	runReverter := reverter.Clone()

	run := func(op *operations.Operation) error {
		defer logger.WarnOnError(backupFile.Close, "Failed to close backup file")
		defer runReverter.Fail()

		pool, err := storagePools.LoadByName(s, bInfo.Pool)
		if err != nil {
			return err
		}

		// Check if the backup is optimized that the source pool driver matches the target pool driver.
		if *bInfo.OptimizedStorage && pool.Driver().Info().Name != bInfo.Backend {
			return fmt.Errorf("Optimized backup storage driver %q differs from the target storage pool driver %q", bInfo.Backend, pool.Driver().Info().Name)
		}

		// Check that the instance name isn't already in use before touching storage.
		err = s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.GetInstanceID(ctx, bInfo.Project, bInfo.Name)

			return err
		})
		if err != nil && !response.IsNotFoundError(err) {
			return err
		}

		if err == nil {
			return fmt.Errorf("Instance %q already exists", bInfo.Name)
		}

		// Dump tarball to storage. Because the backup file is unpacked and restored onto the storage
		// device before the instance is created in the database it is necessary to return two functions;
		// a post hook that can be run once the instance has been created in the database to run any
		// storage layer finalisations, and a revert hook that can be run if the instance database load
		// process fails that will remove anything created thus far.
		postHook, revertHook, err := pool.CreateInstanceFromBackup(*bInfo, backupFile, nil)
		if err != nil {
			return fmt.Errorf("Create instance from backup: %w", err)
		}

		runReverter.Add(revertHook)

		err = internalImportFromBackup(context.TODO(), s, bInfo.Project, bInfo.Name, instanceName != "", deviceMap, configMap)
		if err != nil {
			return fmt.Errorf("Failed importing backup: %w", err)
		}

		// Load the newly imported instance.
		inst, err := instance.LoadByProjectAndName(s, bInfo.Project, bInfo.Name)
		if err != nil {
			return fmt.Errorf("Failed loading instance: %w", err)
		}

		// Access to the attached volumes needs checking, except for those created from the backup.
		attachedDevices := func(devices map[string]map[string]string) map[string]map[string]string {
			attached := make(map[string]map[string]string, len(devices))
			for name, dev := range devices {
				volName, _ := internalInstance.SplitVolumeSource(dev["source"])
				if !importedVolumes[backup.DependentVolumeRef{Pool: dev["pool"], Name: volName}] {
					attached[name] = dev
				}
			}

			return attached
		}

		// Clean up created instance if the post hook fails below, the storage revert hook removes the dependent volumes it created.
		runReverter.Add(func() { _ = inst.Delete(true, false) })

		// Run a late project restriction check on the instance.
		instState, _, err := inst.Render()
		if err != nil {
			return fmt.Errorf("Failed loading instance state: %w", err)
		}

		instStateAPI, ok := instState.(*api.Instance)
		if !ok {
			return fmt.Errorf("Unexpected instance state type %T", instStateAPI)
		}

		// The profiles and devices come from the backup, check access to them.
		err = checkAttachedAccess(s, op.Request(), projectName, instStateAPI.Profiles, nil, attachedDevices(instStateAPI.Devices), nil)
		if err != nil {
			return err
		}

		err = s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			req = api.InstancesPost{
				InstancePut: instStateAPI.Writable(),
				Name:        inst.Name(),
				Source:      api.InstanceSource{Type: "backup"},
				Type:        inst.Type().ToAPI(),
			}

			return project.CheckInstanceAfterBackupImport(tx, projectName, req)
		})
		if err != nil {
			return err
		}

		// Run any post hook for the instance.
		if postHook != nil {
			err = postHook(inst)
			if err != nil {
				return fmt.Errorf("Post hook failed: %w", err)
			}
		}

		// Drop any metadata image from the backup as its bitmaps may not match the restored disk content.
		err = instanceDropImageMetadata(pool, inst, op)
		if err != nil {
			return err
		}

		// And wrap up validation by running a check on all snapshots too.
		snaps, err := inst.Snapshots()
		if err != nil {
			return fmt.Errorf("Failed loading instance snapshots: %w", err)
		}

		for _, snap := range snaps {
			snapState, _, err := snap.Render()
			if err != nil {
				return fmt.Errorf("Failed loading instance snapshot state: %w", err)
			}

			snapStateAPI, ok := snapState.(*api.InstanceSnapshot)
			if !ok {
				return fmt.Errorf("Unexpected snapshot type %T", snapStateAPI)
			}

			err = checkAttachedAccess(s, op.Request(), projectName, snapStateAPI.Profiles, nil, attachedDevices(snapStateAPI.Devices), nil)
			if err != nil {
				return err
			}

			err = s.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				req = api.InstancesPost{
					InstancePut: api.InstancePut{
						Architecture: snapStateAPI.Architecture,
						Config:       snapStateAPI.Config,
						Description:  snapStateAPI.Description,
						Devices:      snapStateAPI.Devices,
						Ephemeral:    snapStateAPI.Ephemeral,
						Profiles:     snapStateAPI.Profiles,
					},
					Name:   inst.Name(),
					Source: api.InstanceSource{Type: "backup"},
					Type:   inst.Type().ToAPI(),
				}

				return project.CheckInstanceAfterBackupImport(tx, projectName, req)
			})
			if err != nil {
				return err
			}
		}

		runReverter.Success()

		return instanceCreateFinish(s, &req, db.InstanceArgs{Name: bInfo.Name, Project: bInfo.Project}, op)
	}

	resources := map[string][]api.URL{}
	resources["instances"] = []api.URL{*api.NewURL().Path(version.APIVersion, "instances", bInfo.Name)}

	op, err := operations.OperationCreate(s, bInfo.Project, operations.OperationClassTask, operationtype.BackupRestore, resources, nil, run, nil, nil, r)
	if err != nil {
		return response.InternalError(err)
	}

	reverter.Success()
	return operations.OperationResponse(op)
}

// validateBackupImportDevices refuses an import whose root or dependent disks would name another pool or volume than their data.
// It returns the volumes that the import creates for the instance's dependent disks.
func validateBackupImportDevices(s *state.State, info backup.Info) (map[backup.DependentVolumeRef]bool, error) {
	var profiles []api.Profile
	err := s.DB.Cluster.Transaction(s.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		profiles, err = tx.GetProfiles(ctx, info.Project, info.Config.Container.Profiles)

		return err
	})
	if err != nil {
		return nil, fmt.Errorf("Failed loading profiles (%v) for instance: %w", strings.Join(info.Config.Container.Profiles, ", "), err)
	}

	devices := deviceConfig.NewDevices(info.Config.Container.Devices).CloneNative()
	expandedDevices := deviceConfig.NewDevices(info.Config.Container.ExpandedDevices).CloneNative()
	internalImportRootDevicePopulate(info.Pool, devices, expandedDevices, profiles)
	internalImportDeviceOverrides(devices, expandedDevices, profiles, info.DeviceOverrides)
	finalDevices := db.ExpandInstanceDevices(deviceConfig.NewDevices(devices), profiles)

	rootName, rootDev, err := internalInstance.GetRootDiskDevice(finalDevices.CloneNative())
	if err == nil && rootDev["pool"] != info.Pool {
		return nil, api.StatusErrorf(http.StatusBadRequest, "Root disk %q would use pool %q, but the instance is restored to pool %q; choose the pool with --storage instead of overriding the root disk's pool", rootName, rootDev["pool"], info.Pool)
	}

	// The storage side restores each dependent volume to its recorded pool and name, changed only by pool and source overrides.
	devicesMap := map[backup.DependentVolumeRef]string{}
	for devName, dev := range info.Config.Container.ExpandedDevices {
		if dev["type"] != "disk" || util.IsFalseOrEmpty(dev["dependent"]) || dev["path"] == "/" || dev["pool"] == "" {
			continue
		}

		volName, _ := internalInstance.SplitVolumeSource(dev["source"])
		devicesMap[backup.DependentVolumeRef{Pool: dev["pool"], Name: volName}] = devName
	}

	imported := make(map[backup.DependentVolumeRef]bool, len(info.Config.DependentVolumes))
	for _, disk := range info.Config.DependentVolumes {
		// Malformed and unattached entries are refused by the storage side.
		if disk == nil || disk.Volume == nil || disk.Pool == nil {
			continue
		}

		devName, ok := devicesMap[backup.DependentVolumeRef{Pool: disk.Pool.Name, Name: disk.Volume.Name}]
		if !ok {
			continue
		}

		// An override to another device type imports the instance without that disk on purpose.
		override := info.DeviceOverrides[devName]
		if override["type"] != "" && override["type"] != "disk" {
			continue
		}

		target := backup.DependentVolumeRef{Pool: disk.Pool.Name, Name: disk.Volume.Name}
		if override["pool"] != "" {
			target.Pool = override["pool"]
		}

		if override["source"] != "" {
			target.Name, _ = internalInstance.SplitVolumeSource(override["source"])
		}

		dev, ok := finalDevices[devName]
		if !ok || dev["type"] != "disk" || dev["path"] == "/" {
			binding := "no device"
			if ok {
				binding = fmt.Sprintf("a %q device", dev["type"])
			}

			return nil, api.StatusErrorf(http.StatusBadRequest, "Dependent disk %q would get %s on this server, but its backup data would be restored to volume %q in pool %q; add a matching disk to the instance's profiles or with -d %s,type=disk -d %s,path=... -d %s,pool=%s -d %s,source=%s", devName, binding, target.Name, target.Pool, devName, devName, devName, target.Pool, devName, target.Name)
		}

		volName, _ := internalInstance.SplitVolumeSource(dev["source"])
		if dev["pool"] != target.Pool || volName != target.Name {
			return nil, api.StatusErrorf(http.StatusBadRequest, "Dependent disk %q would use volume %q in pool %q, but its backup data would be restored to volume %q in pool %q; override the disk with -d %s,pool=%s -d %s,source=%s or use a profile that names that volume", devName, volName, dev["pool"], target.Name, target.Pool, devName, target.Pool, devName, target.Name)
		}

		imported[target] = true
	}

	return imported, nil
}

// swagger:operation POST /1.0/instances instances instances_post
//
//	Create a new instance
//
//	Creates a new instance.
//	Depending on the source, this can create an instance from an existing
//	local image, remote image, existing local instance or snapshot, remote
//	migration stream or backup file.
//
//	---
//	consumes:
//	  - application/json
//	produces:
//	  - application/json
//	parameters:
//	  - in: query
//	    name: project
//	    description: Project name
//	    type: string
//	    x-example: default
//	  - in: query
//	    name: target
//	    description: Cluster member
//	    type: string
//	    x-example: default
//	  - in: body
//	    name: instance
//	    description: Instance request (or raw backup file)
//	    required: false
//	    schema:
//	      $ref: "#/definitions/InstancesPost"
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
//	  "500":
//	    $ref: "#/responses/InternalServerError"
func instancesPost(d *Daemon, r *http.Request) response.Response {
	s := d.State()

	targetProjectName := request.ProjectParam(r)
	clusterNotification := isClusterNotification(r)
	clusterInternal := isClusterInternal(r)

	logger.Debug("Responding to instance create")

	// If we're getting binary content, process separately
	if r.Header.Get("Content-Type") == "application/octet-stream" {
		return createFromBackup(s, r, targetProjectName, r.Body, r.Header.Get("X-Incus-pool"), r.Header.Get("X-Incus-name"), r.Header.Get("X-Incus-config"), r.Header.Get("X-Incus-devices"))
	}

	// Parse the request, applying the usual size limit to the JSON body.
	req := api.InstancesPost{}
	err := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1024*1024)).Decode(&req)
	if err != nil {
		return response.BadRequest(err)
	}

	// Set type from URL if missing
	if req.Type == "" {
		req.Type = api.InstanceTypeContainer // Default to container if not specified.
	}

	if req.Devices == nil {
		req.Devices = map[string]map[string]string{}
	}

	if req.Config == nil {
		req.Config = map[string]string{}
	}

	var instanceTypeDisk int64

	if req.InstanceType != "" {
		conf, disk, err := instanceParseType(req.InstanceType)
		if err != nil {
			return response.BadRequest(err)
		}

		for k, v := range conf {
			if req.Config[k] == "" {
				req.Config[k] = v
			}
		}

		instanceTypeDisk = disk
	}

	// A refresh overwrites an existing instance, which requires edit access to it.
	if req.Source.Refresh && req.Name != "" {
		var exists bool

		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			id, err := tx.GetInstanceID(ctx, targetProjectName, req.Name)
			if err != nil && !response.IsNotFoundError(err) {
				return err
			}

			exists = err == nil && id > 0

			return nil
		})
		if err != nil {
			return response.SmartError(err)
		}

		if exists {
			err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectInstance(targetProjectName, req.Name), auth.EntitlementCanEdit)
			if err != nil {
				return response.SmartError(err)
			}
		}
	}

	// Special handling for instance refresh.
	// For all other situations, we're headed towards the scheduler, but for this case, we can short circuit it.
	if s.ServerClustered && !clusterNotification && req.Source.Type == "migration" && req.Source.Refresh {
		// The regular path checks this through AllowInstanceCreation, which isn't run here.
		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			return project.AllowInstanceMigrationSource(tx, targetProjectName, req)
		})
		if err != nil {
			return response.SmartError(err)
		}

		client, err := cluster.ConnectIfInstanceIsRemote(s, targetProjectName, req.Name, r)
		if err != nil && !response.IsNotFoundError(err) {
			return response.SmartError(err)
		}

		if client != nil {
			// The request needs to be forwarded to the correct server.
			op, err := client.CreateInstance(req)
			if err != nil {
				return response.SmartError(err)
			}

			opAPI := op.Get()
			return operations.ForwardedOperationResponse(&opAPI)
		}

		if err == nil {
			// The instance is valid and the request wasn't forwarded, so the instance is local.
			return createFromMigration(r.Context(), s, r, targetProjectName, nil, &req)
		}
	}

	var targetProject *api.Project
	var profiles []api.Profile
	var sourceInst *dbCluster.Instance
	var sourceImage *api.Image
	var sourceImageRef string
	var candidateMembers []db.NodeInfo
	var targetMemberInfo *db.NodeInfo
	var targetGroupName string

	target := request.QueryParam(r, "target")
	if !s.ServerClustered && target != "" {
		return response.BadRequest(errors.New("Target only allowed when clustered"))
	}

	// A copy hands out the data of the source instance, check for edit access before any of its details are loaded.
	if req.Source.Type == "copy" && req.Source.Source != "" {
		sourceProject := req.Source.Project
		if sourceProject == "" {
			sourceProject = targetProjectName
		}

		sourceName, _, _ := api.GetParentAndSnapshotName(req.Source.Source)
		err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectInstance(sourceProject, sourceName), auth.EntitlementCanEdit)
		if err != nil {
			return response.SmartError(err)
		}
	}

	var allMembers []db.NodeInfo

	err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		dbProject, err := dbCluster.GetProject(ctx, tx.Tx(), targetProjectName)
		if err != nil {
			return fmt.Errorf("Failed loading project: %w", err)
		}

		targetProject, err = dbProject.ToAPI(ctx, tx.Tx())
		if err != nil {
			return err
		}

		if s.ServerClustered && !clusterNotification {
			allMembers, err = tx.GetNodes(ctx)
			if err != nil {
				return fmt.Errorf("Failed getting cluster members: %w", err)
			}

			// Check if the given target is allowed and try to resolve the right member or group
			targetMemberInfo, targetGroupName, err = project.CheckTarget(ctx, s.Authorizer, r, tx, targetProject, target, allMembers)
			if err != nil {
				return err
			}

			// An existing instance is refreshed on its own member, which knows whether it's running or being backed up.
			if req.Source.Type == "copy" && req.Source.Refresh {
				refreshTarget, err := dbCluster.GetInstance(ctx, tx.Tx(), targetProjectName, req.Name)
				if err != nil && !response.IsNotFoundError(err) {
					return err
				}

				if err == nil {
					member, err := tx.GetNodeByName(ctx, refreshTarget.Node)
					if err != nil {
						return err
					}

					targetMemberInfo = &member
					targetGroupName = ""
				}
			}
		}

		profileProject := project.ProfileProjectFromRecord(targetProject)

		switch req.Source.Type {
		case "copy":
			if req.Source.Source == "" {
				return api.StatusErrorf(http.StatusBadRequest, "Must specify a source instance")
			}

			if req.Source.Project == "" {
				req.Source.Project = targetProjectName
			}

			sourceInst, err = instance.LoadInstanceDatabaseObject(ctx, tx, req.Source.Project, req.Source.Source)
			if err != nil {
				return err
			}

			req.Type = api.InstanceType(sourceInst.Type.String())

			// Use source instance's profiles if no profile override.
			if req.Profiles == nil {
				sourceInstArgs, err := tx.InstancesToInstanceArgs(ctx, true, *sourceInst)
				if err != nil {
					return err
				}

				req.Profiles = make([]string, 0, len(sourceInstArgs[sourceInst.ID].Profiles))
				for _, profile := range sourceInstArgs[sourceInst.ID].Profiles {
					req.Profiles = append(req.Profiles, profile.Name)
				}
			}

		case "image":
			// Check if the image has an entry in the database but fail only if the error
			// is different than the image not being found.
			sourceImage, err = getSourceImageFromInstanceSource(ctx, s, tx, targetProject.Name, req.Source, &sourceImageRef, string(req.Type))
			if err != nil && !api.StatusErrorCheck(err, http.StatusNotFound) {
				return err
			}

			// If image has an entry in the database then use its profiles if no override provided.
			if sourceImage != nil && req.Profiles == nil {
				req.Architecture = sourceImage.Architecture
				req.Profiles = sourceImage.Profiles
			}
		}

		// Use default profile if no profile list specified (not even an empty list).
		// This mirrors the logic in instance.CreateInternal() that would occur anyway.
		if req.Profiles == nil {
			req.Profiles = []string{"default"}
		}

		// Initialize the profile info list (even if an empty list is provided so this isn't left as nil).
		// This way instances can still be created without any profiles by providing a non-nil empty list.
		profiles = make([]api.Profile, 0, len(req.Profiles))

		// Load profiles.
		if len(req.Profiles) > 0 {
			// Load all profiles of the project rather than building a query from the client provided list.
			dbProjectProfiles, err := dbCluster.GetProfiles(ctx, tx.Tx(), dbCluster.ProfileFilter{Project: &profileProject})
			if err != nil {
				return err
			}

			profilesByName := make(map[string]dbCluster.Profile, len(dbProjectProfiles))
			for _, dbProfile := range dbProjectProfiles {
				profilesByName[dbProfile.Name] = dbProfile
			}

			// Validate the requested profiles.
			dbProfiles := make([]dbCluster.Profile, 0, len(dbProjectProfiles))
			checkedProfiles := map[string]bool{}
			for _, profileName := range req.Profiles {
				profile, found := profilesByName[profileName]
				if !found {
					return fmt.Errorf("Requested profile %q doesn't exist", profileName)
				}

				if checkedProfiles[profileName] {
					return api.StatusErrorf(http.StatusBadRequest, "Duplicate profile found in request")
				}

				checkedProfiles[profileName] = true
				dbProfiles = append(dbProfiles, profile)
			}

			dbProfileConfigs, err := dbCluster.GetReferencedProfileConfigs(ctx, tx.Tx(), dbProfiles)
			if err != nil {
				return err
			}

			dbProfileDevices, err := dbCluster.GetReferencedProfileDevices(ctx, tx.Tx(), dbProfiles)
			if err != nil {
				return err
			}

			for _, profile := range dbProfiles {
				apiProfile, err := profile.ToAPI(ctx, tx.Tx(), dbProfileConfigs, dbProfileDevices)
				if err != nil {
					return err
				}

				profiles = append(profiles, *apiProfile)
			}
		}

		// Apply the instance type's disk size to the root disk device.
		if instanceTypeDisk > 0 {
			size := fmt.Sprintf("%dB", instanceTypeDisk)

			_, rootDev, rootErr := internalInstance.GetRootDiskDevice(req.Devices)
			if rootErr == nil {
				if rootDev["size"] == "" {
					rootDev["size"] = size
				}
			} else {
				// Take over the root disk device from the profiles.
				for _, profile := range slices.Backward(profiles) {
					devName, dev, rootErr := internalInstance.GetRootDiskDevice(profile.Devices)
					if rootErr != nil {
						continue
					}

					newDev := map[string]string{}
					maps.Copy(newDev, dev)
					newDev["size"] = size
					req.Devices[devName] = newDev
					break
				}
			}
		}

		// Generate automatic instance name if not specified.
		if req.Name == "" {
			names, err := tx.GetInstanceNames(ctx, targetProjectName)
			if err != nil {
				return err
			}

			i := 0
			for {
				i++
				req.Name = strings.ToLower(petname.Generate(2, "-"))
				if !slices.Contains(names, req.Name) {
					break
				}

				if i > 100 {
					return errors.New("Couldn't generate a new unique name after 100 tries")
				}
			}

			logger.Debug("No name provided for new instance, using auto-generated name", logger.Ctx{"project": targetProjectName, "instance": req.Name})
		} else if req.Source.Type != "migration" && !req.Source.Refresh {
			// Check if the instance name is already in use.
			id, err := tx.GetInstanceID(ctx, targetProjectName, req.Name)
			if err == nil && id > 0 {
				return fmt.Errorf("Instance %q already exists", req.Name)
			}
		}

		if !clusterNotification {
			// Check that the project's limits are not violated. Note this check is performed after
			// automatically generated config values (such as ones from an InstanceType) have been set.
			err = project.AllowInstanceCreation(tx, targetProjectName, req)
			if err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	// Contact the image server outside of the transaction, after the project checks.
	if s.ServerClustered && !clusterNotification && targetMemberInfo == nil {
		architectures, err := instance.SuitableArchitectures(r.Context(), s, targetProjectName, sourceInst, sourceImageRef, req)
		if err != nil {
			return response.SmartError(err)
		}

		// Use the default architecture from project or global config when the source
		// doesn't dictate one or offers several (multi-architecture image aliases).
		defaultArch := targetProject.Config["images.default_architecture"]
		if defaultArch == "" {
			defaultArch = s.GlobalConfig.ImagesDefaultArchitecture()
		}

		if defaultArch != "" {
			defaultArchID, err := osarch.ArchitectureID(defaultArch)
			if err != nil {
				return response.SmartError(err)
			}

			if len(architectures) < 1 || slices.Contains(architectures, defaultArchID) {
				architectures = []int{defaultArchID}
			}
		} else if len(architectures) < 1 {
			architectures = nil // Don't exclude candidate members based on architecture.
		}

		clusterGroupsAllowed := project.GetRestrictedClusterGroups(targetProject)

		err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
			candidateMembers, err = tx.GetCandidateMembers(ctx, allMembers, architectures, targetGroupName, clusterGroupsAllowed, s.GlobalConfig.OfflineThreshold())

			return err
		})
		if err != nil {
			return response.SmartError(err)
		}
	}

	// A local image may only be used by a caller allowed to view it, in the project that holds it.
	if sourceImage != nil && !sourceImage.Public && req.Source.Server == "" {
		err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectImage(sourceImage.Project, sourceImage.Fingerprint), auth.EntitlementCanView)
		if err != nil {
			return response.SmartError(err)
		}
	}

	attachedDevices := req.Devices
	if slices.Contains([]string{"copy", "migration"}, req.Source.Type) {
		attachedDevices, err = checkCopiedVolumesAccess(s, r, targetProjectName, req.Devices)
		if err != nil {
			return response.SmartError(err)
		}
	}

	err = checkAttachedAccess(s, r, targetProjectName, nil, nil, attachedDevices, nil)
	if err != nil {
		return response.SmartError(err)
	}

	err = instance.ValidName(req.Name, false)
	if err != nil {
		return response.BadRequest(err)
	}

	if s.ServerClustered && !clusterNotification && !clusterInternal {
		// If a target was specified, limit the list of candidates to that target.
		if targetMemberInfo != nil {
			candidateMembers = []db.NodeInfo{*targetMemberInfo}
		}

		// Run instance placement scriptlet if enabled.
		if s.GlobalConfig.InstancesPlacementScriptlet() != "" {
			leaderAddress, err := s.Cluster.LeaderAddress()
			if err != nil {
				return response.InternalError(err)
			}

			// Copy request so we don't modify it when expanding the config.
			reqExpanded := apiScriptlet.InstancePlacement{
				InstancesPost: req,
				Project:       targetProjectName,
				Reason:        apiScriptlet.InstancePlacementReasonNew,
			}

			reqExpanded.Config = db.ExpandInstanceConfig(reqExpanded.Config, profiles)
			reqExpanded.Devices = db.ExpandInstanceDevices(deviceConfig.NewDevices(reqExpanded.Devices), profiles).CloneNative()

			targetMemberInfo, err = scriptlet.InstancePlacementRun(r.Context(), logger.Log, s, &reqExpanded, candidateMembers, leaderAddress)
			if err != nil {
				logger.Warn("Instance placement scriptlet refused the instance", logger.Ctx{"project": targetProjectName, "instance": req.Name, "err": err})
				return response.SmartError(fmt.Errorf("Failed instance placement scriptlet: %w", err))
			}
		}

		// If no target member was selected yet, pick the member with the least number of instances.
		if targetMemberInfo == nil && len(candidateMembers) > 0 {
			targetMemberInfo = &candidateMembers[0]
		}

		if targetMemberInfo == nil {
			return response.InternalError(errors.New("Couldn't find a cluster member for the instance"))
		}
	}

	// Record the cluster group as a volatile config key if present.
	if !clusterNotification && !clusterInternal && targetGroupName != "" {
		req.Config["volatile.cluster.group"] = targetGroupName
	}

	if targetMemberInfo != nil && targetMemberInfo.Address != "" && targetMemberInfo.Name != s.ServerName {
		client, err := cluster.Connect(targetMemberInfo.Address, s.Endpoints.NetworkCert(), s.ServerCert(), r, true)
		if err != nil {
			return response.SmartError(err)
		}

		client = client.UseProject(targetProjectName)
		client = client.UseTarget(targetMemberInfo.Name)

		logger.Debug("Forward instance post request", logger.Ctx{"local": s.ServerName, "target": targetMemberInfo.Name, "targetAddress": targetMemberInfo.Address})
		op, err := client.CreateInstance(req)
		if err != nil {
			return response.SmartError(err)
		}

		opAPI := op.Get()
		return operations.ForwardedOperationResponse(&opAPI)
	}

	switch req.Source.Type {
	case "image":
		return createFromImage(s, r, *targetProject, profiles, sourceImage, sourceImageRef, &req)
	case "none":
		return createFromNone(s, r, targetProjectName, profiles, &req)
	case "migration":
		return createFromMigration(r.Context(), s, r, targetProjectName, profiles, &req)
	case "copy":
		return createFromCopy(r.Context(), s, r, targetProjectName, profiles, &req)
	default:
		return response.BadRequest(fmt.Errorf("Unknown source type %s", req.Source.Type))
	}
}

func instanceFindStoragePool(ctx context.Context, s *state.State, projectName string, req *api.InstancesPost) (string, string, string, map[string]string, response.Response) {
	// Grab the container's root device if one is specified
	storagePool := ""
	storagePoolProfile := ""

	localRootDiskDeviceKey, localRootDiskDevice, _ := internalInstance.GetRootDiskDevice(req.Devices)
	if localRootDiskDeviceKey != "" {
		storagePool = localRootDiskDevice["pool"]
	}

	// Handle copying/moving between two storage-api instances.
	if storagePool != "" {
		err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.GetStoragePoolID(ctx, storagePool)

			return err
		})
		if response.IsNotFoundError(err) {
			storagePool = ""
			// Unset the local root disk device storage pool if not
			// found.
			localRootDiskDevice["pool"] = ""
		}
	}

	// If we don't have a valid pool yet, look through profiles
	if storagePool == "" {
		err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			for _, pName := range req.Profiles {
				_, p, err := tx.GetProfile(ctx, projectName, pName)
				if err != nil {
					return err
				}

				k, v, _ := internalInstance.GetRootDiskDevice(p.Devices)
				if k != "" && v["pool"] != "" {
					// Keep going as we want the last one in the profile chain
					storagePool = v["pool"]
					storagePoolProfile = pName
				}
			}

			return nil
		})
		if err != nil {
			return "", "", "", nil, response.SmartError(err)
		}
	}

	// If there is just a single pool in the database, use that
	if storagePool == "" {
		logger.Debug("No valid storage pool in the container's local root disk device and profiles found")

		var pools []string

		err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			var err error

			pools, err = tx.GetStoragePoolNames(ctx)

			return err
		})
		if err != nil {
			if response.IsNotFoundError(err) {
				return "", "", "", nil, response.BadRequest(errors.New("This instance does not have any storage pools configured"))
			}

			return "", "", "", nil, response.SmartError(err)
		}

		if len(pools) == 1 {
			storagePool = pools[0]
		}
	}

	return storagePool, storagePoolProfile, localRootDiskDeviceKey, localRootDiskDevice, nil
}

func clusterCopyContainerInternal(ctx context.Context, s *state.State, r *http.Request, source instance.Instance, projectName string, profiles []api.Profile, req *api.InstancesPost) response.Response {
	// Match local copies by never transferring the source's running state.
	req.Source.Live = false

	// A copy uses its source's architecture.
	architecture, err := osarch.ArchitectureName(source.Architecture())
	if err != nil {
		return response.InternalError(err)
	}

	req.Architecture = architecture

	// Locate the source of the container
	var nodeAddress string
	err = s.DB.Cluster.Transaction(r.Context(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error

		// Load source node.
		nodeAddress, err = tx.GetNodeAddressOfInstance(ctx, source.Project().Name, source.Name())
		if err != nil {
			return fmt.Errorf("Failed to get address of instance's member: %w", err)
		}

		return nil
	})
	if err != nil {
		return response.SmartError(err)
	}

	if nodeAddress == "" {
		return response.BadRequest(errors.New("The source instance is currently offline"))
	}

	// Connect to the container source
	client, err := cluster.Connect(nodeAddress, s.Endpoints.NetworkCert(), s.ServerCert(), r, false)
	if err != nil {
		return response.SmartError(err)
	}

	client = client.UseProject(source.Project().Name)

	// Setup websockets
	var opAPI api.Operation
	if internalInstance.IsSnapshot(req.Source.Source) {
		cName, sName, _ := api.GetParentAndSnapshotName(req.Source.Source)

		pullReq := api.InstanceSnapshotPost{
			Migration: true,
			Live:      req.Source.Live,
		}

		op, err := client.MigrateInstanceSnapshot(cName, sName, pullReq)
		if err != nil {
			return response.SmartError(err)
		}

		opAPI = op.Get()
	} else {
		instanceOnly := req.Source.InstanceOnly
		pullReq := api.InstancePost{
			Migration:         true,
			Live:              req.Source.Live,
			InstanceOnly:      instanceOnly,
			Devices:           req.Devices,
			AllowInconsistent: req.Source.AllowInconsistent,
		}

		op, err := client.MigrateInstance(req.Source.Source, pullReq)
		if err != nil {
			return response.SmartError(err)
		}

		opAPI = op.Get()
	}

	websockets := map[string]string{}
	for k, v := range opAPI.Metadata {
		vStr, ok := v.(string)
		if !ok {
			continue
		}

		websockets[k] = vStr
	}

	// Reset the source for a migration
	req.Source.Type = "migration"
	req.Source.Certificate = string(s.Endpoints.NetworkCert().PublicKey())
	req.Source.Mode = "pull"
	req.Source.Operation = fmt.Sprintf("https://%s/%s/operations/%s", nodeAddress, version.APIVersion, opAPI.ID)
	req.Source.Websockets = websockets
	req.Source.Source = ""
	req.Source.Project = ""

	// Run the migration (internally, keeping the request for the requestor).
	return createFromMigrationSource(ctx, s, r, projectName, profiles, req, true, localRefreshSource(source, projectName, req))
}

func instanceCreateFinish(s *state.State, req *api.InstancesPost, args db.InstanceArgs, op *operations.Operation) error {
	if req == nil || !req.Start {
		return nil
	}

	// Start the instance.
	inst, err := instance.LoadByProjectAndName(s, args.Project, args.Name)
	if err != nil {
		return fmt.Errorf("Failed to load the instance: %w", err)
	}

	inst.SetOperation(op)

	return inst.Start(false)
}
