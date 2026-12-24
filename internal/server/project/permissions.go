package project

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/db/cluster"
	deviceconfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/idmap"
	"github.com/lxc/incus/v7/shared/units"
	"github.com/lxc/incus/v7/shared/util"
)

// HiddenStoragePools returns a list of storage pools that should be hidden from users of the project.
func HiddenStoragePools(ctx context.Context, tx *db.ClusterTx, projectName string, allPoolNames []string) ([]string, error) {
	dbProject, err := cluster.GetProject(ctx, tx.Tx(), projectName)
	if err != nil {
		return nil, fmt.Errorf("Failed getting project: %w", err)
	}

	project, err := dbProject.ToAPI(ctx, tx.Tx())
	if err != nil {
		return nil, err
	}

	hiddenPools := []string{}
	for _, poolName := range allPoolNames {
		if !StoragePoolAllowed(project.Config, poolName) {
			hiddenPools = append(hiddenPools, poolName)
		}
	}

	return hiddenPools, nil
}

// AllowImageDownload returns an error if any project-specific restriction is violated when downloading a new image.
func AllowImageDownload(tx *db.ClusterTx, projectName string, uri string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	// Check if we have image server restrictions.
	if util.IsTrue(info.Project.Config["restricted"]) && info.Project.Config["restricted.images.servers"] != "" {
		u, err := url.Parse(uri)
		if err != nil {
			return err
		}

		servers := util.SplitNTrimSpace(info.Project.Config["restricted.images.servers"], ",", -1, false)
		if !slices.Contains(servers, u.Host) {
			return fmt.Errorf("Image server %q isn't allowed in this project", u.Host)
		}
	}

	return nil
}

// AllowInstanceCreation returns an error if any project-specific limit or
// restriction is violated when creating a new instance.
func AllowInstanceCreation(tx *db.ClusterTx, projectName string, req api.InstancesPost) error {
	return allowInstanceCreation(tx, projectName, req, false)
}

// CheckInstanceAfterBackupImport checks limits and restrictions after a backup import, counting the recorded instance once.
func CheckInstanceAfterBackupImport(tx *db.ClusterTx, projectName string, req api.InstancesPost) error {
	return allowInstanceCreation(tx, projectName, req, true)
}

func allowInstanceCreation(tx *db.ClusterTx, projectName string, req api.InstancesPost, imported bool) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	var instanceType instancetype.Type
	switch req.Type {
	case api.InstanceTypeContainer:
		instanceType = instancetype.Container
	case api.InstanceTypeVM:
		instanceType = instancetype.VM
	default:
		return fmt.Errorf("Unexpected instance type %q", req.Type)
	}

	if req.Profiles == nil {
		req.Profiles = []string{"default"}
	}

	if util.IsTrue(info.Project.Config["restricted"]) {
		err = checkMigrationSource(info.Project, req)
		if err != nil {
			return err
		}

		// Check if we have image server restrictions (local images have no server).
		if req.Source.Type == "image" && req.Source.Server != "" && info.Project.Config["restricted.images.servers"] != "" {
			u, err := url.Parse(req.Source.Server)
			if err != nil {
				return err
			}

			servers := util.SplitNTrimSpace(info.Project.Config["restricted.images.servers"], ",", -1, false)
			if !slices.Contains(servers, u.Host) {
				return fmt.Errorf("Image server %q isn't allowed in this project", u.Host)
			}
		}
	}

	// Count a recorded target once while retaining its current restriction coverage.
	replaced := -1
	if imported || (req.Source.Refresh && (req.Source.Type == "copy" || req.Source.Type == "migration")) {
		replaced = slices.IndexFunc(info.Instances, func(inst api.Instance) bool {
			return inst.Name == req.Name
		})
	}

	if replaced < 0 {
		err = checkInstanceCountLimit(info, instanceType)
		if err != nil {
			return err
		}

		err = checkTotalInstanceCountLimit(info)
		if err != nil {
			return err
		}
	}

	// Add the instance being created.
	info.Instances = append(info.Instances, api.Instance{
		Name:        req.Name,
		Project:     projectName,
		InstancePut: req.InstancePut,
		Type:        string(req.Type),
	})

	// Special case restriction checks on volatile.* keys.
	strip := false // nolint:staticcheck
	keepVMState := false

	if slices.Contains([]string{"copy", "migration", "backup"}, req.Source.Type) {
		// Allow stripping volatile keys if dealing with a copy, migration or backup.
		strip = true

		// A transferred VM state can only be restored with the QEMU layout it was started with.
		keepVMState = req.Stateful || req.Source.Live
	}

	err = checkRestrictionsOnVolatileConfig(
		info.Project, instanceType, req.Name, req.Config, map[string]string{}, strip, keepVMState,
	)
	if err != nil {
		return err
	}

	err = checkRestrictionsAndAggregateLimits(tx, info, replaced)
	if err != nil {
		return fmt.Errorf("Failed checking if instance creation allowed: %w", err)
	}

	// A refresh keeps the root disk of the recorded instance, whatever the request says.
	if replaced >= 0 && !imported {
		return nil
	}

	// A pool that is missing or unknown here is replaced later by the one of the profiles or the only pool, so any pool limit applies.
	inst := info.Instances[len(info.Instances)-1]
	_, root, _ := instance.GetRootDiskDevice(inst.Devices)
	unresolved := false
	if len(zeroRootDiskSizes(info.Project, inst, true)) > 0 {
		_, err = tx.GetStoragePoolID(context.Background(), root["pool"])
		unresolved = err != nil
	}

	return checkRootDiskSizes(info.Project, []api.Instance{inst}, nil, nil, unresolved)
}

// CheckLimits returns an error if the project's current instances and volumes exceed its limits.
// It is meant to run inside the transaction recording a new instance or volume, closing the window
// between the pre-creation check and the database insert.
// For the copy that a volume move records, movedVolumeID is the record of the moved volume, which the move deletes
// afterwards and isn't counted. Otherwise it is 0. The custom volumes of the record IDs in volumeSizes count with those
// sizes, as for the check before an instance refresh grows its dependent volumes.
func CheckLimits(tx *db.ClusterTx, projectName string, movedVolumeID int64, volumeSizes map[int64]string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	info.dropVolume(movedVolumeID)

	for i, volume := range info.Volumes {
		size, ok := volumeSizes[volume.ID]
		if ok {
			info.Volumes[i].Config = util.CloneMap(volume.Config)
			info.Volumes[i].Config["size"] = size
		}
	}

	err = checkCurrentInstanceCounts(info)
	if err != nil {
		return err
	}

	aggregateKeys := aggregateLimitKeys(info.Project)
	if len(aggregateKeys) == 0 {
		return nil
	}

	instances, err := expandInstancesConfigAndDevices(info.Instances, info.Profiles)
	if err != nil {
		return err
	}

	info.Instances = instances

	return checkAggregateLimits(info, aggregateKeys, false)
}

// CheckRecordedInstance returns an error if the project's current instances and volumes exceed its limits, or if the named
// instance violates its restrictions. It is meant to run inside the transaction recording a new instance, as the project or
// its profiles may have changed since the check before the creation. Other instances may predate a restriction.
func CheckRecordedInstance(tx *db.ClusterTx, projectName string, instanceName string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	err = checkCurrentInstanceCounts(info)
	if err != nil {
		return err
	}

	info.Moved = instanceName

	return checkRestrictionsAndAggregateLimits(tx, info, -1)
}

// checkCurrentInstanceCounts returns an error if the project has more instances than its limits allow.
func checkCurrentInstanceCounts(info *projectInfo) error {
	count, limit, err := getTotalInstanceCountLimit(info)
	if err != nil {
		return err
	}

	if limit >= 0 && count > limit {
		return fmt.Errorf("Reached maximum number of instances in project %q", info.Project.Name)
	}

	for _, instanceType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		count, limit, err := getInstanceCountLimit(info, instanceType)
		if err != nil {
			return err
		}

		if limit >= 0 && count > limit {
			return fmt.Errorf("Reached maximum number of instances of type %q in project %q", instanceType, info.Project.Name)
		}
	}

	return nil
}

// aggregateLimitKeys returns the limits of the project that apply to the sum of its instances and volumes.
func aggregateLimitKeys(project api.Project) []string {
	keys := []string{}
	for key := range project.Config {
		if slices.Contains(allAggregateLimits, key) || strings.HasPrefix(key, projectLimitDiskPool) {
			keys = append(keys, key)
		}
	}

	return keys
}

// AllowInstanceMigrationSource checks that the project restrictions allow the migration source of the request.
func AllowInstanceMigrationSource(tx *db.ClusterTx, projectName string, req api.InstancesPost) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	return checkMigrationSource(info.Project, req)
}

// AllowMigrationTarget refuses push mode migration in restricted projects, as the server would connect
// to an arbitrary remote URL.
func AllowMigrationTarget(tx *db.ClusterTx, projectName string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info != nil && util.IsTrue(info.Project.Config["restricted"]) {
		return errors.New("Restricted projects aren't allowed to use push mode migration")
	}

	return nil
}

// checkMigrationSource refuses pull mode migration in restricted projects, as the server would connect
// to an arbitrary remote URL, and container live migration unless low-level options are allowed, as
// CRIU would restore the runtime state supplied by the source as root.
func checkMigrationSource(project api.Project, req api.InstancesPost) error {
	if !util.IsTrue(project.Config["restricted"]) || req.Source.Type != "migration" {
		return nil
	}

	if req.Source.Mode == "pull" {
		return errors.New("Restricted projects aren't allowed to use pull mode migration")
	}

	if req.Source.Live && req.Type != api.InstanceTypeVM && project.Config["restricted.containers.lowlevel"] != "allow" {
		return errors.New("Restricted projects aren't allowed to use container live migration")
	}

	return nil
}

// Check that we have not exceeded the maximum total allotted number of instances for both containers and vms.
func checkTotalInstanceCountLimit(info *projectInfo) error {
	count, limit, err := getTotalInstanceCountLimit(info)
	if err != nil {
		return err
	}

	if limit >= 0 && count >= limit {
		return fmt.Errorf("Reached maximum number of instances in project %q", info.Project.Name)
	}

	return nil
}

func getTotalInstanceCountLimit(info *projectInfo) (int, int, error) {
	overallValue, ok := info.Project.Config["limits.instances"]
	if ok {
		limit, err := strconv.Atoi(overallValue)
		if err != nil {
			return -1, -1, err
		}

		return len(info.Instances), limit, nil
	}

	return len(info.Instances), -1, nil
}

// Check that we have not reached the maximum number of instances for this type.
func checkInstanceCountLimit(info *projectInfo, instanceType instancetype.Type) error {
	count, limit, err := getInstanceCountLimit(info, instanceType)
	if err != nil {
		return err
	}

	if limit >= 0 && count >= limit {
		return fmt.Errorf("Reached maximum number of instances of type %q in project %q", instanceType, info.Project.Name)
	}

	return nil
}

func getInstanceCountLimit(info *projectInfo, instanceType instancetype.Type) (int, int, error) {
	var key string
	switch instanceType {
	case instancetype.Container:
		key = "limits.containers"
	case instancetype.VM:
		key = "limits.virtual-machines"
	default:
		return -1, -1, fmt.Errorf("Unexpected instance type %q", instanceType)
	}

	instanceCount := 0
	for _, inst := range info.Instances {
		if inst.Type == instanceType.String() {
			instanceCount++
		}
	}

	value, ok := info.Project.Config[key]
	if ok {
		limit, err := strconv.Atoi(value)
		if err != nil || limit < 0 {
			return -1, -1, fmt.Errorf("Unexpected %q value: %q", key, value)
		}

		return instanceCount, limit, nil
	}

	return instanceCount, -1, nil
}

// Check restrictions on setting volatile.* keys.
func checkRestrictionsOnVolatileConfig(project api.Project, instanceType instancetype.Type, instanceName string, config, currentConfig map[string]string, strip bool, keepVMState bool) error {
	if !instance.IsVolatileConfigRestricted(project, instanceType.ToAPI()) {
		return nil
	}

	for key, value := range config {
		if !strings.HasPrefix(key, instance.ConfigVolatilePrefix) {
			continue
		}

		// Allow given safe volatile keys to be set
		if instance.IsSafeVolatileKey(key) {
			continue
		}

		if strip {
			// The recorded QEMU layout is server generated, not a user override.
			if keepVMState && instance.IsVMBootStateKey(key) {
				continue
			}

			delete(config, key)
			continue
		}

		currentValue, ok := currentConfig[key]
		if !ok {
			return fmt.Errorf("Setting %q on %s %q in project %q is forbidden", key, instanceType, instanceName, project.Name)
		}

		if currentValue != value {
			return fmt.Errorf("Changing %q on %s %q in project %q is forbidden", key, instanceType, instanceName, project.Name)
		}
	}

	return nil
}

// StripRestrictedVolatileConfig drops the unsafe volatile.* keys of an imported backup in restricted projects, keeping the on-disk idmap state.
func StripRestrictedVolatileConfig(tx *db.ClusterTx, projectName string, instanceType instancetype.Type, config map[string]string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	lastIdmap, ok := config["volatile.last_state.idmap"]

	// Never fails when stripping.
	_ = checkRestrictionsOnVolatileConfig(info.Project, instanceType, "", config, nil, true, false)

	if ok {
		config["volatile.last_state.idmap"] = lastIdmap
	}

	return nil
}

// Replace unsafe volatile.* keys that can't be restored from a snapshot with the instance's current values.
func restoreRestrictedVolatileConfig(project api.Project, instanceType instancetype.Type, config, currentConfig map[string]string) {
	if !instance.IsVolatileConfigRestricted(project, instanceType.ToAPI()) {
		return
	}

	for key := range config {
		if !strings.HasPrefix(key, instance.ConfigVolatilePrefix) || instance.IsSafeVolatileKey(key) {
			continue
		}

		// The on-disk idmap state and the boot state of a VM's saved state must come from the snapshot.
		if key == "volatile.last_state.idmap" || instance.IsVMBootStateKey(key) {
			continue
		}

		currentValue, ok := currentConfig[key]
		if !ok {
			delete(config, key)
			continue
		}

		config[key] = currentValue
	}
}

// projectLimitsDisk returns whether the project limits the disk space used on the pool.
func projectLimitsDisk(project api.Project, poolName string) bool {
	return project.Config["limits.disk"] != "" || project.Config[projectLimitDiskPool+poolName] != ""
}

// zeroRootDiskSizes returns the sizes of an expanded instance's root disk that are 0, so without a quota, where the project limits the disk space.
// With anyPool, a limit on any pool applies.
func zeroRootDiskSizes(project api.Project, inst api.Instance, anyPool bool) []string {
	_, root, err := instance.GetRootDiskDevice(inst.Devices)
	if err != nil {
		return nil
	}

	limited := projectLimitsDisk(project, root["pool"])
	for key := range project.Config {
		limited = limited || (anyPool && strings.HasPrefix(key, projectLimitDiskPool))
	}

	if !limited {
		return nil
	}

	var keys []string
	for _, key := range []string{"size", "size.state"} {
		// Missing and invalid sizes are refused with the totals, and only a VM has a state volume.
		if root[key] == "" || (key == "size.state" && inst.Type != instancetype.VM.String()) {
			continue
		}

		size, err := units.ParseByteSizeString(root[key])
		if err == nil && size == 0 {
			keys = append(keys, key)
		}
	}

	return keys
}

// checkRootDiskSizes returns an error if an expanded instance has a root disk without a quota where the project limits the disk space.
// For an update, the instances and profiles from before it are passed too, as an instance that had no quota already stays usable.
func checkRootDiskSizes(project api.Project, instances []api.Instance, oldInstances []api.Instance, oldProfiles []api.Profile, anyPool bool) error {
	for i, inst := range instances {
		keys := zeroRootDiskSizes(project, inst, anyPool)

		var oldKeys []string
		if len(keys) > 0 && oldInstances != nil {
			old, err := expandInstancesConfigAndDevices(oldInstances[i:i+1], oldProfiles)
			if err != nil {
				return err
			}

			oldKeys = zeroRootDiskSizes(project, old[0], anyPool)
		}

		for _, key := range keys {
			if !slices.Contains(oldKeys, key) {
				return fmt.Errorf("Root disks in project %q need a %s because of its disk limits", project.Name, key)
			}
		}
	}

	return nil
}

// AllowVolumeCreation returns an error if any project-specific limit or
// restriction is violated when creating a new custom volume in a project.
// For a refresh, volumeID is the record of the existing volume, which is counted once. It is 0 for a new volume.
func AllowVolumeCreation(tx *db.ClusterTx, projectName string, poolName string, volumeID int64, req api.StorageVolumesPost) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	// Restricted projects aren't allowed to use pull migration.
	if util.IsTrue(info.Project.Config["restricted"]) && req.Source.Type == "migration" && req.Source.Mode == "pull" {
		return errors.New("Restricted projects aren't allowed to use pull mode migration")
	}

	err = checkRestrictedVolumeConfig(tx, info, poolName, req.Config, nil)
	if err != nil {
		return err
	}

	// Reject explicit zero quotas while preserving validation of missing and invalid sizes.
	// A refresh can apply the size to an existing volume, so it needs one too.
	if projectLimitsDisk(info.Project, poolName) && (req.Config["size"] != "" || req.Source.Refresh) {
		size, err := units.ParseByteSizeString(req.Config["size"])
		if err == nil && size == 0 {
			return fmt.Errorf("Volumes in project %q need a size because of its disk limits", projectName)
		}
	}

	// Add the volume being created, or count the one being refreshed with the size of the request.
	info.dropVolume(volumeID)
	info.Volumes = append(info.Volumes, db.StorageVolumeArgs{
		Name:     req.Name,
		Config:   req.Config,
		PoolName: poolName,
	})

	err = checkRestrictionsAndAggregateLimits(tx, info, -1)
	if err != nil {
		return fmt.Errorf("Failed checking if volume creation allowed: %w", err)
	}

	return nil
}

// AllowBucketCreation returns an error if the project's storage pool restrictions forbid the pool.
func AllowBucketCreation(tx *db.ClusterTx, projectName string, poolName string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	if !StoragePoolAllowed(info.Project.Config, poolName) {
		return fmt.Errorf("Storage pool %q not allowed for project %q", poolName, projectName)
	}

	return nil
}

// AllowVolumeMove returns an error if moving the given custom volume into the target project would
// violate the project's limits or restrictions.
func AllowVolumeMove(tx *db.ClusterTx, srcProjectName string, volumeID int64, projectName string, poolName string, vol *api.StorageVolume, newName string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	// Reject explicit zero quotas, as for a new volume.
	if projectLimitsDisk(info.Project, poolName) && vol.Config["size"] != "" {
		size, err := units.ParseByteSizeString(vol.Config["size"])
		if err == nil && size == 0 {
			return fmt.Errorf("Volumes in project %q need a size because of its disk limits", projectName)
		}
	}

	// Drop the source volume from the totals when moving within the same project. Its name may also exist on other pools and cluster members.
	if srcProjectName == projectName {
		info.dropVolume(volumeID)
	}

	// Add the volume being moved.
	info.Volumes = append(info.Volumes, db.StorageVolumeArgs{
		Name:     newName,
		Config:   vol.Config,
		PoolName: poolName,
	})

	err = checkRestrictionsAndAggregateLimits(tx, info, -1)
	if err != nil {
		return fmt.Errorf("Failed checking if volume move allowed: %w", err)
	}

	return nil
}

// GetImageSpaceBudget returns how much disk space is left in the given project
// for writing images.
//
// If no limit is in place, return -1.
func GetImageSpaceBudget(tx *db.ClusterTx, projectName string) (int64, error) {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return -1, err
	}

	if info == nil {
		return -1, nil
	}

	// If "features.images" is not enabled, the budget is unlimited.
	if util.IsFalse(info.Project.Config["features.images"]) {
		return -1, nil
	}

	return getSpaceBudget(tx, info, "")
}

// GetSpaceBudget returns how much disk space is left in the given project on the given storage pool.
//
// If no pool is given, the data may be spread over all pools and the space left on them is added up.
//
// If no limit is in place, return -1.
func GetSpaceBudget(tx *db.ClusterTx, projectName string, poolName string) (int64, error) {
	// Check that the pool exists as a missing pool can't have a limit.
	if poolName != "" {
		_, err := tx.GetStoragePoolID(context.Background(), poolName)
		if err != nil {
			return -1, err
		}
	}

	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return -1, err
	}

	if info == nil {
		return -1, nil
	}

	return getSpaceBudget(tx, info, poolName)
}

func getSpaceBudget(tx *db.ClusterTx, info *projectInfo, poolName string) (int64, error) {
	// If no pool is given, the data may end up on any of them.
	poolNames := []string{poolName}
	if poolName == "" {
		var err error

		poolNames, err = tx.GetStoragePoolNames(context.Background())
		if err != nil && !api.StatusErrorCheck(err, http.StatusNotFound) {
			return -1, fmt.Errorf("Failed loading storage pool names: %w", err)
		}
	}

	// The pool limits only apply if all the pools the project can use have one.
	poolKeys := []string{}
	poolLimited := len(poolNames) > 0
	for _, name := range poolNames {
		if !StoragePoolAllowed(info.Project.Config, name) {
			continue
		}

		key := projectLimitDiskPool + name
		if info.Project.Config[key] == "" {
			poolLimited = false
			break
		}

		poolKeys = append(poolKeys, key)
	}

	keys := []string{}
	if info.Project.Config["limits.disk"] != "" {
		keys = append(keys, "limits.disk")
	}

	if poolLimited {
		keys = append(keys, poolKeys...)
	}

	// If neither "limits.disk" nor the pool limits apply, the budget is unlimited.
	if len(keys) == 0 && !poolLimited {
		return -1, nil
	}

	instances, err := expandInstancesConfigAndDevices(info.Instances, info.Profiles)
	if err != nil {
		return -1, err
	}

	info.Instances = instances

	totals, err := getTotalsAcrossProjectEntities(info, keys, false)
	if err != nil {
		return -1, err
	}

	// Get what's left of the project limit and on the pools together.
	parser := aggregateLimitConfigValueParsers["limits.disk"]
	budget := int64(-1)
	poolBudget := int64(0)
	for _, key := range keys {
		quota, err := parser(info.Project.Config[key])
		if err != nil {
			return -1, err
		}

		left := max(quota-totals[key], 0)
		if key == "limits.disk" {
			budget = left
		} else {
			poolBudget += left
		}
	}

	// Use the lowest of the two.
	if poolLimited && (budget < 0 || poolBudget < budget) {
		budget = poolBudget
	}

	return budget, nil
}

// Check that we would not violate the project limits or restrictions if we
// were to commit the given instances and profiles.
func checkRestrictionsAndAggregateLimits(tx *db.ClusterTx, info *projectInfo, replaced int) error {
	// List of config keys for which we need to check aggregate values
	// across all project instances.
	aggregateKeys := []string{}
	isRestricted := false

	for key, value := range info.Project.Config {
		if slices.Contains(allAggregateLimits, key) || strings.HasPrefix(key, projectLimitDiskPool) {
			aggregateKeys = append(aggregateKeys, key)
			continue
		}

		if key == "restricted" && util.IsTrue(value) {
			isRestricted = !info.Unchanged
			continue
		}
	}

	if len(aggregateKeys) == 0 && !isRestricted {
		return nil
	}

	instances, err := expandInstancesConfigAndDevices(info.Instances, info.Profiles)
	if err != nil {
		return err
	}

	info.Instances = instances

	// The expanded instance holds what it takes from its profiles.
	restricted := info
	if info.Moved != "" {
		restricted = &projectInfo{Project: info.Project}
		for _, inst := range info.Instances {
			if inst.Name == info.Moved {
				restricted.Instances = append(restricted.Instances, inst)
			}
		}
	}

	// Check pool usage restrictions.
	if isRestricted && info.Project.Config["restricted.storage-pools.access"] != "" {
		// Build a list of all the storage pools in use.
		pools := map[string]int{}

		for _, profile := range restricted.Profiles {
			for _, dev := range profile.Devices {
				if dev["type"] == "disk" && dev["pool"] != "" {
					pools[dev["pool"]]++
				}
			}
		}

		for _, inst := range restricted.Instances {
			for _, dev := range inst.Devices {
				if dev["type"] == "disk" && dev["pool"] != "" {
					pools[dev["pool"]]++
				}
			}
		}

		for _, vol := range restricted.Volumes {
			pools[vol.PoolName]++
		}

		// Check that those pools are allowed.
		for poolName := range pools {
			if !StoragePoolAllowed(info.Project.Config, poolName) {
				return fmt.Errorf("Storage pool %q is not accessible from this project", poolName)
			}
		}
	}

	// Keep current instances for restrictions and replace them only in aggregate accounting.
	aggregateInfo := info
	if replaced >= 0 {
		aggregateInfo = &projectInfo{
			Project:    info.Project,
			Profiles:   info.Profiles,
			Instances:  slices.Delete(slices.Clone(info.Instances), replaced, replaced+1),
			Volumes:    info.Volumes,
			ImagesSize: info.ImagesSize,
		}
	}

	err = checkAggregateLimits(aggregateInfo, aggregateKeys, false)
	if err != nil {
		return err
	}

	if isRestricted {
		err = checkRestrictions(info.Project, restricted.Instances, restricted.Profiles)
		if err != nil {
			return err
		}
	}

	return nil
}

func getAggregateLimits(info *projectInfo, aggregateKeys []string) (map[string]api.ProjectStateResource, error) {
	result := map[string]api.ProjectStateResource{}

	if len(aggregateKeys) == 0 {
		return result, nil
	}

	totals, err := getTotalsAcrossProjectEntities(info, aggregateKeys, true)
	if err != nil {
		return nil, err
	}

	for _, key := range aggregateKeys {
		limit := int64(-1)
		limitStr := info.Project.Config[key]
		if limitStr != "" {
			keyName := key

			// Handle pool-specific limits.
			if strings.HasPrefix(key, projectLimitDiskPool) {
				keyName = "limits.disk"
			}

			parser := aggregateLimitConfigValueParsers[keyName]
			limit, err = parser(limitStr)
			if err != nil {
				return nil, err
			}
		}

		resource := api.ProjectStateResource{
			Usage: totals[key],
			Limit: limit,
		}

		result[key] = resource
	}

	return result, nil
}

// checkAggregateLimits returns an error if the project exceeds one of its limits.
// A change of a project that exceeds a limit already is only refused if it raises the total, so that the project can get back under the limit.
// With skipUnset, instances and volumes whose use of a resource isn't configured are left out.
func checkAggregateLimits(info *projectInfo, aggregateKeys []string, skipUnset bool) error {
	if len(aggregateKeys) == 0 {
		return nil
	}

	totals, err := getTotalsAcrossProjectEntities(info, aggregateKeys, skipUnset)
	if err != nil {
		return fmt.Errorf("Failed getting usage of project entities: %w", err)
	}

	for _, key := range aggregateKeys {
		keyName := key

		// Handle pool-specific limits.
		if strings.HasPrefix(key, projectLimitDiskPool) {
			keyName = "limits.disk"
		}

		parser := aggregateLimitConfigValueParsers[keyName]
		limit, err := parser(info.Project.Config[key])
		if err != nil {
			return err
		}

		if totals[key] <= limit {
			continue
		}

		// A total at the highest value says nothing about the change.
		if info.Before != nil && totals[key] < math.MaxInt64 {
			before := *info.Before

			before.Instances, err = expandInstancesConfigAndDevices(before.Instances, before.Profiles)
			if err != nil {
				return err
			}

			oldTotals, err := getTotalsAcrossProjectEntities(&before, []string{key}, skipUnset)
			if err == nil && totals[key] <= oldTotals[key] {
				continue
			}
		}

		return fmt.Errorf("Reached maximum aggregate value %q for %q in project %q", info.Project.Config[key], key, info.Project.Name)
	}

	return nil
}

// parseHostIDMapRange parse the supplied list of host ID map ranges into a idmap.Entry slice.
func parseHostIDMapRange(isUID bool, isGID bool, listValue string) ([]idmap.Entry, error) {
	var idmaps []idmap.Entry

	for _, listItem := range util.SplitNTrimSpace(listValue, ",", -1, true) {
		rangeStart, rangeSize, err := util.ParseUint32Range(listItem)
		if err != nil {
			return nil, err
		}

		idmaps = append(idmaps, idmap.Entry{
			HostID:   int64(rangeStart),
			MapRange: int64(rangeSize),
			IsUID:    isUID,
			IsGID:    isGID,
			NSID:     -1, // We don't have this as we are just parsing host IDs.
		})
	}

	return idmaps, nil
}

// Check that the project's restrictions are not violated across the given
// instances and profiles.
func checkRestrictions(project api.Project, instances []api.Instance, profiles []api.Profile) error {
	containerConfigChecks := map[string]func(value string) error{}
	devicesChecks := map[string]func(value map[string]string) error{}

	allowContainerLowLevel := false
	allowContainerInterception := false
	allowVMLowLevel := false
	blockVMNesting := false
	requireIsolated := false
	var allowedIDMapHostUIDs, allowedIDMapHostGIDs []idmap.Entry

	for i := range allRestrictions {
		// Check if this particular restriction is defined explicitly in the project config.
		// If not, use the default value. Assign to local var so it doesn't change to the default value of
		// another restriction by time check functions run.
		// An empty value means the key is being unset, so the default value applies then too.
		restrictionKey := i
		restrictionValue := project.Config[restrictionKey]
		if restrictionValue == "" {
			restrictionValue = allRestrictions[restrictionKey]
		}

		switch restrictionKey {
		case "restricted.containers.interception":
			if restrictionValue == "full" {
				allowContainerInterception = true
			}

			for _, key := range allowableIntercept {
				containerConfigChecks[key] = func(instanceValue string) error {
					disabled := util.IsFalseOrEmpty(instanceValue)

					if restrictionValue != "allow" && restrictionValue != "full" && !disabled {
						return errors.New("Container syscall interception is forbidden")
					}

					return nil
				}
			}
		case "restricted.containers.nesting":
			containerConfigChecks["security.nesting"] = func(instanceValue string) error {
				if restrictionValue == "block" && util.IsTrue(instanceValue) {
					return errors.New("Container nesting is forbidden")
				}

				return nil
			}

		case "restricted.containers.lowlevel":
			if restrictionValue == "allow" {
				allowContainerLowLevel = true
			}

		case "restricted.containers.privilege":
			containerConfigChecks["security.privileged"] = func(instanceValue string) error {
				if restrictionValue != "allow" && util.IsTrue(instanceValue) {
					return errors.New("Privileged containers are forbidden")
				}

				return nil
			}

			requireIsolated = restrictionValue == "isolated"

			containerConfigChecks["security.idmap.isolated"] = func(instanceValue string) error {
				if restrictionValue == "isolated" && util.IsFalseOrEmpty(instanceValue) {
					return errors.New("Non-isolated containers are forbidden")
				}

				return nil
			}

		case "restricted.virtual-machines.lowlevel":
			if restrictionValue == "allow" {
				allowVMLowLevel = true
			}

		case "restricted.virtual-machines.nesting":
			if restrictionValue == "block" {
				blockVMNesting = true
			}

		case "restricted.devices.unix-char":
			devicesChecks["unix-char"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("Unix character devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.unix-block":
			devicesChecks["unix-block"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("Unix block devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.unix-hotplug":
			devicesChecks["unix-hotplug"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("Unix hotplug devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.infiniband":
			devicesChecks["infiniband"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("Infiniband devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.gpu":
			devicesChecks["gpu"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("GPU devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.usb":
			devicesChecks["usb"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("USB devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.pci":
			devicesChecks["pci"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("PCI devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.proxy":
			devicesChecks["proxy"] = func(device map[string]string) error {
				if restrictionValue != "allow" {
					return errors.New("Proxy devices are forbidden")
				}

				return nil
			}

		case "restricted.devices.nic":
			devicesChecks["nic"] = func(device map[string]string) error {
				// Check if the NICs are allowed at all.
				switch restrictionValue {
				case "block":
					return errors.New("Network devices are forbidden")
				case "managed":
					if device["network"] == "" {
						return errors.New("Only managed network devices are allowed")
					}
				}

				// The host-side interface name is the host's to pick.
				if restrictionValue != "allow" && device["host_name"] != "" {
					return errors.New("Setting the host interface name is forbidden")
				}

				// VLANs on a shared network aren't the project's to pick (nested OVN NICs are their own).
				if restrictionValue != "allow" && device["nested"] == "" {
					for _, key := range []string{"vlan", "vlan.tagged", "vlan.ingress"} {
						if device[key] != "" {
							return fmt.Errorf("Setting %q on network devices is forbidden", key)
						}
					}
				}

				// Check if the NIC's parent/network setting is allowed based on the
				// restricted.devices.nic and restricted.networks.access settings.
				if device["network"] != "" {
					if !NetworkAllowed(&project, device["network"], true) {
						return errors.New("Network not allowed in project")
					}
				} else if device["parent"] != "" {
					if !NetworkAllowed(&project, device["parent"], false) {
						return errors.New("Network not allowed in project")
					}
				}

				if device["failover"] != "" && !NetworkAllowed(&project, device["failover"], false) {
					return errors.New("Failover network not allowed in project")
				}

				if device["vrf"] != "" && !NetworkAllowed(&project, device["vrf"], false) {
					return errors.New("VRF not allowed in project")
				}

				return nil
			}

		case "restricted.devices.disk":
			devicesChecks["disk"] = func(device map[string]string) error {
				// The root device is always allowed, but the pool it references
				// must still be accessible (not equivalent to a size limit of 0).
				if device["path"] == "/" && device["pool"] != "" {
					if !StoragePoolAllowed(project.Config, device["pool"]) {
						return fmt.Errorf("Storage pool %q is not accessible from this project", device["pool"])
					}

					return nil
				}

				// Always allow the cloud-init config drive.
				if device["path"] == "" && device["source"] == "cloud-init:config" {
					return nil
				}

				// Always allow the agent config drive.
				if device["path"] == "" && device["source"] == "agent:config" {
					return nil
				}

				switch restrictionValue {
				case "block":
					return errors.New("Disk devices are forbidden")
				case "managed":
					if device["pool"] == "" {
						return errors.New("Attaching disks not backed by a pool is forbidden")
					}

				case "allow":
					if device["pool"] == "" {
						allowed, _ := CheckRestrictedDevicesDiskPaths(project.Config, device["source"])
						if !allowed {
							return fmt.Errorf("Disk source path %q not allowed", device["source"])
						}
					}
				}

				if device["pool"] != "" && !StoragePoolAllowed(project.Config, device["pool"]) {
					return fmt.Errorf("Storage pool %q is not accessible from this project", device["pool"])
				}

				// A dependent volume is deleted with the instance, so it can't be borrowed from another project.
				if device["pool"] != "" && util.IsTrue(device["dependent"]) && StorageVolumeProjectFromRecord(&project, db.StoragePoolVolumeTypeCustom) != project.Name {
					return errors.New("Dependent disks are forbidden when using the storage volumes of another project")
				}

				return nil
			}

		case "restricted.idmap.uid":
			var err error
			allowedIDMapHostUIDs, err = parseHostIDMapRange(true, false, restrictionValue)
			if err != nil {
				return fmt.Errorf("Failed parsing %q: %w", "restricted.idmap.uid", err)
			}

		case "restricted.idmap.gid":
			var err error
			allowedIDMapHostGIDs, err = parseHostIDMapRange(false, true, restrictionValue)
			if err != nil {
				return fmt.Errorf("Failed parsing %q: %w", "restricted.idmap.uid", err)
			}
		}
	}

	// Common config check logic between instances and profiles.
	entityConfigChecker := func(instType instancetype.Type, entityName string, config map[string]string) error {
		entityTypeLabel := instType.String()
		if instType == instancetype.Any {
			entityTypeLabel = "profile"
		}

		isContainerOrProfile := instType == instancetype.Container || instType == instancetype.Any
		isVMOrProfile := instType == instancetype.VM || instType == instancetype.Any

		// VM nesting is on by default, so when blocked, require it to be explicitly disabled.
		if blockVMNesting && instType == instancetype.VM && !util.IsFalse(config["security.nesting"]) {
			return fmt.Errorf(`Virtual machine nesting is forbidden on %s %q of project %q ("security.nesting" must be set to "false")`, entityTypeLabel, entityName, project.Name)
		}

		// Non-isolation is the default, so when isolation is required, the container must explicitly enable it.
		if requireIsolated && instType == instancetype.Container && util.IsFalseOrEmpty(config["security.idmap.isolated"]) {
			return fmt.Errorf(`Non-isolated containers are forbidden on %s %q of project %q ("security.idmap.isolated" must be set to "true")`, entityTypeLabel, entityName, project.Name)
		}

		// Container runtime state is restored by CRIU as root and may come from a backup or migration.
		if !allowContainerLowLevel && instType == instancetype.Container && util.IsTrue(config["migration.stateful"]) {
			return fmt.Errorf(`Stateful containers are forbidden on %s %q of project %q ("migration.stateful" must not be set to "true")`, entityTypeLabel, entityName, project.Name)
		}

		for key, value := range config {
			if ((isContainerOrProfile && !allowContainerLowLevel) || (isVMOrProfile && !allowVMLowLevel)) && key == "raw.idmap" {
				// If the low-level raw.idmap is used check whether the raw.idmap host IDs
				// are allowed based on the project's allowed ID map Host UIDs and GIDs.
				idmaps, err := idmap.NewSetFromIncusIDMap(value)
				if err != nil {
					return err
				}

				for i, entry := range idmaps.Entries {
					if !entry.HostIDsCoveredBy(allowedIDMapHostUIDs, allowedIDMapHostGIDs) {
						return fmt.Errorf(`Use of low-level "raw.idmap" element %d on %s %q of project %q is forbidden`, i, entityTypeLabel, entityName, project.Name)
					}

					// Container root must keep coming from the daemon's own allocation, otherwise a host
					// user mapped onto it would own the instance directory and its on-disk root files.
					if entry.NSID == 0 {
						return fmt.Errorf(`Use of low-level "raw.idmap" element %d on %s %q of project %q is forbidden`, i, entityTypeLabel, entityName, project.Name)
					}
				}

				// Skip the other checks.
				continue
			}

			// All of the interception options come with "full".
			intercept := allowContainerInterception && strings.HasPrefix(key, "security.syscalls.intercept")
			if isContainerOrProfile && !allowContainerLowLevel && !intercept && isContainerLowLevelOptionForbidden(key) {
				return fmt.Errorf("Use of low-level config %q on %s %q of project %q is forbidden", key, entityTypeLabel, entityName, project.Name)
			}

			// A percentage above 100 raises the CPU weight above every other instance's default.
			if isContainerOrProfile && !allowContainerLowLevel && key == "limits.cpu.allowance" {
				percent, isPercent := strings.CutSuffix(value, "%")
				if isPercent {
					n, err := strconv.Atoi(percent)
					if err == nil && n > 100 {
						return fmt.Errorf(`Use of "limits.cpu.allowance" above 100%% on %s %q of project %q is forbidden`, entityTypeLabel, entityName, project.Name)
					}
				}
			}

			if isVMOrProfile && !allowVMLowLevel && isVMLowLevelOptionForbidden(key) {
				return fmt.Errorf("Use of low-level config %q on %s %q of project %q is forbidden", key, entityTypeLabel, entityName, project.Name)
			}

			var checker func(value string) error
			if isContainerOrProfile {
				checker = containerConfigChecks[key]
			}

			if checker == nil {
				continue
			}

			err := checker(value)
			if err != nil {
				return fmt.Errorf("Invalid value %q for config %q on %s %q of project %q: %w", value, key, instType, entityName, project.Name, err)
			}
		}

		return nil
	}

	// Common devices check logic between instances and profiles.
	entityDevicesChecker := func(instType instancetype.Type, entityName string, devices map[string]map[string]string) error {
		entityTypeLabel := instType.String()
		if instType == instancetype.Any {
			entityTypeLabel = "profile"
		}

		for name, device := range devices {
			check, ok := devicesChecks[device["type"]]
			if !ok {
				continue
			}

			err := check(device)
			if err != nil {
				return fmt.Errorf("Invalid device %q on %s %q of project %q: %w", name, entityTypeLabel, entityName, project.Name, err)
			}
		}
		return nil
	}

	for _, inst := range instances {
		instType, err := instancetype.New(inst.Type)
		if err != nil {
			return err
		}

		err = entityConfigChecker(instType, inst.Name, inst.Config)
		if err != nil {
			return err
		}

		err = entityDevicesChecker(instType, inst.Name, inst.Devices)
		if err != nil {
			return err
		}
	}

	for _, profile := range profiles {
		err := entityConfigChecker(instancetype.Any, profile.Name, profile.Config)
		if err != nil {
			return err
		}

		err = entityDevicesChecker(instancetype.Any, profile.Name, profile.Devices)
		if err != nil {
			return err
		}
	}

	return nil
}

// CheckRestrictedDevicesDiskPaths checks whether the disk's source path is within the allowed paths specified in
// the project's restricted.devices.disk.paths config setting.
// If no allowed paths are specified in project, then it allows all paths, and returns true and empty string.
// If allowed paths are specified, and one matches, returns true and the matching allowed parent source path.
// Otherwise if sourcePath not allowed returns false and empty string.
func CheckRestrictedDevicesDiskPaths(projectConfig map[string]string, sourcePath string) (bool, string) {
	if projectConfig["restricted.devices.disk.paths"] == "" {
		return true, ""
	}

	// Clean, then add trailing slash, to ensure we are prefix matching on whole path.
	sourcePath = fmt.Sprintf("%s/", filepath.Clean(sourcePath))
	for parentSourcePath := range strings.SplitSeq(projectConfig["restricted.devices.disk.paths"], ",") {
		// Clean, then add trailing slash, to ensure we are prefix matching on whole path.
		parentSourcePathTrailing := fmt.Sprintf("%s/", filepath.Clean(parentSourcePath))
		if strings.HasPrefix(sourcePath, parentSourcePathTrailing) {
			return true, parentSourcePath
		}
	}

	return false, ""
}

var allAggregateLimits = []string{
	"limits.cpu",
	"limits.disk",
	"limits.memory",
	"limits.processes",
}

// allRestrictions lists all available 'restrict.*' config keys along with their default setting.
var allRestrictions = map[string]string{
	"restricted.backups":                   "block",
	"restricted.cluster.groups":            "",
	"restricted.cluster.target":            "block",
	"restricted.containers.nesting":        "block",
	"restricted.containers.interception":   "block",
	"restricted.containers.lowlevel":       "block",
	"restricted.containers.privilege":      "unprivileged",
	"restricted.virtual-machines.lowlevel": "block",
	"restricted.virtual-machines.nesting":  "allow",
	"restricted.devices.unix-char":         "block",
	"restricted.devices.unix-block":        "block",
	"restricted.devices.unix-hotplug":      "block",
	"restricted.devices.infiniband":        "block",
	"restricted.devices.gpu":               "block",
	"restricted.devices.usb":               "block",
	"restricted.devices.pci":               "block",
	"restricted.devices.proxy":             "block",
	"restricted.devices.nic":               "managed",
	"restricted.devices.disk":              "managed",
	"restricted.devices.disk.paths":        "",
	"restricted.idmap.uid":                 "",
	"restricted.idmap.gid":                 "",
	"restricted.images.servers":            "",
	"restricted.networks.access":           "",
	"restricted.snapshots":                 "block",
	"restricted.storage-pools.access":      "",
}

// allowableIntercept lists all syscall interception keys which may be allowed.
var allowableIntercept = []string{
	"security.syscalls.intercept.bpf",
	"security.syscalls.intercept.bpf.devices",
	"security.syscalls.intercept.mknod",
	"security.syscalls.intercept.mount",
	"security.syscalls.intercept.mount.fuse",
	"security.syscalls.intercept.setxattr",
	"security.syscalls.intercept.sysinfo",
}

// Return true if a low-level container option is forbidden.
func isContainerLowLevelOptionForbidden(key string) bool {
	if strings.HasPrefix(key, "security.syscalls.intercept") && !slices.Contains(allowableIntercept, key) {
		return true
	}

	if strings.HasPrefix(key, "security.bpffs") {
		return true
	}

	if slices.Contains([]string{
		"boot.autostart.delay",
		"boot.host_shutdown_action",
		"boot.host_shutdown_timeout",
		"linux.kernel_modules",
		"limits.memory.swap",
		"limits.memory.oom_priority",
		"raw.apparmor",
		"raw.idmap",
		"raw.lxc",
		"raw.seccomp",
		"security.guestapi.images",
		"security.idmap.base",
		"security.idmap.size",
		"security.selinux.domain",
		"security.selinux.label_rootfs",
		"security.selinux.level",
		"security.selinux.type",
	},
		key) {
		return true
	}

	return false
}

// Return true if a low-level VM option is forbidden.
func isVMLowLevelOptionForbidden(key string) bool {
	return slices.Contains([]string{
		"boot.autostart.delay",
		"boot.host_shutdown_action",
		"boot.host_shutdown_timeout",
		"limits.memory.hugepages",
		"limits.memory.oom_priority",
		"raw.apparmor",
		"raw.idmap",
		"raw.qemu",
		"raw.qemu.conf",
		"raw.qemu.qmp.early",
		"raw.qemu.qmp.post-start",
		"raw.qemu.qmp.pre-start",
		"raw.qemu.scriptlet",
		"security.selinux.domain",
		"security.selinux.label_rootfs",
		"security.selinux.level",
		"security.selinux.type",
	},
		key)
}

// AllowInstanceMove returns an error if any project-specific limit or restriction is violated when moving an instance within its project.
// The restrictions only cover the moved instance, and only when the move changes its configuration, so that
// neither it nor another instance that predates a restriction blocks the evacuation of a cluster member.
func AllowInstanceMove(tx *db.ClusterTx, projectName, instanceName string, instanceID int, req api.InstancePut) error {
	return allowInstanceUpdate(tx, projectName, instanceName, instanceID, req, instanceUpdateMove)
}

// AllowInstanceUpdateInPlace returns an error if any project-specific limit or restriction is violated when updating an existing instance.
// As the change is complete, a limit that the project exceeds already is only violated if the change raises the project's total.
func AllowInstanceUpdateInPlace(tx *db.ClusterTx, projectName, instanceName string, instanceID int, req api.InstancePut) error {
	return allowInstanceUpdate(tx, projectName, instanceName, instanceID, req, instanceUpdateInPlace)
}

// CheckInstanceUpdateLimits checks the project limits alone for an update that was allowed before, to be used in the transaction that records it.
func CheckInstanceUpdateLimits(tx *db.ClusterTx, projectName, instanceName string, instanceID int, req api.InstancePut) error {
	return allowInstanceUpdate(tx, projectName, instanceName, instanceID, req, instanceUpdateLimits)
}

// AllowSnapshotRestore checks project limits and restrictions for a snapshot restore, replacing unsafe volatile.* keys in req.Config.
func AllowSnapshotRestore(tx *db.ClusterTx, projectName, instanceName string, instanceID int, req api.InstancePut) error {
	return allowInstanceUpdate(tx, projectName, instanceName, instanceID, req, instanceUpdateRestore)
}

// instanceUpdateMode is the kind of change that allowInstanceUpdate checks.
type instanceUpdateMode int

const (
	instanceUpdateMove instanceUpdateMode = iota
	instanceUpdateInPlace
	instanceUpdateRestore
	instanceUpdateLimits
)

// allowInstanceUpdate checks a change of an existing instance, and fails if the name no longer belongs to the instance with the given ID.
func allowInstanceUpdate(tx *db.ClusterTx, projectName, instanceName string, instanceID int, req api.InstancePut, mode instanceUpdateMode) error {
	restore := mode == instanceUpdateRestore

	// The checks below use the type of the named instance, so it must be the one being updated.
	id, err := tx.GetInstanceID(context.Background(), projectName, instanceName)
	if err != nil {
		return err
	}

	if id != instanceID {
		return api.StatusErrorf(http.StatusConflict, "Instance %q was replaced by another instance", instanceName)
	}

	var updatedInstance *api.Instance
	var currentConfig map[string]string
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	// Change the instance being updated.
	oldInstances := slices.Clone(info.Instances)
	for i, inst := range info.Instances {
		if inst.Name != instanceName {
			continue
		}

		// Keep the recorded config to compare the volatile.* keys against.
		currentConfig = inst.Config

		// The volatile.* keys of an update that only has its limits checked again were allowed before.
		if mode == instanceUpdateLimits {
			currentConfig = req.Config
		}

		info.Instances[i].Profiles = req.Profiles
		info.Instances[i].Config = req.Config
		info.Instances[i].Devices = req.Devices
		updatedInstance = &info.Instances[i]
	}

	// The instance may have been renamed or deleted since the caller loaded it.
	if updatedInstance == nil {
		return api.StatusErrorf(http.StatusNotFound, "Instance %q not found", instanceName)
	}

	instType, err := instancetype.New(updatedInstance.Type)
	if err != nil {
		return err
	}

	// Snapshots carry server-generated volatile.* keys that legitimately differ from the instance.
	if restore {
		restoreRestrictedVolatileConfig(info.Project, instType, req.Config, currentConfig)
	} else {
		// Special case restriction checks on volatile.* keys, since we want to detect if they were changed or added.
		err = checkRestrictionsOnVolatileConfig(
			info.Project, instType, updatedInstance.Name, req.Config, currentConfig, false, false,
		)
		if err != nil {
			return err
		}
	}

	// An update replaces the whole config, so it can't drop unsafe volatile.* keys; a restore keeps its own rules.
	if !restore && instance.IsVolatileConfigRestricted(info.Project, instType.ToAPI()) {
		for key := range currentConfig {
			if !strings.HasPrefix(key, instance.ConfigVolatilePrefix) || instance.IsSafeVolatileKey(key) {
				continue
			}

			_, ok := req.Config[key]
			if !ok {
				return fmt.Errorf("Removing %q from %s %q in project %q is forbidden", key, instType, updatedInstance.Name, info.Project.Name)
			}
		}
	}

	if mode != instanceUpdateMove {
		info.Unchanged = mode == instanceUpdateLimits
		info.Before = &projectInfo{Project: info.Project, Profiles: info.Profiles, Instances: oldInstances, Volumes: info.Volumes, ImagesSize: info.ImagesSize}
	} else {
		info.Moved = updatedInstance.Name
		info.Unchanged = slices.ContainsFunc(oldInstances, func(inst api.Instance) bool {
			return inst.Name == instanceName && sameInstanceConfig(inst.InstancePut, req)
		})
	}

	err = checkRestrictionsAndAggregateLimits(tx, info, -1)
	if err != nil {
		return fmt.Errorf("Failed checking if instance update allowed: %w", err)
	}

	return checkRootDiskSizes(info.Project, info.Instances, oldInstances, info.Profiles, false)
}

// sameInstanceConfig returns whether two instance definitions have the same profiles, devices and configuration, leaving out the volatile.* keys.
func sameInstanceConfig(a api.InstancePut, b api.InstancePut) bool {
	settings := func(config map[string]string) map[string]string {
		config = maps.Clone(config)
		maps.DeleteFunc(config, func(key string, _ string) bool {
			return strings.HasPrefix(key, instance.ConfigVolatilePrefix)
		})

		return config
	}

	sameDevice := func(a map[string]string, b map[string]string) bool {
		return maps.Equal(a, b)
	}

	return slices.Equal(a.Profiles, b.Profiles) && maps.EqualFunc(a.Devices, b.Devices, sameDevice) && maps.Equal(settings(a.Config), settings(b.Config))
}

// checkRestrictedVolumeConfig returns an error if a restricted project attempts to set
// low-level volume options that are passed to filesystem or storage tooling running as root.
// Such projects may only use the pool's configured default or keep the volume's current value.
func checkRestrictedVolumeConfig(tx *db.ClusterTx, info *projectInfo, poolName string, config map[string]string, currentConfig map[string]string) error {
	if !util.IsTrue(info.Project.Config["restricted"]) {
		return nil
	}

	// Find the low-level options being changed.
	changed := map[string]string{}
	for key, value := range config {
		if key != "block.create_options" && !strings.HasPrefix(key, "linstor.raw.") {
			continue
		}

		currentValue, ok := currentConfig[key]
		if (ok && value == currentValue) || (key == "block.create_options" && value == "") {
			continue
		}

		changed[key] = value
	}

	// Raw LINSTOR properties can't be removed either.
	for key := range currentConfig {
		_, ok := config[key]
		if !ok && strings.HasPrefix(key, "linstor.raw.") {
			changed[key] = ""
		}
	}

	if len(changed) == 0 {
		return nil
	}

	_, pool, _, err := tx.GetStoragePool(context.Background(), poolName)
	if err != nil {
		return err
	}

	for key, value := range changed {
		if value == "" || value != pool.Config["volume."+key] {
			return fmt.Errorf("Storage volume option %q cannot be set in a restricted project", key)
		}
	}

	return nil
}

// AllowVolumeConfig returns an error if any project-specific restriction is
// violated by the effective config of a volume being created or updated.
func AllowVolumeConfig(tx *db.ClusterTx, projectName string, poolName string, config map[string]string, currentConfig map[string]string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	return checkRestrictedVolumeConfig(tx, info, poolName, config, currentConfig)
}

// AllowVolumeUpdate returns an error if any project-specific limit or
// restriction is violated when updating an existing custom volume.
func AllowVolumeUpdate(tx *db.ClusterTx, projectName string, poolName string, volumeID int64, req api.StorageVolumePut, currentConfig map[string]string) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	err = checkRestrictedVolumeConfig(tx, info, poolName, req.Config, currentConfig)
	if err != nil {
		return err
	}

	// If the disk space on the pool isn't limited or the size stays the same, there's nothing to do.
	if !projectLimitsDisk(info.Project, poolName) || req.Config["size"] == currentConfig["size"] {
		return nil
	}

	newSize, err := units.ParseByteSizeString(req.Config["size"])
	if err != nil {
		return err
	}

	// Without a size, the volume has no quota at all.
	if newSize <= 0 {
		return fmt.Errorf("Volumes in project %q need a size because of its disk limits", projectName)
	}

	currentSize, err := units.ParseByteSizeString(currentConfig["size"])
	if err != nil {
		return err
	}

	// Always allow shrinking, as the project may already exceed a limit.
	if newSize <= currentSize {
		return nil
	}

	// Change the volume being updated. Its name may also exist on other pools and cluster members.
	for i, volume := range info.Volumes {
		if volume.ID != volumeID {
			continue
		}

		info.Volumes[i].Config = req.Config
	}

	err = checkRestrictionsAndAggregateLimits(tx, info, -1)
	if err != nil {
		return fmt.Errorf("Failed checking if volume update allowed: %w", err)
	}

	return nil
}

// AllowProfileCreation checks that project limits and restrictions are not
// violated when creating a profile.
func AllowProfileCreation(tx *db.ClusterTx, projectName string, req api.ProfilesPost) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	// Add the profile being created.
	info.Profiles = append(info.Profiles, api.Profile{
		Name:       req.Name,
		ProfilePut: req.ProfilePut,
	})

	err = checkRestrictionsAndAggregateLimits(tx, info, -1)
	if err != nil {
		return fmt.Errorf("Failed checking if profile creation allowed: %w", err)
	}

	return nil
}

// AllowProfileUpdate checks that project limits and restrictions are not
// violated when changing a profile. A profile of the default project is also checked against the limits and restrictions of the projects that use it.
func AllowProfileUpdate(tx *db.ClusterTx, projectName, profileName string, req api.ProfilePut) error {
	err := allowProfileUpdate(tx, projectName, profileName, req, false)
	if err != nil || projectName != api.ProjectDefaultName {
		return err
	}

	// Projects without their own profiles use the ones of the default project.
	instances, err := tx.GetInstancesWithProfile(context.Background(), projectName, profileName)
	if err != nil {
		return fmt.Errorf("Failed getting the instances that use profile %q: %w", profileName, err)
	}

	delete(instances, projectName)

	for _, name := range slices.Sorted(maps.Keys(instances)) {
		err = allowProfileUpdate(tx, name, profileName, req, true)
		if err != nil {
			return err
		}
	}

	return nil
}

// allowProfileUpdate checks the change of a profile against one project whose instances use it.
func allowProfileUpdate(tx *db.ClusterTx, projectName, profileName string, req api.ProfilePut, shared bool) error {
	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil {
		return nil
	}

	// Change the profile being updated.
	info.Before = &projectInfo{Project: info.Project, Profiles: slices.Clone(info.Profiles), Instances: info.Instances, Volumes: info.Volumes, ImagesSize: info.ImagesSize}
	found := false
	for i, profile := range info.Profiles {
		if profile.Name != profileName {
			continue
		}

		info.Profiles[i].Config = req.Config
		info.Profiles[i].Devices = req.Devices
		found = true
	}

	// Refuse rather than pass an update we couldn't check (profile renamed or deleted meanwhile).
	if !found {
		return api.StatusErrorf(http.StatusNotFound, "Profile %q not found", profileName)
	}

	if shared {
		err = checkSharedProfileLimits(info)
		if err == nil {
			err = checkSharedProfileRestrictions(tx, info, profileName)
		}
	} else {
		err = checkRestrictionsAndAggregateLimits(tx, info, -1)
	}

	if err != nil {
		return fmt.Errorf("Failed checking if profile update allowed: %w", err)
	}

	return checkRootDiskSizes(info.Project, info.Instances, info.Before.Instances, info.Before.Profiles, false)
}

// checkSharedProfileLimits checks a change of a profile of the default project against the limits of another project that uses it.
// Its errors don't name instances or volumes, as whoever may change the profile may not be allowed to see them.
func checkSharedProfileLimits(info *projectInfo) error {
	before := *info.Before

	var err error
	before.Instances, err = expandInstancesConfigAndDevices(before.Instances, before.Profiles)
	if err != nil {
		return err
	}

	info.Instances, err = expandInstancesConfigAndDevices(info.Instances, info.Profiles)
	if err != nil {
		return err
	}

	for _, key := range aggregateLimitKeys(info.Project) {
		keys := []string{key}

		// An instance or a volume without a size, for example from before the limit was set, must not block the profile, but the change must not add one.
		_, err = getTotalsAcrossProjectEntities(info, keys, true)
		unknown := err != nil
		for i, inst := range info.Instances {
			_, errAfter := getInstanceLimits(inst, keys, false)
			_, errBefore := getInstanceLimits(before.Instances[i], keys, false)
			unknown = unknown || (errAfter != nil && errBefore == nil)
		}

		if unknown {
			return fmt.Errorf("The use of %q in project %q can't be determined with this profile", key, info.Project.Name)
		}

		err = checkAggregateLimits(info, keys, true)
		if err != nil {
			return err
		}
	}

	return nil
}

// checkSharedProfileRestrictions checks a changed profile of the default project, with the instances that use it, against the restrictions of another project.
// Like for the limits, its error doesn't tell what the project holds.
func checkSharedProfileRestrictions(tx *db.ClusterTx, info *projectInfo, profileName string) error {
	restricted := &projectInfo{Project: info.Project}

	// The limits are checked separately.
	aggregateKeys := aggregateLimitKeys(info.Project)
	restricted.Project.Config = maps.Clone(info.Project.Config)
	maps.DeleteFunc(restricted.Project.Config, func(key string, _ string) bool { return slices.Contains(aggregateKeys, key) })

	// Other profiles and instances aren't affected, so they can't block the change.
	for _, profile := range info.Profiles {
		if profile.Name == profileName {
			restricted.Profiles = append(restricted.Profiles, profile)
		}
	}

	instances, err := expandInstancesConfigAndDevices(info.Instances, info.Profiles)
	if err != nil {
		return err
	}

	for _, inst := range instances {
		if slices.Contains(inst.Profiles, profileName) {
			restricted.Instances = append(restricted.Instances, inst)
		}
	}

	err = checkRestrictionsAndAggregateLimits(tx, restricted, -1)
	if err != nil {
		return api.StatusErrorf(http.StatusForbidden, "Profile isn't allowed by the restrictions of project %q", info.Project.Name)
	}

	return nil
}

// AllowProjectUpdate checks the new config to be set on a project is valid.
func AllowProjectUpdate(tx *db.ClusterTx, projectName string, config map[string]string, changed []string) error {
	info, err := fetchProject(tx, projectName, false)
	if err != nil {
		return err
	}

	info.Instances, err = expandInstancesConfigAndDevices(info.Instances, info.Profiles)
	if err != nil {
		return err
	}

	// List of keys that need to check aggregate values across all project
	// instances.
	aggregateKeys := []string{}

	for _, key := range changed {
		if strings.HasPrefix(key, "restricted.") {
			project := api.Project{
				Name: projectName,
				ProjectPut: api.ProjectPut{
					Config: config,
				},
			}

			err := checkRestrictions(project, info.Instances, info.Profiles)
			if err != nil {
				return fmt.Errorf("Conflict detected when changing %q in project %q: %w", key, projectName, err)
			}

			continue
		}

		switch key {
		case "limits.instances":
			err := validateTotalInstanceCountLimit(info.Instances, config[key], projectName)
			if err != nil {
				return fmt.Errorf("Can't change limits.instances in project %q: %w", projectName, err)
			}

		case "limits.containers":
			fallthrough
		case "limits.virtual-machines":
			err := validateInstanceCountLimit(info.Instances, key, config[key], projectName)
			if err != nil {
				return fmt.Errorf("Can't change %q in project %q: %w", key, projectName, err)
			}

		case "limits.processes":
			fallthrough
		case "limits.cpu":
			fallthrough
		case "limits.memory":
			fallthrough
		case "limits.disk":
			aggregateKeys = append(aggregateKeys, key)
		}
	}

	if len(aggregateKeys) > 0 {
		totals, err := getTotalsAcrossProjectEntities(info, aggregateKeys, false)
		if err != nil {
			return err
		}

		for _, key := range aggregateKeys {
			err := validateAggregateLimit(totals, key, config[key])
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// Check that limits.instances, i.e. the total limit of containers/virtual machines allocated
// to the user is equal to or above the current count.
func validateTotalInstanceCountLimit(instances []api.Instance, value, project string) error {
	if value == "" {
		return nil
	}

	limit, err := strconv.Atoi(value)
	if err != nil {
		return err
	}

	count := len(instances)

	if limit < count {
		return fmt.Errorf(`"limits.instances" is too low: there currently are %d total instances in project %q`, count, project)
	}

	return nil
}

// Check that limits.containers or limits.virtual-machines is equal or above
// the current count.
func validateInstanceCountLimit(instances []api.Instance, key, value, project string) error {
	if value == "" {
		return nil
	}

	instanceType := countConfigInstanceType[key]
	limit, err := strconv.Atoi(value)
	if err != nil {
		return err
	}

	dbType, err := instancetype.New(string(instanceType))
	if err != nil {
		return err
	}

	count := 0
	for _, inst := range instances {
		if inst.Type == dbType.String() {
			count++
		}
	}

	if limit < count {
		return fmt.Errorf(`%q is too low: there currently are %d instances of type %s in project %q`, key, count, instanceType, project)
	}

	return nil
}

var countConfigInstanceType = map[string]api.InstanceType{
	"limits.containers":       api.InstanceTypeContainer,
	"limits.virtual-machines": api.InstanceTypeVM,
}

// Validates an aggregate limit, checking that the new value is not below the
// current total amount.
func validateAggregateLimit(totals map[string]int64, key, value string) error {
	if value == "" {
		return nil
	}

	keyName := key

	// Handle pool-specific limits.
	if strings.HasPrefix(key, projectLimitDiskPool) {
		keyName = "limits.disk"
	}

	parser := aggregateLimitConfigValueParsers[keyName]
	limit, err := parser(value)
	if err != nil {
		return fmt.Errorf("Invalid value %q for limit %q: %w", value, key, err)
	}

	total := totals[key]
	if limit < total {
		keyName := key

		// Handle pool-specific limits.
		if strings.HasPrefix(key, projectLimitDiskPool) {
			keyName = "limits.disk"
		}

		printer := aggregateLimitConfigValuePrinters[keyName]
		return fmt.Errorf("%q is too low: current total is %q", key, printer(total))
	}

	return nil
}

// Return true if the project has some limits or restrictions set.
func projectHasLimitsOrRestrictions(project api.Project) bool {
	for k, v := range project.Config {
		if strings.HasPrefix(k, "limits.") {
			return true
		}

		if k == "restricted" && util.IsTrue(v) {
			return true
		}
	}

	return false
}

// Hold information associated with the project, such as profiles and
// instances.
type projectInfo struct {
	Project    api.Project
	Profiles   []api.Profile
	Instances  []api.Instance
	Volumes    []db.StorageVolumeArgs
	ImagesSize int64

	// The project before a change of its instances or profiles, not set for one that adds something.
	Before *projectInfo

	// The name of an instance that moves within the project or was just recorded, the only one that the restrictions are checked for.
	Moved string

	// Set for a change that no restriction is checked for, such as a move that leaves the instance's configuration as it is.
	Unchanged bool
}

// dropVolume takes the volume with the record volumeID out of the totals.
func (i *projectInfo) dropVolume(volumeID int64) {
	i.Volumes = slices.DeleteFunc(i.Volumes, func(v db.StorageVolumeArgs) bool {
		return v.ID == volumeID
	})
}

// Fetch the given project from the database along with its profiles, instances
// and possibly custom volumes.
//
// If the skipIfNoLimits flag is true, then profiles, instances and volumes
// won't be loaded if the profile has no limits set on it, and nil will be
// returned.
func fetchProject(tx *db.ClusterTx, projectName string, skipIfNoLimits bool) (*projectInfo, error) {
	ctx := context.Background()
	dbProject, err := cluster.GetProject(ctx, tx.Tx(), projectName)
	if err != nil {
		return nil, fmt.Errorf("Fetch project database object: %w", err)
	}

	project, err := dbProject.ToAPI(ctx, tx.Tx())
	if err != nil {
		return nil, err
	}

	if skipIfNoLimits && !projectHasLimitsOrRestrictions(*project) {
		return nil, nil
	}

	profilesFilter := cluster.ProfileFilter{}

	// If the project has the profiles feature enabled, we use its own
	// profiles to expand the instances configs, otherwise we use the
	// profiles from the default project.
	defaultProject := api.ProjectDefaultName
	if projectName == api.ProjectDefaultName || util.IsTrue(project.Config["features.profiles"]) {
		profilesFilter.Project = &projectName
	} else {
		profilesFilter.Project = &defaultProject
	}

	dbProfiles, err := cluster.GetProfiles(ctx, tx.Tx(), profilesFilter)
	if err != nil {
		return nil, fmt.Errorf("Fetch profiles from database: %w", err)
	}

	dbProfileConfigs, err := cluster.GetReferencedProfileConfigs(ctx, tx.Tx(), dbProfiles)
	if err != nil {
		return nil, fmt.Errorf("Fetch profile configs from database: %w", err)
	}

	dbProfileDevices, err := cluster.GetReferencedProfileDevices(ctx, tx.Tx(), dbProfiles)
	if err != nil {
		return nil, fmt.Errorf("Fetch profile devices from database: %w", err)
	}

	profiles := make([]api.Profile, 0, len(dbProfiles))
	for _, profile := range dbProfiles {
		apiProfile, err := profile.ToAPI(ctx, tx.Tx(), dbProfileConfigs, dbProfileDevices)
		if err != nil {
			return nil, err
		}

		profiles = append(profiles, *apiProfile)
	}

	dbInstances, err := cluster.GetInstances(ctx, tx.Tx(), cluster.InstanceFilter{Project: &projectName})
	if err != nil {
		return nil, fmt.Errorf("Fetch project instances from database: %w", err)
	}

	dbInstanceIDs := make([]int, 0, len(dbInstances))
	for _, dbInstance := range dbInstances {
		dbInstanceIDs = append(dbInstanceIDs, dbInstance.ID)
	}

	dbInstanceConfigs, err := cluster.GetConfig(ctx, tx.Tx(), "instances", "instance", cluster.ConfigFilter{ReferenceID: dbInstanceIDs})
	if err != nil {
		return nil, fmt.Errorf("Fetch instance configs from database: %w", err)
	}

	dbInstanceDevices, err := cluster.GetDevices(ctx, tx.Tx(), "instances", "instance", cluster.DeviceFilter{ReferenceID: dbInstanceIDs})
	if err != nil {
		return nil, fmt.Errorf("Fetch instance devices from database: %w", err)
	}

	dbInstanceProfiles, err := cluster.GetAllInstanceProfiles(ctx, tx.Tx())
	if err != nil {
		return nil, fmt.Errorf("Fetch instance profiles from database: %w", err)
	}

	instances := make([]api.Instance, 0, len(dbInstances))
	for _, inst := range dbInstances {
		apiInstance, err := inst.ToAPI(ctx, tx.Tx(), dbInstanceConfigs, dbInstanceDevices, dbInstanceProfiles, dbProfileConfigs, dbProfileDevices)
		if err != nil {
			return nil, fmt.Errorf("Failed to get API data for instance %q in project %q: %w", inst.Name, inst.Project, err)
		}

		instances = append(instances, *apiInstance)
	}

	volumes, err := tx.GetCustomVolumesInProject(ctx, projectName)
	if err != nil {
		return nil, fmt.Errorf("Fetch project custom volumes from database: %w", err)
	}

	info := &projectInfo{
		Project:   *project,
		Profiles:  profiles,
		Instances: instances,
		Volumes:   volumes,
	}

	// The project's own images count against its disk limit.
	if projectName == api.ProjectDefaultName || util.IsTrue(project.Config["features.images"]) {
		images, err := cluster.GetImages(ctx, tx.Tx(), cluster.ImageFilter{Project: &projectName})
		if err != nil {
			return nil, fmt.Errorf("Fetch project images from database: %w", err)
		}

		for _, image := range images {
			if image.Size < 0 {
				return nil, fmt.Errorf("Invalid size for image %q in project %q: Negative value %d", image.Fingerprint, projectName, image.Size)
			}

			info.ImagesSize = addLimit(info.ImagesSize, image.Size)
		}
	}

	return info, nil
}

// Expand the configuration and devices of the given instances, taking the give
// project profiles into account.
func expandInstancesConfigAndDevices(instances []api.Instance, profiles []api.Profile) ([]api.Instance, error) {
	expandedInstances := make([]api.Instance, len(instances))

	// Index of all profiles by name.
	profilesByName := map[string]api.Profile{}
	for _, profile := range profiles {
		profilesByName[profile.Name] = profile
	}

	for i, inst := range instances {
		apiProfiles := make([]api.Profile, len(inst.Profiles))

		for j, name := range inst.Profiles {
			profile := profilesByName[name]
			apiProfiles[j] = profile
		}

		expandedInstances[i] = inst
		expandedInstances[i].Config = db.ExpandInstanceConfig(inst.Config, apiProfiles)
		expandedInstances[i].Devices = db.ExpandInstanceDevices(deviceconfig.NewDevices(inst.Devices), apiProfiles).CloneNative()
	}

	return expandedInstances, nil
}

// Sum of the effective values for the given limits across all project
// entities (instances and custom volumes).
func getTotalsAcrossProjectEntities(info *projectInfo, keys []string, skipUnset bool) (map[string]int64, error) {
	totals := map[string]int64{}

	for _, key := range keys {
		totals[key] = 0
		if key == "limits.disk" {
			totals[key] = info.ImagesSize
		}

		if key == "limits.disk" || strings.HasPrefix(key, projectLimitDiskPool) {
			poolName := ""
			fields := strings.SplitN(key, projectLimitDiskPool, 2)
			if len(fields) == 2 {
				poolName = fields[1]
			}

			for _, volume := range info.Volumes {
				if poolName != "" && volume.PoolName != poolName {
					continue
				}

				value, ok := volume.Config["size"]
				if !ok {
					if skipUnset {
						continue
					}

					return nil, fmt.Errorf(`Custom volume %q in project %q has no "size" config set`, volume.Name, info.Project.Name)
				}

				limit, err := units.ParseByteSizeString(value)
				if err != nil {
					return nil, fmt.Errorf(`Parse "size" for custom volume %q in project %q: %w`, volume.Name, info.Project.Name, err)
				}

				totals[key] = addLimit(totals[key], limit)
			}
		}
	}

	for _, inst := range info.Instances {
		limits, err := getInstanceLimits(inst, keys, skipUnset)
		if err != nil {
			return nil, err
		}

		for _, key := range keys {
			totals[key] = addLimit(totals[key], limits[key])
		}
	}

	return totals, nil
}

// addLimit adds an amount to a total, stopping at the highest value rather than wrapping around.
func addLimit(total int64, amount int64) int64 {
	if total > 0 && amount > math.MaxInt64-total {
		return math.MaxInt64
	}

	return total + amount
}

// Return the effective instance-level values for the limits with the given keys.
func getInstanceLimits(inst api.Instance, keys []string, skipUnset bool) (map[string]int64, error) {
	var err error
	limits := map[string]int64{}

	for _, key := range keys {
		var limit int64
		keyName := key

		// Handle pool-specific limits.
		if strings.HasPrefix(key, projectLimitDiskPool) {
			keyName = "limits.disk"
		}

		parser := aggregateLimitConfigValueParsers[keyName]

		if key == "limits.disk" || strings.HasPrefix(key, projectLimitDiskPool) {
			poolName := ""
			fields := strings.SplitN(key, projectLimitDiskPool, 2)
			if len(fields) == 2 {
				poolName = fields[1]
			}

			_, device, err := instance.GetRootDiskDevice(inst.Devices)
			if err != nil {
				return nil, fmt.Errorf("Failed getting root disk device for instance %q in project %q: %w", inst.Name, inst.Project, err)
			}

			if poolName != "" && device["pool"] != poolName {
				continue
			}

			value, ok := device["size"]
			if !ok || value == "" {
				if skipUnset {
					continue
				}

				return nil, fmt.Errorf(`Instance %q in project %q has no "size" config set on the root device either directly or via a profile`, inst.Name, inst.Project)
			}

			limit, err = parser(value)
			if err != nil {
				if skipUnset {
					continue
				}

				return nil, fmt.Errorf("Failed parsing %q for instance %q in project %q", key, inst.Name, inst.Project)
			}

			// Add size.state accounting for VM root disks.
			if inst.Type == instancetype.VM.String() {
				sizeStateValue, ok := device["size.state"]
				if !ok {
					// TODO: In case the VMs storage drivers config drive size isn't the default,
					// the limits accounting will be incorrect.
					sizeStateValue = deviceconfig.DefaultVMBlockFilesystemSize
				}

				sizeStateLimit, err := parser(sizeStateValue)
				if err != nil {
					if skipUnset {
						continue
					}

					return nil, fmt.Errorf("Failed parsing %q for instance %q in project %q", "size.state", inst.Name, inst.Project)
				}

				limit = addLimit(limit, sizeStateLimit)
			}
		} else {
			// Skip processing for 'limits.processes' if the instance type is VM,
			// as this limit is only applicable to containers.
			if key == "limits.processes" && inst.Type == instancetype.VM.String() {
				continue
			}

			value, ok := inst.Config[key]
			if !ok || value == "" {
				if skipUnset {
					continue
				}

				return nil, fmt.Errorf("Instance %q in project %q has no %q config, either directly or via a profile", inst.Name, inst.Project, key)
			}

			limit, err = parser(value)
			if err != nil {
				if skipUnset {
					continue
				}

				return nil, fmt.Errorf("Failed parsing %q for instance %q in project %q", key, inst.Name, inst.Project)
			}
		}

		limits[key] = limit
	}

	return limits, nil
}

var aggregateLimitConfigValueParsers = map[string]func(string) (int64, error){
	"limits.memory": func(value string) (int64, error) {
		if strings.HasSuffix(value, "%") {
			return -1, errors.New("Value can't be a percentage")
		}

		return units.ParseByteSizeString(value)
	},
	"limits.processes": func(value string) (int64, error) {
		limit, err := strconv.Atoi(value)
		if err != nil {
			return -1, err
		}

		// A negative value disables the instance limit and would lower the total.
		if limit < 0 {
			return -1, fmt.Errorf("Invalid value %q", value)
		}

		return int64(limit), nil
	},
	"limits.cpu": func(value string) (int64, error) {
		if strings.Contains(value, ",") || strings.Contains(value, "-") {
			return -1, errors.New("CPUs can't be pinned if project limits are used")
		}

		limit, err := strconv.Atoi(value)
		if err != nil {
			return -1, err
		}

		return int64(limit), nil
	},
	"limits.disk": func(value string) (int64, error) {
		return units.ParseByteSizeString(value)
	},
}

var aggregateLimitConfigValuePrinters = map[string]func(int64) string{
	"limits.memory": func(limit int64) string {
		return units.GetByteSizeStringIEC(limit, 1)
	},
	"limits.processes": func(limit int64) string {
		return fmt.Sprintf("%d", limit)
	},
	"limits.cpu": func(limit int64) string {
		return fmt.Sprintf("%d", limit)
	},
	"limits.disk": func(limit int64) string {
		return units.GetByteSizeStringIEC(limit, 1)
	},
}

// FilterUsedBy filters a UsedBy list based on project access.
func FilterUsedBy(authorizer auth.Authorizer, r *http.Request, entries []string) []string {
	// The endpoints of projects and server-wide objects are called without a project, which the authorizer then takes for
	// the default one. Check an entry in its own project there.
	requests := map[string]*http.Request{}
	projectRequest := func(projectName string) *http.Request {
		if request.QueryParam(r, "project") != "" {
			return r
		}

		projectReq, ok := requests[projectName]
		if !ok {
			projectReq = r.Clone(r.Context())
			query := projectReq.URL.Query()
			query.Set("project", projectName)
			projectReq.URL.RawQuery = query.Encode()
			requests[projectName] = projectReq
		}

		return projectReq
	}

	// Filter the entries.
	usedBy := []string{}
	for _, entry := range entries {
		var object auth.Object

		entityType, projectName, location, pathArgs, err := cluster.URLToEntityType(entry)
		if err != nil {
			// Network address sets, peers and zones aren't entity types.
			collection, name, collectionProject, ok := networkCollectionURL(entry)
			if ok {
				object = auth.ObjectNetworkZone(collectionProject, name)
				if collection == "network-address-sets" {
					object = auth.ObjectNetworkAddressSet(collectionProject, name)
				}

				err = authorizer.CheckPermission(r.Context(), projectRequest(collectionProject), object, auth.EntitlementCanView)
				if err == nil {
					usedBy = append(usedBy, entry)
				}

				continue
			}

			// Peers follow their network.
			networkName, networkProject, ok := networkPeerURL(entry)
			if !ok {
				continue
			}

			entityType = cluster.TypeNetwork
			projectName = networkProject
			pathArgs = []string{networkName}
		}

		switch entityType {
		case cluster.TypeImage:
			object = auth.ObjectImage(projectName, pathArgs[0])
		case cluster.TypeInstance:
			object = auth.ObjectInstance(projectName, pathArgs[0])
		case cluster.TypeNetwork:
			object = auth.ObjectNetwork(projectName, pathArgs[0])
		case cluster.TypeNetworkACL:
			object = auth.ObjectNetworkACL(projectName, pathArgs[0])
		case cluster.TypeProfile:
			object = auth.ObjectProfile(projectName, pathArgs[0])
		case cluster.TypeProject:
			object = auth.ObjectProject(pathArgs[0])
		case cluster.TypeStoragePool:
			object = auth.ObjectStoragePool(pathArgs[0])
		case cluster.TypeStorageVolume:
			object = auth.ObjectStorageVolume(projectName, pathArgs[0], pathArgs[1], pathArgs[2], location)
		case cluster.TypeStorageBucket:
			object = auth.ObjectStorageBucket(projectName, pathArgs[0], pathArgs[1], location)
		case cluster.TypeServer:
			object = auth.ObjectServer()
		default:
			continue
		}

		err = authorizer.CheckPermission(r.Context(), projectRequest(projectName), object, auth.EntitlementCanView)
		if err != nil {
			continue
		}

		usedBy = append(usedBy, entry)
	}

	return usedBy
}

// networkPeerURL returns the network and project of a network peer URL.
func networkPeerURL(entry string) (string, string, bool) {
	u, err := url.Parse(entry)
	if err != nil {
		return "", "", false
	}

	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) != 5 || parts[1] != "networks" || parts[3] != "peers" {
		return "", "", false
	}

	projectName := u.Query().Get("project")
	if projectName == "" {
		projectName = api.ProjectDefaultName
	}

	return parts[2], projectName, true
}

// networkCollectionURL returns the collection, name and project of a network address set or network zone URL.
func networkCollectionURL(entry string) (string, string, string, bool) {
	u, err := url.Parse(entry)
	if err != nil {
		return "", "", "", false
	}

	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) != 3 || !slices.Contains([]string{"network-address-sets", "network-zones"}, parts[1]) {
		return "", "", "", false
	}

	projectName := u.Query().Get("project")
	if projectName == "" {
		projectName = api.ProjectDefaultName
	}

	return parts[1], parts[2], projectName, true
}

// Return true if particular restriction in project is violated.
func projectHasRestriction(project *api.Project, restrictionKey string, blockValue string) bool {
	if util.IsFalseOrEmpty(project.Config["restricted"]) {
		return false
	}

	// An empty value is the same as an unset key.
	restrictionValue := project.Config[restrictionKey]
	if restrictionValue == "" {
		restrictionValue = allRestrictions[restrictionKey]
	}

	if restrictionValue == blockValue {
		return true
	}

	return false
}

// CheckClusterTargetRestriction check if user is allowed to use cluster member targeting.
func CheckClusterTargetRestriction(authorizer auth.Authorizer, r *http.Request, project *api.Project, targetFlag string) error {
	if projectHasRestriction(project, "restricted.cluster.target", "block") && targetFlag != "" {
		// Allow server administrators to move instances around even when restricted (node evacuation, ...)
		err := authorizer.CheckPermission(r.Context(), r, auth.ObjectServer(), auth.EntitlementCanOverrideClusterTargetRestriction)
		if err != nil && api.StatusErrorCheck(err, http.StatusForbidden) {
			return api.StatusErrorf(http.StatusForbidden, "This project doesn't allow cluster member targeting")
		} else if err != nil {
			return err
		}
	}

	return nil
}

// AllowBackupCreation returns an error if any project-specific restriction is violated
// when creating a new backup in a project.
func AllowBackupCreation(tx *db.ClusterTx, projectName string) error {
	ctx := context.Background()
	dbProject, err := cluster.GetProject(ctx, tx.Tx(), projectName)
	if err != nil {
		return err
	}

	project, err := dbProject.ToAPI(ctx, tx.Tx())
	if err != nil {
		return err
	}

	if projectHasRestriction(project, "restricted.backups", "block") {
		return fmt.Errorf("Project %q doesn't allow for backup creation", projectName)
	}

	return nil
}

// AllowBackupTarget returns an error if the project is restricted, as the server would upload the
// backup to an arbitrary remote URL.
func AllowBackupTarget(tx *db.ClusterTx, projectName string) error {
	ctx := context.Background()
	dbProject, err := cluster.GetProject(ctx, tx.Tx(), projectName)
	if err != nil {
		return err
	}

	project, err := dbProject.ToAPI(ctx, tx.Tx())
	if err != nil {
		return err
	}

	if util.IsTrue(project.Config["restricted"]) {
		return api.StatusErrorf(http.StatusForbidden, "Restricted projects aren't allowed to upload backups to a remote target")
	}

	return nil
}

// AllowSnapshotImport checks the project's restrictions against the snapshots received through a copy or migration.
func AllowSnapshotImport(tx *db.ClusterTx, projectName string, args ...db.InstanceArgs) error {
	if len(args) == 0 {
		return nil
	}

	info, err := fetchProject(tx, projectName, true)
	if err != nil {
		return err
	}

	if info == nil || !util.IsTrue(info.Project.Config["restricted"]) {
		return nil
	}

	snaps := make([]api.Instance, 0, len(args))
	for _, snapArgs := range args {
		profiles := make([]string, 0, len(snapArgs.Profiles))
		for _, profile := range snapArgs.Profiles {
			profiles = append(profiles, profile.Name)
		}

		snaps = append(snaps, api.Instance{
			Name:    snapArgs.Name,
			Project: projectName,
			Type:    snapArgs.Type.String(),
			InstancePut: api.InstancePut{
				Config:   snapArgs.Config,
				Devices:  snapArgs.Devices.CloneNative(),
				Profiles: profiles,
			},
		})
	}

	// A key that a restriction requires can come from a profile, as for an instance.
	snaps, err = expandInstancesConfigAndDevices(snaps, info.Profiles)
	if err != nil {
		return err
	}

	return checkRestrictions(info.Project, snaps, nil)
}

// AllowSnapshotCreation returns an error if any project-specific restriction is violated
// when creating a new snapshot in a project.
func AllowSnapshotCreation(p *api.Project) error {
	if projectHasRestriction(p, "restricted.snapshots", "block") {
		return fmt.Errorf("Project %q doesn't allow for snapshot creation", p.Name)
	}

	return nil
}

// GetRestrictedClusterGroups returns active cluster group restrictions, or nil when restrictions are disabled.
func GetRestrictedClusterGroups(p *api.Project) []string {
	if util.IsFalseOrEmpty(p.Config["restricted"]) {
		return nil
	}

	return util.SplitNTrimSpace(p.Config["restricted.cluster.groups"], ",", -1, true)
}

// AllowClusterMember returns nil if the given project is allowed to use the cluster member.
func AllowClusterMember(p *api.Project, member *db.NodeInfo) error {
	clusterGroupsAllowed := GetRestrictedClusterGroups(p)

	if util.IsTrue(p.Config["restricted"]) && len(clusterGroupsAllowed) > 0 {
		for _, memberGroupName := range member.Groups {
			if slices.Contains(clusterGroupsAllowed, memberGroupName) {
				return nil
			}
		}

		return fmt.Errorf("Project isn't allowed to use this cluster member: %q", member.Name)
	}

	return nil
}

// AllowClusterGroup returns nil if the given project is allowed to use the cluster groupName.
func AllowClusterGroup(p *api.Project, groupName string) error {
	clusterGroupsAllowed := GetRestrictedClusterGroups(p)

	// Skip the check if the project is not restricted
	if util.IsFalseOrEmpty(p.Config["restricted"]) {
		return nil
	}

	if len(clusterGroupsAllowed) > 0 && !slices.Contains(clusterGroupsAllowed, groupName) {
		return fmt.Errorf("Project isn't allowed to use this cluster group: %q", groupName)
	}

	return nil
}

// CheckMemberAllowed returns an error if the project isn't allowed to use the named cluster member.
func CheckMemberAllowed(ctx context.Context, tx *db.ClusterTx, projectName string, memberName string) error {
	dbProject, err := cluster.GetProject(ctx, tx.Tx(), projectName)
	if err != nil {
		return err
	}

	p, err := dbProject.ToAPI(ctx, tx.Tx())
	if err != nil {
		return err
	}

	if util.IsFalseOrEmpty(p.Config["restricted"]) || len(GetRestrictedClusterGroups(p)) == 0 {
		return nil
	}

	member, err := tx.GetNodeByName(ctx, memberName)
	if err != nil {
		return err
	}

	err = AllowClusterMember(p, &member)
	if err != nil {
		return api.StatusErrorf(http.StatusForbidden, "%s", err.Error())
	}

	return nil
}

// CheckTargetMember checks if the given targetMemberName is present in allMembers
// and is allowed for the project.
// If the target member is allowed it returns the resolved node information.
func CheckTargetMember(p *api.Project, targetMemberName string, allMembers []db.NodeInfo) (*db.NodeInfo, error) {
	// Find target member.
	for _, potentialMember := range allMembers {
		if potentialMember.Name == targetMemberName {
			// If restricted groups are specified then check member is in at least one of them.
			err := AllowClusterMember(p, &potentialMember)
			if err != nil {
				return nil, api.StatusErrorf(http.StatusForbidden, "%s", err.Error())
			}

			return &potentialMember, nil
		}
	}

	return nil, api.StatusErrorf(http.StatusNotFound, "Cluster member %q not found", targetMemberName)
}

// CheckTargetGroup checks if the given groupName is allowed for the project.
func CheckTargetGroup(ctx context.Context, tx *db.ClusterTx, p *api.Project, groupName string) error {
	// If restricted groups are specified then check the requested group is in the list.
	err := AllowClusterGroup(p, groupName)
	if err != nil {
		return api.StatusErrorf(http.StatusForbidden, "%s", err.Error())
	}

	// Check if the target group exists.
	targetGroupExists, err := cluster.ClusterGroupExists(ctx, tx.Tx(), groupName)
	if err != nil {
		return err
	}

	if !targetGroupExists {
		return api.StatusErrorf(http.StatusBadRequest, "Cluster group %q doesn't exist", groupName)
	}

	return nil
}

// CheckTarget checks if the given cluster target (member or group) is allowed.
// If target is a cluster member and is found in allMembers it returns the resolved node information object.
// If target is a cluster group it returns the cluster group name.
// In case of error, neither node information nor cluster group name gets returned.
func CheckTarget(ctx context.Context, authorizer auth.Authorizer, r *http.Request, tx *db.ClusterTx, p *api.Project, target string, allMembers []db.NodeInfo) (*db.NodeInfo, string, error) {
	// Extract the target.
	var targetGroupName string
	var targetMemberName string
	after, ok := strings.CutPrefix(target, "@")
	if ok {
		targetGroupName = after
	} else {
		targetMemberName = target
	}

	// Check manual cluster member targeting restrictions.
	err := CheckClusterTargetRestriction(authorizer, r, p, target)
	if err != nil {
		return nil, "", err
	}

	if targetMemberName != "" {
		member, err := CheckTargetMember(p, targetMemberName, allMembers)
		if err != nil {
			return nil, "", err
		}

		return member, "", nil
	} else if targetGroupName != "" {
		err := CheckTargetGroup(ctx, tx, p, targetGroupName)
		if err != nil {
			return nil, "", err
		}

		return nil, targetGroupName, nil
	}

	return nil, "", nil
}
