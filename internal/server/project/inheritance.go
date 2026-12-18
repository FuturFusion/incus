package project

import (
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/shared/api"
)

// InheritsFromDefault returns whether the project reads the default project object through its inheritance and restrictions.
func InheritsFromDefault(p *api.Project, object auth.Object) bool {
	if p == nil || object.Project() != api.ProjectDefaultName {
		return false
	}

	elements := object.Elements()

	var projectName string

	switch object.Type() {
	case auth.ObjectTypeImage:
		projectName = ImageProjectFromRecord(p)
	case auth.ObjectTypeProfile:
		projectName = ProfileProjectFromRecord(p)
	case auth.ObjectTypeStorageBucket:
		projectName = StorageBucketProjectFromRecord(p)
	case auth.ObjectTypeNetworkZone:
		projectName = NetworkZoneProjectFromRecord(p)
	case auth.ObjectTypeNetwork:
		// An empty name would match an empty entry of restricted.networks.access.
		if len(elements) < 1 || elements[0] == "" {
			return false
		}

		// The project's network restrictions also decide which networks it can see.
		if !NetworkAllowed(p.Config, elements[0], true) {
			return false
		}

		projectName = NetworkProjectForNameFromRecord(p, elements[0])
	case auth.ObjectTypeStorageVolume:
		// The elements are the pool, the volume type, the volume name and an optional location.
		if len(elements) < 3 {
			return false
		}

		volumeType, ok := storageVolumeTypeFromName(elements[1])
		if !ok {
			return false
		}

		projectName = StorageVolumeProjectFromRecord(p, volumeType)
	default:
		return false
	}

	return projectName == api.ProjectDefaultName
}

// storageVolumeTypeFromName converts a storage volume type name to its database code.
func storageVolumeTypeFromName(volumeTypeName string) (int, bool) {
	switch volumeTypeName {
	case db.StoragePoolVolumeTypeNameContainer:
		return db.StoragePoolVolumeTypeContainer, true
	case db.StoragePoolVolumeTypeNameVM:
		return db.StoragePoolVolumeTypeVM, true
	case db.StoragePoolVolumeTypeNameImage:
		return db.StoragePoolVolumeTypeImage, true
	case db.StoragePoolVolumeTypeNameCustom:
		return db.StoragePoolVolumeTypeCustom, true
	}

	return -1, false
}
