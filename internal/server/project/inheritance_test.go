package project

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/shared/api"
)

func TestInheritsFromDefault(t *testing.T) {
	for _, tc := range []struct {
		name    string
		object  auth.Object
		feature string
		own     bool
		inherit bool
	}{
		{"image", auth.ObjectImage("default", "image"), "features.images", false, true},
		{"profile", auth.ObjectProfile("default", "profile"), "features.profiles", false, true},
		{"bucket", auth.ObjectStorageBucket("default", "pool", "bucket", ""), "features.storage.buckets", false, true},
		{"zone", auth.ObjectNetworkZone("default", "zone"), "features.networks.zones", false, true},
		{"network", auth.ObjectNetwork("default", "br0"), "features.networks", false, true},
		{"custom", auth.ObjectStorageVolume("default", "pool", "custom", "vol", ""), "features.storage.volumes", false, true},
		{"image-volume", auth.ObjectStorageVolume("default", "pool", "image", "vol", ""), "features.storage.volumes", true, true},
		{"container", auth.ObjectStorageVolume("default", "pool", "container", "vol", ""), "features.storage.volumes", false, false},
		{"vm", auth.ObjectStorageVolume("default", "pool", "virtual-machine", "vol", ""), "features.storage.volumes", false, false},
		{"unknown-volume", auth.ObjectStorageVolume("default", "pool", "unknown", "vol", ""), "features.storage.volumes", false, false},
		{"short-volume", auth.Object("storage_volume:default/pool"), "features.storage.volumes", false, false},
		{"empty-network", auth.Object("network:default/"), "features.networks", false, false},
		{"instance", auth.ObjectInstance("default", "instance"), "features.profiles", false, false},
		{"other-project", auth.ObjectProfile("other", "profile"), "features.profiles", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &api.Project{Name: "tenant", ProjectPut: api.ProjectPut{Config: map[string]string{tc.feature: "true"}}}
			require.Equal(t, tc.own, InheritsFromDefault(p, tc.object))
			p.Config[tc.feature] = "false"
			require.Equal(t, tc.inherit, InheritsFromDefault(p, tc.object))
		})
	}

	require.False(t, InheritsFromDefault(nil, auth.ObjectProfile("default", "profile")))
}

func TestInheritedNetworkRestrictions(t *testing.T) {
	for _, tc := range []struct {
		name     string
		features string
		access   string
		nic      string
		network  string
		want     bool
	}{
		{"shared", "true", "br-shared", "", "br-shared", true},
		{"not-shared", "true", "br-shared", "", "br-hidden", false},
		{"shared-blocked", "true", "br-shared", "block", "br-shared", false},
		{"inherited-allowed", "false", "br-allowed", "", "br-allowed", true},
		{"inherited-hidden", "false", "br-allowed", "", "br-hidden", false},
		{"empty-name", "true", "br-shared", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &api.Project{Name: "tenant", ProjectPut: api.ProjectPut{Config: map[string]string{
				"features.networks":          tc.features,
				"restricted":                 "true",
				"restricted.networks.access": tc.access,
				"restricted.devices.nic":     tc.nic,
			}}}
			object := auth.ObjectNetwork("default", tc.network)
			require.Equal(t, tc.want, InheritsFromDefault(p, object))
		})
	}
}
