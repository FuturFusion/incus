package project_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// The images of a project count against its disk limit on every path, also in the total from before a change.
func TestDiskLimit_Images(t *testing.T) {
	refused := `Reached maximum aggregate value "3GiB" for "limits.disk" in project "p1"`
	size := func(value string) map[string]string { return map[string]string{"size": value} }

	setup := func(t *testing.T, profile map[string]string, root map[string]string, imageSize int64) (allowUpdate func(size string) error, allowProfile func(size string) error, allowRefresh func(size string) error) {
		tx := issue628Project(t, map[string]string{"limits.disk": "3GiB", "features.images": "true"}, instancetype.Container, profile, root)

		err := tx.CreateImage(context.Background(), "p1", "abcd", "abcd", imageSize, false, false, "x86_64", time.Now(), time.Time{}, nil, "container", []int64{})
		require.NoError(t, err)

		allowUpdate = func(value string) error {
			return project.AllowInstanceUpdateInPlace(tx, "p1", "c1", issue628ID(t, tx, "c1"), api.InstancePut{Profiles: []string{"prof"}, Devices: issue628Root(size(value))})
		}

		allowProfile = func(value string) error {
			return project.AllowProfileUpdate(tx, "p1", "prof", api.ProfilePut{Devices: issue628Root(size(value))})
		}

		allowRefresh = func(value string) error {
			return project.AllowInstanceCreation(tx, "p1", api.InstancesPost{Name: "c1", Type: api.InstanceTypeContainer, Source: api.InstanceSource{Type: "copy", Refresh: true}, InstancePut: api.InstancePut{Profiles: []string{"prof"}, Devices: issue628Root(size(value))}})
		}

		return allowUpdate, allowProfile, allowRefresh
	}

	// Both instances use 1GiB and the image 2GiB, so the project is over its limit.
	t.Run("instance", func(t *testing.T) {
		allow, _, _ := setup(t, nil, size("1GiB"), 2*1024*1024*1024)
		require.NoError(t, allow("1GiB"))
		require.ErrorContains(t, allow("2GiB"), refused)
	})

	t.Run("profile", func(t *testing.T) {
		_, allow, _ := setup(t, size("1GiB"), nil, 2*1024*1024*1024)
		require.NoError(t, allow("1GiB"))
		require.ErrorContains(t, allow("2GiB"), refused)
	})

	t.Run("refresh", func(t *testing.T) {
		_, _, allow := setup(t, nil, size("1GiB"), 1024*1024*1024)
		require.NoError(t, allow("1GiB"))
		require.ErrorContains(t, allow("2GiB"), refused)
	})

	t.Run("negative", func(t *testing.T) {
		allow, _, _ := setup(t, nil, size("1GiB"), -1024*1024*1024)
		require.ErrorContains(t, allow("1GiB"), "Invalid size for image")
	})
}
