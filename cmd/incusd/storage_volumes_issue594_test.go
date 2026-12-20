package main

import (
	"context"
	"maps"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/suite"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/db"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
)

// issue594Suite checks that the disk limits of a project hold for custom volumes, through the API and with real pools.
type issue594Suite struct {
	daemonTestSuite
}

// TestIssue594VolumeLimits runs the issue 594 tests.
func TestIssue594VolumeLimits(t *testing.T) {
	suite.Run(t, &issue594Suite{})
}

// issue594Volume is a block volume of a test row, without a size if that is empty.
type issue594Volume struct {
	pool string
	name string
	size string
}

// run calls f with a client and two dir pools, "pa" and "pb", using the real storage drivers.
func (s *issue594Suite) run(f func(client incus.InstanceServer)) {
	ctx := context.Background()
	st := s.d.State()

	for _, pool := range []string{"pa", "pb"} {
		_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, pool, "", "dir", map[string]string{"source": s.T().TempDir()})
		s.Req.NoError(err)

		err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.StoragePoolCreated(pool)
		})
		s.Req.NoError(err)

		for _, dir := range []string{"custom", "custom-snapshots"} {
			err := os.MkdirAll(internalUtil.VarPath("storage-pools", pool, dir), 0o711)
			s.Req.NoError(err)
		}
	}

	client, err := incus.ConnectIncusUnix(st.OS.GetUnixSocket(), nil)
	s.Req.NoError(err)

	mockMode, archiveWrapper, rsyncWrapper := s.d.os.MockMode, archive.RunWrapper, rsync.RunWrapper
	s.d.os.MockMode, archive.RunWrapper, rsync.RunWrapper = false, nil, nil

	defer func() {
		s.d.os.MockMode, archive.RunWrapper, rsync.RunWrapper = mockMode, archiveWrapper, rsyncWrapper
	}()

	f(client)
}

// project creates a project with its own volumes and returns a client for it.
func (s *issue594Suite) project(client incus.InstanceServer, name string, config map[string]string) incus.InstanceServer {
	projectConfig := api.ConfigMap{"features.storage.volumes": "true"}
	for k, v := range config {
		projectConfig[k] = v
	}

	err := client.CreateProject(api.ProjectsPost{Name: name, ProjectPut: api.ProjectPut{Config: projectConfig}})
	s.Require().NoError(err)

	return client.UseProject(name)
}

// create creates a block volume.
func (s *issue594Suite) create(client incus.InstanceServer, vol issue594Volume) error {
	config := api.ConfigMap{}
	if vol.size != "" {
		config["size"] = vol.size
	}

	return client.CreateStoragePoolVolume(vol.pool, api.StorageVolumesPost{Name: vol.name, Type: "custom", ContentType: "block", StorageVolumePut: api.StorageVolumePut{Config: config}})
}

// TestUpdate checks which updates of a volume the disk limits allow, with PUT and with PATCH.
func (s *issue594Suite) TestUpdate() {
	const (
		poolA    = "limits.disk.pool.pa"
		poolB    = "limits.disk.pool.pb"
		noSize   = "need a size because of its disk limits"
		noShrink = "Block volumes cannot be shrunk"
		remove   = "REMOVE"
	)

	exceeds := func(key string) string { return `for "` + key + `" in project` }
	v1 := []issue594Volume{{"pa", "v1", "10GiB"}}

	// Every row updates the volume "v1" on pool "pa".
	rows := []struct {
		name     string
		config   map[string]string
		volumes  []issue594Volume
		later    map[string]string // Project config set once the volumes exist.
		change   map[string]string
		wantErr  string
		wantSize string
	}{
		{name: "pool-grow-beyond", config: map[string]string{poolA: "20GiB"}, volumes: v1, change: map[string]string{"size": "30GiB"}, wantErr: exceeds(poolA), wantSize: "10GiB"},
		{name: "pool-grow-to-limit", config: map[string]string{poolA: "20GiB"}, volumes: v1, change: map[string]string{"size": "20GiB"}, wantSize: "20GiB"},
		{name: "total-grow-beyond", config: map[string]string{"limits.disk": "20GiB"}, volumes: v1, change: map[string]string{"size": "30GiB"}, wantErr: exceeds("limits.disk"), wantSize: "10GiB"},
		{name: "total-grow-to-limit", config: map[string]string{"limits.disk": "20GiB"}, volumes: v1, change: map[string]string{"size": "20GiB"}, wantSize: "20GiB"},
		{name: "both-grow-beyond-pool", config: map[string]string{"limits.disk": "100GiB", poolA: "20GiB"}, volumes: v1, change: map[string]string{"size": "30GiB"}, wantErr: exceeds(poolA), wantSize: "10GiB"},
		{name: "both-grow-beyond-total", config: map[string]string{"limits.disk": "20GiB", poolA: "100GiB"}, volumes: v1, change: map[string]string{"size": "30GiB"}, wantErr: exceeds("limits.disk"), wantSize: "10GiB"},
		{name: "grow-beyond-int64", config: map[string]string{poolA: "20GiB"}, volumes: []issue594Volume{{"pa", "v1", "1GiB"}, {"pa", "v2", "10GiB"}}, change: map[string]string{"size": "9223372036854775807"}, wantErr: exceeds(poolA), wantSize: "1GiB"},
		{name: "other-pool-limited", config: map[string]string{poolB: "20GiB"}, volumes: v1, change: map[string]string{"size": "30GiB"}, wantSize: "30GiB"},
		{name: "other-pool-limited-no-size", config: map[string]string{poolB: "20GiB"}, volumes: v1, change: map[string]string{"size": "0"}, wantSize: "0"},

		// The volume of the same name on the other pool keeps its own size: 30+10 and 25+30.
		{name: "same-name-fits", config: map[string]string{"limits.disk": "50GiB"}, volumes: []issue594Volume{{"pa", "v1", "10GiB"}, {"pb", "v1", "10GiB"}}, change: map[string]string{"size": "30GiB"}, wantSize: "30GiB"},
		{name: "same-name-exceeds", config: map[string]string{"limits.disk": "50GiB"}, volumes: []issue594Volume{{"pa", "v1", "10GiB"}, {"pb", "v1", "30GiB"}}, change: map[string]string{"size": "25GiB"}, wantErr: exceeds("limits.disk"), wantSize: "10GiB"},

		// The project already exceeds the limit. The driver can't shrink block volumes, so its error shows that the limit allowed it.
		{name: "over-same-size", volumes: []issue594Volume{{"pa", "v1", "30GiB"}, {"pa", "v2", "30GiB"}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"snapshots.schedule": "@daily"}, wantSize: "30GiB"},
		{name: "over-shrink", volumes: []issue594Volume{{"pa", "v1", "30GiB"}, {"pa", "v2", "30GiB"}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"size": "25GiB"}, wantErr: noShrink, wantSize: "30GiB"},
		{name: "over-equal-size", volumes: []issue594Volume{{"pa", "v1", "30GiB"}, {"pa", "v2", "30GiB"}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"size": "30720MiB"}, wantSize: "30720MiB"},
		{name: "over-grow", volumes: []issue594Volume{{"pa", "v1", "30GiB"}, {"pa", "v2", "30GiB"}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"size": "31GiB"}, wantErr: exceeds(poolA), wantSize: "30GiB"},

		// A volume without a size, and without a quota.
		{name: "zero-size", config: map[string]string{poolA: "20GiB"}, volumes: v1, change: map[string]string{"size": "0"}, wantErr: noSize, wantSize: "10GiB"},
		{name: "zero-size-total", config: map[string]string{"limits.disk": "20GiB"}, volumes: v1, change: map[string]string{"size": "0GiB"}, wantErr: noSize, wantSize: "10GiB"},
		{name: "empty-size", config: map[string]string{poolA: "20GiB"}, volumes: v1, change: map[string]string{"size": ""}, wantErr: noSize, wantSize: "10GiB"},
		{name: "removed-size", config: map[string]string{poolA: "20GiB"}, volumes: v1, change: map[string]string{"size": remove}, wantErr: noSize, wantSize: "10GiB"},
		{name: "unlimited-empty-size", volumes: v1, change: map[string]string{"size": ""}, wantSize: ""},
		{name: "unlimited-removed-size", volumes: v1, change: map[string]string{"size": remove}, wantSize: ""},
		{name: "unsized-other-key", volumes: []issue594Volume{{"pa", "v1", ""}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"snapshots.schedule": "@daily"}, wantSize: ""},
		{name: "zero-size-other-key", volumes: []issue594Volume{{"pa", "v1", "0"}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"snapshots.schedule": "@daily"}, wantSize: "0"},
		{name: "unsized-add-size", volumes: []issue594Volume{{"pa", "v1", ""}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"size": "20GiB"}, wantSize: "20GiB"},
		{name: "unsized-add-beyond", volumes: []issue594Volume{{"pa", "v1", ""}}, later: map[string]string{poolA: "20GiB"}, change: map[string]string{"size": "30GiB"}, wantErr: exceeds(poolA), wantSize: ""},

		{name: "restricted-option", config: map[string]string{"restricted": "true"}, volumes: v1, change: map[string]string{"block.create_options": "-K"}, wantErr: "cannot be set in a restricted project", wantSize: "10GiB"},
	}

	s.run(func(admin incus.InstanceServer) {
		for _, row := range rows {
			for _, method := range []string{http.MethodPut, http.MethodPatch} {
				if method == http.MethodPatch && row.change["size"] == remove {
					continue // PATCH keeps a key that isn't in the request.
				}

				s.Run(row.name+"-"+method, func() {
					projectName := row.name + "-" + method
					client := s.project(admin, projectName, row.config)
					for _, vol := range row.volumes {
						err := s.create(client, vol)
						s.Require().NoError(err)
					}

					if row.later != nil {
						project, etag, err := admin.GetProject(projectName)
						s.Require().NoError(err)

						for k, v := range row.later {
							project.Config[k] = v
						}

						err = admin.UpdateProject(projectName, project.Writable(), etag)
						s.Require().NoError(err)
					}

					vol, etag, err := client.GetStoragePoolVolume("pa", "custom", "v1")
					s.Require().NoError(err)

					before := maps.Clone(vol.Config)
					req := api.StorageVolumePut{Config: api.ConfigMap{}}
					if method == http.MethodPut {
						req = vol.Writable()
					}

					for k, v := range row.change {
						if v == remove {
							delete(req.Config, k)
							continue
						}

						req.Config[k] = v
					}

					_, _, err = client.RawQuery(method, "/1.0/storage-pools/pa/volumes/custom/v1?project="+projectName, req, etag)
					if row.wantErr == "" {
						s.Require().NoError(err)
					} else {
						s.Require().ErrorContains(err, row.wantErr)
					}

					vol, _, err = client.GetStoragePoolVolume("pa", "custom", "v1")
					s.Require().NoError(err)
					s.Equal(row.wantSize, vol.Config["size"])

					if row.wantErr != "" {
						s.Equal(before, vol.Config, "A refused update changed the volume")
						return
					}

					for k, v := range row.change {
						if v == remove || v == "" {
							_, exists := vol.Config[k]
							s.False(exists, "Cleared key %q remains in the volume config", k)
							continue
						}

						s.Equal(v, vol.Config[k])
					}
				})
			}
		}
	})
}

// TestRestore checks that a restore with a size the limits refuse changes nothing.
func (s *issue594Suite) TestRestore() {
	s.run(func(admin incus.InstanceServer) {
		client := s.project(admin, "restore", map[string]string{"limits.disk.pool.pa": "20MiB"})
		err := s.create(client, issue594Volume{"pa", "v1", "5MiB"})
		s.Req.NoError(err)

		path := internalUtil.VarPath("storage-pools", "pa", "custom", "restore_v1", "root.img")
		write := func(data string) {
			f, err := os.OpenFile(path, os.O_WRONLY, 0)
			s.Req.NoError(err)

			_, err = f.WriteString(data)
			s.Req.NoError(err)

			err = f.Close()
			s.Req.NoError(err)
		}

		write("old")
		op, err := client.CreateStoragePoolVolumeSnapshot("pa", "custom", "v1", api.StorageVolumeSnapshotsPost{Name: "snap0"})
		s.Req.NoError(err)

		err = op.Wait()
		s.Req.NoError(err)

		write("new")

		for _, row := range []struct {
			size      string
			wantErr   string
			wantSize  string
			wantBytes int
			wantData  string
		}{
			{size: "30MiB", wantErr: `for "limits.disk.pool.pa" in project`, wantSize: "5MiB", wantBytes: 5 * 1024 * 1024, wantData: "new"},
			{size: "10MiB", wantSize: "10MiB", wantBytes: 10 * 1024 * 1024, wantData: "old"},
		} {
			err = client.UpdateStoragePoolVolume("pa", "custom", "v1", api.StorageVolumePut{Restore: "snap0", Config: api.ConfigMap{"size": row.size}}, "")
			if row.wantErr == "" {
				s.Req.NoError(err)
			} else {
				s.Req.ErrorContains(err, row.wantErr)
			}

			vol, _, err := client.GetStoragePoolVolume("pa", "custom", "v1")
			s.Req.NoError(err)
			s.Equal(row.wantSize, vol.Config["size"])

			content, err := os.ReadFile(path)
			s.Req.NoError(err)
			s.Req.Equal(row.wantBytes, len(content))
			s.Equal(row.wantData, string(content[:3]))
		}
	})
}

// TestRefresh checks that a refresh can't take away the quota of an existing volume where a disk limit applies.
func (s *issue594Suite) TestRefresh() {
	s.run(func(admin incus.InstanceServer) {
		client := s.project(admin, "refresh", map[string]string{"limits.disk.pool.pa": "20MiB"})
		for _, name := range []string{"source", "target"} {
			err := s.create(client, issue594Volume{"pa", name, "5MiB"})
			s.Req.NoError(err)
		}

		for name, size := range map[string]string{"zero": "0", "empty": ""} {
			s.Run(name, func() {
				req := api.StorageVolumesPost{
					Name:             "target",
					Type:             "custom",
					ContentType:      "block",
					Source:           api.StorageVolumeSource{Type: "copy", Name: "source", Pool: "pa", Refresh: true},
					StorageVolumePut: api.StorageVolumePut{Config: api.ConfigMap{"size": size}},
				}

				_, _, err := client.RawQuery(http.MethodPost, "/1.0/storage-pools/pa/volumes/custom?project=refresh", req, "")
				s.ErrorContains(err, "need a size because of its disk limits")
			})
		}
	})
}

// TestCreate checks that a volume without a quota can't be created where a disk limit applies.
func (s *issue594Suite) TestCreate() {
	rows := []struct {
		name    string
		config  map[string]string
		size    string
		wantErr string
	}{
		{name: "pool-zero", config: map[string]string{"limits.disk.pool.pa": "20GiB"}, size: "0", wantErr: "need a size because of its disk limits"},
		{name: "total-zero", config: map[string]string{"limits.disk": "20GiB"}, size: "0GiB", wantErr: "need a size because of its disk limits"},
		{name: "pool-unset", config: map[string]string{"limits.disk.pool.pa": "20GiB"}, wantErr: `has no "size" config set`},
		{name: "pool-within", config: map[string]string{"limits.disk.pool.pa": "20GiB"}, size: "20GiB"},
		{name: "other-pool-zero", config: map[string]string{"limits.disk.pool.pb": "20GiB"}, size: "0"},
		{name: "unlimited-zero", size: "0"},
	}

	s.run(func(admin incus.InstanceServer) {
		for _, row := range rows {
			s.Run(row.name, func() {
				err := s.create(s.project(admin, row.name, row.config), issue594Volume{"pa", "v1", row.size})
				if row.wantErr == "" {
					s.Require().NoError(err)
				} else {
					s.Require().ErrorContains(err, row.wantErr)
				}
			})
		}
	})
}
