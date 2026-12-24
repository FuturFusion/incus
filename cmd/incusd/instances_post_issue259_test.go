package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
	"go.yaml.in/yaml/v4"

	internalInstance "github.com/lxc/incus/v7/internal/instance"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/backup"
	backupConfig "github.com/lxc/incus/v7/internal/server/backup/config"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/request"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/archive"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

type issue259Suite struct {
	daemonTestSuite
}

// TestIssue259ImportDevices checks that an import never leaves a disk naming another pool or volume than its data.
func TestIssue259ImportDevices(t *testing.T) {
	suite.Run(t, &issue259Suite{})
}

// setup creates the dir pools dirpool and dirpool2.
func (s *issue259Suite) setup() {
	ctx := context.Background()
	st := s.d.State()
	for _, pool := range []string{"dirpool", "dirpool2"} {
		_, err := dbStoragePoolCreateAndUpdateCache(ctx, st, pool, "", "dir", map[string]string{"source": s.T().TempDir()})
		s.Req.NoError(err)

		err = st.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.StoragePoolCreated(pool)
		})
		s.Req.NoError(err)

		for _, dir := range []string{"containers", "containers-snapshots", "custom", "custom-snapshots"} {
			s.Req.NoError(os.MkdirAll(internalUtil.VarPath("storage-pools", pool, dir), 0o711))
		}
	}
}

// setProfileDevices replaces the devices of a profile of the default project, creating the profile if needed.
func (s *issue259Suite) setProfileDevices(name string, devices map[string]map[string]string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		profile, err := dbCluster.GetProfile(ctx, tx.Tx(), api.ProjectDefaultName, name)
		if err != nil {
			_, err = dbCluster.CreateProfile(ctx, tx.Tx(), dbCluster.Profile{Project: api.ProjectDefaultName, Name: name})
			if err != nil {
				return err
			}

			profile, err = dbCluster.GetProfile(ctx, tx.Tx(), api.ProjectDefaultName, name)
			if err != nil {
				return err
			}
		}

		dbDevices, err := dbCluster.APIToDevices(devices)
		if err != nil {
			return err
		}

		return dbCluster.UpdateProfileDevices(ctx, tx.Tx(), int64(profile.ID), dbDevices)
	})
	s.Require().NoError(err)
}

// tarball builds a container backup with the given pool, profile, devices and dependent volumes on dirpool.
func (s *issue259Suite) tarball(name string, backupPool string, profile string, devices map[string]map[string]string, expandedDevices map[string]map[string]string, dependentVolumes []string) []byte {
	arch, err := osarch.ArchitectureGetLocal()
	s.Require().NoError(err)

	conf := backupConfig.Config{
		Container: &api.Instance{
			InstancePut: api.InstancePut{
				Architecture: arch,
				Config:       map[string]string{},
				Devices:      devices,
				Profiles:     []string{profile},
			},
			ExpandedConfig:  map[string]string{"user.backup": "true"},
			ExpandedDevices: expandedDevices,
			Name:            name,
			Type:            string(api.InstanceTypeContainer),
		},
		Pool:   &api.StoragePool{Name: backupPool, Driver: "dir"},
		Volume: &api.StorageVolume{Name: name, Type: "container"},
	}

	dirs := []string{"backup/", "backup/container/", "backup/container/rootfs/"}
	for _, volName := range dependentVolumes {
		conf.DependentVolumes = append(conf.DependentVolumes, &backupConfig.Config{
			Pool:   &api.StoragePool{Name: "dirpool", Driver: "dir"},
			Volume: &api.StorageVolume{Name: volName, Type: "custom", ContentType: "filesystem", StorageVolumePut: api.StorageVolumePut{Config: map[string]string{"dependent": "true"}}},
		})

		dirs = append(dirs, "backup/data/", "backup/data/volume/")
	}

	optimized := false
	index := backup.Info{Name: name, Backend: "dir", Pool: backupPool, OptimizedStorage: &optimized, OptimizedHeader: &optimized, Type: backup.TypeContainer, Config: &conf}

	indexYaml, err := yaml.Dump(&index, yaml.WithV2Defaults())
	s.Require().NoError(err)

	confYaml, err := yaml.Dump(&conf, yaml.WithV2Defaults())
	s.Require().NoError(err)

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, dir := range dirs {
		s.Require().NoError(tw.WriteHeader(&tar.Header{Name: dir, Typeflag: tar.TypeDir, Mode: 0o755, ModTime: time.Now()}))
	}

	for _, file := range []struct {
		name string
		data []byte
	}{{"backup/index.yaml", indexYaml}, {"backup/container/backup.yaml", confYaml}} {
		s.Require().NoError(tw.WriteHeader(&tar.Header{Name: file.name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(file.data)), ModTime: time.Now()}))
		_, err := tw.Write(file.data)
		s.Require().NoError(err)
	}

	s.Require().NoError(tw.Close())

	return buf.Bytes()
}

// importBackup runs an import with the real storage drivers and returns the response code and the import's error.
func (s *issue259Suite) importBackup(tarball []byte, pool string, device string) (int, error) {
	return s.importBackupAs("root", "unix", tarball, pool, device)
}

// importBackupAs runs importBackup as the given user.
func (s *issue259Suite) importBackupAs(user string, protocol string, tarball []byte, pool string, device string) (int, error) {
	mockMode := s.d.os.MockMode
	runWrapper := archive.RunWrapper
	s.d.os.MockMode = false
	archive.RunWrapper = nil
	defer func() {
		s.d.os.MockMode = mockMode
		archive.RunWrapper = runWrapper
	}()

	r := httptest.NewRequest(http.MethodPost, "/1.0/instances", nil)
	r = r.WithContext(context.WithValue(context.WithValue(r.Context(), request.CtxUsername, user), request.CtxProtocol, protocol))
	resp := createFromBackup(s.d.State(), r, api.ProjectDefaultName, bytes.NewReader(tarball), pool, "", "", device)
	if resp.Code() != http.StatusAccepted {
		recorder := httptest.NewRecorder()
		err := resp.Render(recorder)
		if err != nil {
			return 0, err
		}

		result := api.Response{}
		err = json.NewDecoder(recorder.Body).Decode(&result)
		if err != nil {
			return 0, err
		}

		return recorder.Code, errors.New(result.Error)
	}

	op, err := operations.OperationGetInternal(resp.String())
	if err != nil {
		return 0, err
	}

	err = resp.Render(httptest.NewRecorder())
	if err != nil {
		return 0, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	return http.StatusAccepted, op.Wait(ctx)
}

// volumeDescription returns the description of a volume, or "<missing>".
func (s *issue259Suite) volumeDescription(pool string, volType int, name string) string {
	description := "<missing>"
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, pool)
		if err != nil {
			return err
		}

		vol, err := tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, volType, name, true)
		if err == nil {
			description = vol.Description + " dependent=" + vol.Config["dependent"]
		}

		return nil
	})
	s.Require().NoError(err)

	return description
}

// requireRefused checks a refusal before anything is created.
func (s *issue259Suite) requireRefused(code int, err error, message string, instName string, volName string) {
	s.Equal(http.StatusBadRequest, code)
	s.ErrorContains(err, message)

	_, loadErr := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, instName)
	s.Error(loadErr, "no instance")

	for _, pool := range []string{"dirpool", "dirpool2"} {
		s.Equal("<missing>", s.volumeDescription(pool, db.StoragePoolVolumeTypeContainer, instName), "no root volume on %s", pool)
		if volName != "" {
			s.Equal("<missing>", s.volumeDescription(pool, db.StoragePoolVolumeTypeCustom, volName), "no dependent volume on %s", pool)
		}
	}
}

// TestRootPool checks root disk pool overrides on import.
func (s *issue259Suite) TestRootPool() {
	s.setup()
	localRoot := map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "dirpool"}}

	rows := []struct {
		name        string
		backupPool  string // The pool the backup was made on, dirpool when empty.
		profileRoot bool
		storage     string
		device      string
		refused     string
		rootPool    string
		rootSize    string // The size a successful import's root disk has.
	}{
		{name: "override", device: "root,pool=dirpool2", refused: `Root disk "root" would use pool "dirpool2", but the instance is restored to pool "dirpool"`},
		{name: "override-and-storage", storage: "dirpool", device: "root,pool=dirpool2", refused: `Root disk "root" would use pool "dirpool2", but the instance is restored to pool "dirpool"`},
		{name: "profile-root", profileRoot: true, device: "root,pool=dirpool2", refused: `Root disk "root" would use pool "dirpool2", but the instance is restored to pool "dirpool"`},
		{name: "fallback-pool", backupPool: "gonepool", device: "root,pool=dirpool", refused: `Root disk "root" would use pool "dirpool", but the instance is restored to pool "dirpool2"`},
		{name: "matching", storage: "dirpool2", device: "root,pool=dirpool2 root,size=10GiB", rootPool: "dirpool2", rootSize: "10GiB"},
		{name: "storage-only", storage: "dirpool2", rootPool: "dirpool2"},
	}

	for i, row := range rows {
		s.Run(row.name, func() {
			instName := "r" + string(rune('0'+i))
			backupPool := "dirpool"
			backupRoot := localRoot
			if row.backupPool != "" {
				backupPool = row.backupPool
				backupRoot = map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": backupPool}}
			}

			devices := backupRoot
			switch {
			case row.profileRoot:
				devices = map[string]map[string]string{}
				s.setProfileDevices("default", localRoot)
			case row.backupPool != "":
				// A backup whose pool does not exist here is restored to the default profile's root pool.
				s.setProfileDevices("default", map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": "dirpool2"}})
			default:
				s.setProfileDevices("default", map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}})
			}

			code, err := s.importBackup(s.tarball(instName, backupPool, "default", devices, backupRoot, nil), row.storage, row.device)
			if row.refused != "" {
				s.requireRefused(code, err, row.refused, instName, "")
				return
			}

			s.Equal(http.StatusAccepted, code)
			s.Require().NoError(err)

			inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, instName)
			s.Require().NoError(err)

			_, root, err := internalInstance.GetRootDiskDevice(inst.ExpandedDevices().CloneNative())
			s.Require().NoError(err)
			s.Equal(row.rootPool, root["pool"])
			s.Equal(row.rootSize, root["size"])
			s.NotEqual("<missing>", s.volumeDescription(row.rootPool, db.StoragePoolVolumeTypeContainer, instName))
		})
	}
}

// TestDependentDisks checks the binding of a dependent disk that the exporting server's profile supplied.
func (s *issue259Suite) TestDependentDisks() {
	s.setup()
	root := map[string]string{"type": "disk", "path": "/", "pool": "dirpool"}
	profileRoot := map[string]string{"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}

	rows := []struct {
		name     string
		profile  map[string]string // The target's profile "data" device, without its source: nil for none.
		source   string            // The source of the target's profile device, the volume name when empty.
		device   string
		existing bool // An unrelated volume of the profile's name exists on the profile's pool.
		refused  string
		pool     string // Where a successful import's disk and volume are.
		local    bool   // Whether a successful import's disk is a local device.
	}{
		{name: "profile-pool", profile: map[string]string{"type": "disk", "path": "/data", "pool": "dirpool2", "dependent": "true"}, refused: `would use volume "%[1]s" in pool "dirpool2", but its backup data would be restored to volume "%[1]s" in pool "dirpool"`},
		{name: "source-override", profile: map[string]string{"type": "disk", "path": "/data", "pool": "dirpool2", "dependent": "true"}, device: "data,source=%s-restored", refused: `would use volume "%[1]s-restored" in pool "dirpool2", but its backup data would be restored to volume "%[1]s-restored" in pool "dirpool"`},
		{name: "pool-override", profile: map[string]string{"type": "disk", "path": "/data", "pool": "dirpool2", "dependent": "true"}, source: "other", device: "data,pool=dirpool2", refused: `would use volume "other" in pool "dirpool2", but its backup data would be restored to volume "%[1]s" in pool "dirpool2"`},
		{name: "unrelated-existing", profile: map[string]string{"type": "disk", "path": "/data", "pool": "dirpool2", "dependent": "true"}, existing: true, refused: `would use volume "%[1]s" in pool "dirpool2", but its backup data would be restored to volume "%[1]s" in pool "dirpool"`},
		{name: "missing", refused: `Dependent disk "data" would get no device on this server, but its backup data would be restored to volume "%[1]s" in pool "dirpool"`},
		{name: "profile-mask", profile: map[string]string{"type": "none"}, refused: `Dependent disk "data" would get a "none" device on this server`},
		{name: "matching-overrides", profile: map[string]string{"type": "disk", "path": "/data", "pool": "dirpool2", "dependent": "true"}, source: "other", device: "data,pool=dirpool data,source=%s", pool: "dirpool", local: true},
		{name: "identical-profile", profile: map[string]string{"type": "disk", "path": "/data", "pool": "dirpool", "dependent": "true"}, pool: "dirpool"},
		{name: "subpath", profile: map[string]string{"type": "disk", "path": "/data", "pool": "dirpool", "dependent": "true"}, device: "data,source=%s/sub", pool: "dirpool", local: true},
	}

	for i, row := range rows {
		s.Run(row.name, func() {
			instName := "d" + string(rune('0'+i))
			volName := "data" + string(rune('0'+i))
			data := map[string]string{"type": "disk", "path": "/data", "pool": "dirpool", "source": volName, "dependent": "true"}

			profile := map[string]map[string]string{"root": profileRoot}
			if row.profile != nil {
				profile["data"] = map[string]string{}
				for key, value := range row.profile {
					profile["data"][key] = value
				}

				if row.profile["type"] == "disk" {
					profile["data"]["source"] = volName
					if row.source != "" {
						profile["data"]["source"] = row.source
					}
				}
			}

			// Each row has its own profile: an instance an earlier row imported must not inherit this row's disk.
			profileName := "prof-" + row.name
			s.setProfileDevices(profileName, profile)

			if row.existing {
				err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					poolID, err := tx.GetStoragePoolID(ctx, "dirpool2")
					if err != nil {
						return err
					}

					_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, volName, "unrelated", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now())

					return err
				})
				s.Require().NoError(err)
			}

			// The volume name of the row replaces %s and %[1]s in the device override and the expected error.
			device := strings.ReplaceAll(row.device, "%s", volName)

			code, err := s.importBackup(s.tarball(instName, "dirpool", profileName, map[string]map[string]string{"root": root}, map[string]map[string]string{"root": root, "data": data}, []string{volName}), "", device)
			if row.refused != "" {
				s.Equal(http.StatusBadRequest, code)
				s.ErrorContains(err, strings.ReplaceAll(row.refused, "%[1]s", volName))
				s.ErrorContains(err, " -d data,pool=")
				s.ErrorContains(err, " -d data,source=")

				_, loadErr := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, instName)
				s.Error(loadErr, "no instance")
				for _, pool := range []string{"dirpool", "dirpool2"} {
					s.Equal("<missing>", s.volumeDescription(pool, db.StoragePoolVolumeTypeContainer, instName), "no root volume on %s", pool)
					for _, name := range []string{volName, volName + "-restored"} {
						// The unrelated volume is checked below.
						if row.existing && pool == "dirpool2" && name == volName {
							continue
						}

						s.Equal("<missing>", s.volumeDescription(pool, db.StoragePoolVolumeTypeCustom, name), "no dependent volume %s on %s", name, pool)
					}
				}

				if row.existing {
					s.Equal("unrelated dependent=", s.volumeDescription("dirpool2", db.StoragePoolVolumeTypeCustom, volName), "the unrelated volume is untouched")
				}

				return
			}

			s.Equal(http.StatusAccepted, code)
			s.Require().NoError(err)

			inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, instName)
			s.Require().NoError(err)

			dev := inst.ExpandedDevices()["data"]
			devVolume, _ := internalInstance.SplitVolumeSource(dev["source"])
			s.Equal(row.pool, dev["pool"])
			s.Equal(volName, devVolume)
			if row.name == "subpath" {
				s.Equal(volName+"/sub", dev["source"])
			}

			s.Equal(row.local, inst.LocalDevices()["data"] != nil, "local device")
			s.Equal(" dependent=true", s.volumeDescription(row.pool, db.StoragePoolVolumeTypeCustom, volName))
		})
	}
}

// TestDependentDiskTypeOverride checks that an explicit override to another device type is not refused by the binding check.
func (s *issue259Suite) TestDependentDiskTypeOverride() {
	s.setup()
	root := map[string]string{"type": "disk", "path": "/", "pool": "dirpool"}
	data := map[string]string{"type": "disk", "path": "/data", "pool": "dirpool", "source": "vol-mask", "dependent": "true"}
	s.setProfileDevices("default", map[string]map[string]string{"root": {"type": "disk", "path": "/", "pool": daemonTestSuiteDefaultStoragePool}, "data": {"type": "disk", "path": "/data", "pool": "dirpool2", "source": "vol-mask", "dependent": "true"}})

	code, err := s.importBackup(s.tarball("m1", "dirpool", "default", map[string]map[string]string{"root": root}, map[string]map[string]string{"root": root, "data": data}, []string{"vol-mask"}), "", "data,type=none")
	s.Equal(http.StatusAccepted, code)
	s.NoError(err)
}

// TestVolumeAccess checks that an import needs access to the volumes it attaches, but not to those it creates.
func (s *issue259Suite) TestVolumeAccess() {
	s.setup()
	root := map[string]string{"type": "disk", "path": "/", "pool": "dirpool"}
	data := map[string]string{"type": "disk", "path": "/data", "pool": "dirpool", "source": "orig604", "dependent": "true"}
	other := map[string]string{"type": "disk", "path": "/other", "pool": "dirpool", "source": "other604"}
	s.setProfileDevices("default", map[string]map[string]string{"root": root})

	// The volume that the backup was made of and one of somebody else.
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "dirpool")
		if err != nil {
			return err
		}

		for _, name := range []string{"orig604", "other604"} {
			_, err = tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, name, db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now())
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Req.NoError(err)

	allow, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	s.Req.NoError(err)

	fake := &issue465Authorizer{Authorizer: allow}
	s.Req.NoError(s.d.authorizer.Configure(map[string]string{"oidc": "issue604"}, map[string]auth.Authorizer{"issue604": fake}, false))
	defer func() { _ = s.d.authorizer.Configure(nil, nil, false) }()

	volumes := "alice|" + auth.ObjectProject(api.ProjectDefaultName).String() + "|" + string(auth.EntitlementCanCreateStorageVolumes)
	profile := "alice|" + auth.ObjectProfile(api.ProjectDefaultName, api.ProjectDefaultName).String() + "|" + string(auth.EntitlementCanView)

	for _, tc := range []struct {
		name     string
		instName string
		grants   []string
		devices  map[string]map[string]string
		refused  string
	}{
		{name: "renamed-volume", instName: "a604", grants: []string{volumes, profile}, devices: map[string]map[string]string{"root": root}},
		{name: "attached-volume", instName: "b604", grants: []string{volumes, profile}, devices: map[string]map[string]string{"root": root, "other": other}, refused: "other604"},
		{name: "profile", instName: "c604", grants: []string{volumes}, devices: map[string]map[string]string{"root": root}, refused: "profile:"},
	} {
		s.Run(tc.name, func() {
			fake.reset(tc.grants, nil, nil)
			restored := "restored-" + tc.instName
			tarball := s.tarball(tc.instName, "dirpool", "default", tc.devices, map[string]map[string]string{"root": root, "data": data}, []string{"orig604"})

			code, err := s.importBackupAs("alice", "oidc", tarball, "", "data,type=disk data,path=/data data,pool=dirpool data,dependent=true data,source="+restored)
			s.Equal(http.StatusAccepted, code)
			if tc.refused == "" {
				s.NoError(err)
				s.Equal(" dependent=true", s.volumeDescription("dirpool", db.StoragePoolVolumeTypeCustom, restored))
			} else {
				s.ErrorContains(err, tc.refused)
				_, loadErr := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, tc.instName)
				s.Error(loadErr, "no instance")
				s.Equal("<missing>", s.volumeDescription("dirpool", db.StoragePoolVolumeTypeCustom, restored))
			}

			// Neither the original nor the other volume may go with a failed import.
			s.Equal("orig604 dependent=", s.volumeDescription("dirpool", db.StoragePoolVolumeTypeCustom, "orig604"))
			s.Equal("other604 dependent=", s.volumeDescription("dirpool", db.StoragePoolVolumeTypeCustom, "other604"))
		})
	}
}
