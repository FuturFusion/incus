package main

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/project"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
)

// issue587Refusals returns the refusals of a change and of a backup of the volume.
func issue587Refusals(pool string, volume string) (string, string) {
	return fmt.Sprintf("Custom volume %q on pool %q is being backed up, it can't be restored or refreshed and its snapshots can't be deleted or renamed", volume, pool),
		fmt.Sprintf("Custom volume %q on pool %q can't be backed up while it's being restored or refreshed, or its snapshots are being deleted or renamed", volume, pool)
}

// issue587Within returns the result of f, or an error if it takes too long.
func issue587Within(f func() error) error {
	done := make(chan error, 1)
	go func() { done <- f() }()

	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		return errors.New("Timed out")
	}
}

// issue587Export starts a direct export of the URL's volume or instance and returns its response.
func issue587Export(client incus.InstanceServer, url string, body string) (*http.Response, error) {
	httpClient, err := client.GetHTTPClient()
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodPost, "http://unix.socket/1.0/"+url+"/backups", strings.NewReader(body))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Accept", "application/octet-stream")
	req.Header.Set("Content-Type", "application/json")

	return httpClient.Do(req)
}

// issue587HoldFile makes a stored backup wait where it opens its file, and returns the function that lets it go on and waits for its end.
func issue587HoldFile(path string) (func(op incus.Operation) error, error) {
	err := os.MkdirAll(filepath.Dir(path), 0o700)
	if err != nil {
		return nil, err
	}

	err = unix.Mkfifo(path, 0o600)
	if err != nil {
		return nil, err
	}

	return func(op incus.Operation) error {
		f, err := os.OpenFile(path, os.O_RDWR|unix.O_NONBLOCK, 0)
		if err != nil {
			return err
		}

		drained := make(chan struct{})
		go func() {
			defer close(drained)
			_, _ = io.Copy(io.Discard, f)
		}()

		err = liveMoveWait(op, nil)
		closeErr := f.Close()
		<-drained

		return errors.Join(err, closeErr)
	}, nil
}

// issue587FinishRestore gives a restore that waits for the FIFO its data, and returns the restore's result.
func issue587FinishRestore(path string, data []byte, restored <-chan error) error {
	deadline := time.Now().Add(30 * time.Second)

	// Without a reader the FIFO can't be opened for writing only, so this waits for the restore to get there.
	f, err := os.OpenFile(path, os.O_WRONLY|unix.O_NONBLOCK, 0)
	for errors.Is(err, unix.ENXIO) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		f, err = os.OpenFile(path, os.O_WRONLY|unix.O_NONBLOCK, 0)
	}

	if err != nil {
		return err
	}

	// The dir driver opens its source twice, a reader of our own keeps the FIFO usable in between.
	reader, err := os.OpenFile(path, os.O_RDWR|unix.O_NONBLOCK, 0)
	if err == nil {
		err = f.SetWriteDeadline(deadline)
	}

	if err == nil {
		_, err = f.Write(data)
	}

	err = errors.Join(err, reader.Close(), f.Close())

	select {
	case restoreErr := <-restored:
		return errors.Join(err, restoreErr)
	case <-time.After(time.Until(deadline)):
		return errors.Join(err, errors.New("Timed out waiting for the restore"))
	}
}

// issue587Archive returns the content of the archive's file.
func issue587Archive(archive io.Reader, name string) ([]byte, error) {
	tr := tar.NewReader(archive)
	for {
		hdr, err := tr.Next()
		if err != nil {
			return nil, err
		}

		if hdr.Name == name {
			return io.ReadAll(tr)
		}
	}
}

// issue587Client returns a client of the daemon.
func (s *daemonTestSuite) issue587Client() incus.InstanceServer {
	client, err := incus.ConnectIncusUnix(s.d.State().OS.GetUnixSocket(), nil)
	s.Require().NoError(err)
	s.T().Cleanup(client.Disconnect)

	return client
}

// issue587Setup creates block volume "v", whose snapshots "snap0" and the expired "snap1" hold old data and which holds current data.
func (s *issue525Suite) issue587Setup() (old []byte, current []byte) {
	s.createBlockVolume("v")
	old = bytes.Repeat([]byte{0x11}, issue525Size)
	current = bytes.Repeat([]byte{0x22}, issue525Size)
	s.Require().NoError(os.WriteFile(issue525VolumeFile("v"), old, 0o600))
	pool, err := storagePools.LoadByName(s.d.State(), issue525Pool)
	s.Require().NoError(err)
	s.Require().NoError(pool.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "v", "snap0", time.Time{}, false, nil))
	s.Require().NoError(pool.CreateCustomVolumeSnapshot(api.ProjectDefaultName, "v", "snap1", time.Now().Add(-time.Minute), false, nil))
	s.Require().NoError(os.WriteFile(issue525VolumeFile("v"), current, 0o600))

	return old, current
}

// issue587VolumeHolds reports whether volume "v" holds the data.
func (s *issue525Suite) issue587VolumeHolds(data []byte) bool {
	content, err := os.ReadFile(issue525VolumeFile("v"))
	s.Require().NoError(err)

	return bytes.Equal(data, content)
}

// issue587Prune runs the expiry of the custom volume snapshots.
func (s *issue525Suite) issue587Prune() {
	var expired []db.StorageVolumeArgs
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		expired, err = tx.GetExpiredStorageVolumeSnapshots(ctx, true)

		return err
	})
	s.Require().NoError(err)
	s.Require().Len(expired, 1)
	s.Require().NoError(pruneExpiredCustomVolumeSnapshots(context.Background(), s.d.State(), expired))

	_, running := customVolSnapshotsPruneRunning.Load(expired[0].ID)
	s.Require().False(running)
}

// issue587Target returns the target of an upload that waits for release, and the count of its requests.
func (s *issue525Suite) issue587Target(release <-chan struct{}) (*api.BackupTarget, *atomic.Int32) {
	requests := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		<-release
		w.Header().Set("ETag", `"x"`)
	}))
	s.T().Cleanup(server.Close)

	return &api.BackupTarget{Protocol: "s3", URL: server.URL, BucketName: "b", Path: "v", AccessKey: "a", SecretKey: "s"}, requests
}

// TestIssue587BackupExcludesChanges checks that each kind of backup of a custom volume refuses restores and snapshot deletions until it ends.
func (s *issue525Suite) TestIssue587BackupExcludesChanges() {
	for _, kind := range []string{"direct", "stored", "target"} {
		s.Run(kind, func() {
			s.TearDownTest()
			s.SetupTest()
			s.setupDirPool()
			s.realStorage(func() {
				req := s.Require()
				old, current := s.issue587Setup()
				client := s.issue587Client()
				refusal, _ := issue587Refusals(issue525Pool, "v")

				var finish func() error
				defer func() {
					if finish != nil {
						_ = issue587Within(finish)
					}
				}()

				switch kind {
				case "direct":
					// The client stops reading in the middle of the volume.
					resp, err := issue587Export(client, "storage-pools/"+issue525Pool+"/volumes/custom/v", `{"volume_only": true, "compression_algorithm": "none"}`)
					req.NoError(err)
					defer func() { _ = resp.Body.Close() }()
					req.Equal(http.StatusOK, resp.StatusCode)
					archive := &bytes.Buffer{}
					_, err = io.CopyN(archive, resp.Body, issue525Short)
					req.NoError(err)
					finish = sync.OnceValue(func() error {
						_, err := io.Copy(archive, resp.Body)
						if err != nil {
							return err
						}

						data, err := issue587Archive(archive, "backup/volume.img")
						if err == nil && !bytes.Equal(current, data) {
							err = fmt.Errorf("The backup holds %d bytes of the restored data", bytes.Count(data, []byte{0x11}))
						}

						return err
					})

				case "stored":
					letGo, err := issue587HoldFile(internalUtil.VarPath("backups", "custom", issue525Pool, project.StorageVolume(api.ProjectDefaultName, "v/held")))
					req.NoError(err)
					op, err := client.CreateStorageVolumeBackup(issue525Pool, "v", api.StorageVolumeBackupsPost{Name: "held", CompressionAlgorithm: "none"})
					req.NoError(err)
					finish = sync.OnceValue(func() error { return letGo(op) })
					req.Eventually(func() bool {
						names, err := client.GetStorageVolumeBackupNames(issue525Pool, "v")
						return err == nil && len(names) == 1
					}, 30*time.Second, 10*time.Millisecond)

				case "target":
					release := make(chan struct{})
					target, requests := s.issue587Target(release)
					op, err := client.CreateStorageVolumeBackup(issue525Pool, "v", api.StorageVolumeBackupsPost{VolumeOnly: true, CompressionAlgorithm: "none", Target: target})
					req.NoError(err)
					finish = sync.OnceValue(func() error {
						close(release)
						return liveMoveWait(op, nil)
					})
					req.Eventually(func() bool { return requests.Load() > 0 }, 30*time.Second, 10*time.Millisecond)
				}

				err := client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", api.StorageVolumePut{Restore: "snap0"}, "")
				req.EqualError(err, refusal)
				req.True(api.StatusErrorCheck(err, http.StatusConflict))
				req.True(s.issue587VolumeHolds(current))
				req.EqualError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "snap0")), refusal)
				s.issue587Prune()
				req.True(s.volumeExists("v/snap0"))
				req.True(s.volumeExists("v/snap1"))

				// Snapshots and other backups are still created.
				req.NoError(liveMoveWait(client.CreateStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", api.StorageVolumeSnapshotsPost{Name: "snap2"})))
				req.NoError(liveMoveWait(client.CreateStorageVolumeBackup(issue525Pool, "v", api.StorageVolumeBackupsPost{Name: "other", CompressionAlgorithm: "none"})))

				req.NoError(issue587Within(finish))

				// The ended backup released the volume, shortly after the end of its stream.
				req.Eventually(func() bool {
					return client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", api.StorageVolumePut{Restore: "snap0"}, "") == nil
				}, 30*time.Second, 10*time.Millisecond)
				req.True(s.issue587VolumeHolds(old))
				req.NoError(liveMoveWait(client.DeleteStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "snap0")))
				s.issue587Prune()
				req.False(s.volumeExists("v/snap1"))
			})
		})
	}
}

// issue587HoldCopy makes the next copies of a volume's data wait for a line from the FIFO it returns, until the FIFO is removed.
func (s *issue525Suite) issue587HoldCopy() string {
	dd, err := exec.LookPath("dd")
	s.Require().NoError(err)
	bin := s.T().TempDir()
	hold := filepath.Join(bin, "hold")
	script := "#!/bin/sh\nif [ -p '" + hold + "' ]; then\n\t: > '" + hold + ".reached'\n\tread -r line < '" + hold + "'\nfi\nexec '" + dd + "' \"$@\"\n"
	s.Require().NoError(os.WriteFile(filepath.Join(bin, "dd"), []byte(script), 0o755))
	s.Require().NoError(unix.Mkfifo(hold, 0o600))
	s.T().Setenv("PATH", bin+":"+os.Getenv("PATH"))

	return hold
}

// TestIssue587RestoreExcludesBackups checks that a restore of a custom volume refuses each kind of backup until it ends.
func (s *issue525Suite) TestIssue587RestoreExcludesBackups() {
	s.setupDirPool()
	s.realStorage(func() {
		req := s.Require()
		old, _ := s.issue587Setup()
		client := s.issue587Client()
		_, refusal := issue587Refusals(issue525Pool, "v")

		// The restore empties the volume and then waits before it copies the snapshot's data.
		hold := s.issue587HoldCopy()
		restored := make(chan error, 1)
		go func() {
			restored <- client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", api.StorageVolumePut{Restore: "snap0"}, "")
		}()

		finish := sync.OnceValue(func() error {
			return errors.Join(issue587FinishRestore(hold, []byte("go\n"), restored), os.Remove(hold))
		})
		defer func() { _ = finish() }()

		req.Eventually(func() bool {
			_, err := os.Stat(hold + ".reached")
			return err == nil
		}, 30*time.Second, 10*time.Millisecond)
		req.False(s.issue587VolumeHolds(old))

		backup := api.StorageVolumeBackupsPost{VolumeOnly: true, CompressionAlgorithm: "none"}
		direct := func() (int, string, error) {
			resp, err := issue587Export(client, "storage-pools/"+issue525Pool+"/volumes/custom/v", `{"volume_only": true, "compression_algorithm": "none"}`)
			req.NoError(err)
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)

			return resp.StatusCode, string(body), err
		}

		status, body, err := direct()
		req.Equal(http.StatusConflict, status)
		req.NoError(err)
		req.Contains(body, "can't be backed up while it's being restored")
		backup.Name = "stored"
		req.EqualError(liveMoveWait(client.CreateStorageVolumeBackup(issue525Pool, "v", backup)), refusal)

		uploaded := make(chan struct{})
		close(uploaded)
		target := backup
		target.Name = ""
		var requests *atomic.Int32
		target.Target, requests = s.issue587Target(uploaded)
		req.EqualError(liveMoveWait(client.CreateStorageVolumeBackup(issue525Pool, "v", target)), refusal)
		req.Zero(requests.Load())

		req.NoError(finish())
		req.True(s.issue587VolumeHolds(old))

		// The ended restore released the volume.
		status, body, err = direct()
		req.Equal(http.StatusOK, status)
		req.NoError(err)
		data, err := issue587Archive(strings.NewReader(body), "backup/volume.img")
		req.NoError(err)
		req.True(bytes.Equal(old, data))
		req.NoError(liveMoveWait(client.CreateStorageVolumeBackup(issue525Pool, "v", backup)))
		req.NoError(liveMoveWait(client.CreateStorageVolumeBackup(issue525Pool, "v", target)))
		req.Positive(requests.Load())

		// A client that leaves in the middle of its export ends the backup.
		req.NoError(os.Remove(snapshotFile))
		req.NoError(os.WriteFile(snapshotFile, old, 0o600))
		resp, err := issue587Export(client, "storage-pools/"+issue525Pool+"/volumes/custom/v", `{"volume_only": true, "compression_algorithm": "none"}`)
		req.NoError(err)
		_, err = io.CopyN(io.Discard, resp.Body, issue525Short)
		req.NoError(err)
		restore := func() error {
			return client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", api.StorageVolumePut{Restore: "snap0"}, "")
		}

		err = restore()
		_ = resp.Body.Close()
		req.True(api.StatusErrorCheck(err, http.StatusConflict), "%v", err)
		req.Eventually(func() bool { return restore() == nil }, 30*time.Second, 10*time.Millisecond)
	})
}

// TestIssue592RestoreKeepsConfiguredSize checks that a custom volume has its configured size after a restore, also with a new configuration.
func (s *issue525Suite) TestIssue592RestoreKeepsConfiguredSize() {
	s.setupDirPool()
	s.realStorage(func() {
		client := s.issue587Client()
		old, _ := s.issue587Setup()
		update := func(size int, restore string) error {
			put := api.StorageVolumePut{Restore: restore}
			if size > 0 {
				put.Config = map[string]string{"size": strconv.Itoa(size)}
			}

			return client.UpdateStoragePoolVolume(issue525Pool, "custom", "v", put, "")
		}

		for _, tt := range []struct {
			name string
			size int // Size in the request, 0 for a restore without configuration.
			want int
		}{
			{name: "restore-only", want: 2 * issue525Size},
			{name: "same-size", size: 2 * issue525Size, want: 2 * issue525Size},
			{name: "snapshot-size", size: issue525Size, want: issue525Size},
			{name: "larger-size", size: 3 * issue525Size, want: 3 * issue525Size},
		} {
			s.Run(tt.name, func() {
				req := s.Require()

				// Start from a volume that was grown after the snapshot.
				req.NoError(update(issue525Size, "snap0"))
				req.NoError(update(2*issue525Size, ""))
				req.NoError(update(tt.size, "snap0"))

				check := func() {
					vol, _, err := client.GetStoragePoolVolume(issue525Pool, "custom", "v")
					req.NoError(err)
					req.Equal(strconv.Itoa(tt.want), vol.Config["size"])
					data, err := os.ReadFile(issue525VolumeFile("v"))
					req.NoError(err)
					req.Equal(tt.want, len(data))
					req.True(bytes.Equal(old, data[:issue525Size]))
				}

				check()
				req.NoError(update(tt.want, ""))
				check()
			})
		}
	})
}

// issue587Rsync is issue190Rsync, waiting for a line from the FIFO hold next to the script if there is one.
const issue587Rsync = `#!/bin/sh
eval "src=\${$(($# - 1))}"
eval "dst=\${$#}"
hold="${0%/*}/hold"
if [ -p "$hold" ]; then
	: > "$hold.reached"
	read -r line < "$hold"
fi
mkdir -p "$dst" && cp -a "$src". "$dst"/
`

// TestIssue587DependentVolumes checks the exclusion between an instance and the backups and restores of its dependent volumes alone.
func (s *issue190Suite) TestIssue587DependentVolumes() {
	const pool = "dpool"
	flagged := map[string]string{"dependent": "true"}
	devices := deviceConfig.Devices{"data1": issue190Disk(pool, "v1"), "data2": issue190Disk(pool, "v2")}
	devices["data2"]["path"] = "/mnt2"

	marker := func(volume string) string {
		return internalUtil.VarPath("storage-pools", pool, "custom", "default_"+volume, "marker")
	}

	setup := func() (incus.InstanceServer, string) {
		s.TearDownTest()
		s.SetupTest()
		poolID := s.dirPool(pool, nil)
		for _, volume := range []string{"v1", "v2"} {
			s.customVolume(api.ProjectDefaultName, pool, poolID, volume, flagged, map[string]map[string]string{"s0": flagged})
		}

		inst := s.container(api.ProjectDefaultName, "c1", pool, poolID, devices, nil, true)

		// The second disk was attached after the snapshot, its volume has the snapshot all the same.
		s.snapshot("c1", "s0", pool, poolID, deviceConfig.Devices{"data1": devices["data1"]})
		s.Require().NoError(os.MkdirAll(filepath.Dir(inst.Path()), 0o711))
		s.Require().NoError(os.Symlink(internalUtil.VarPath("storage-pools", pool, "containers", "c1"), inst.Path()))

		restore := s.realStorage()
		s.T().Cleanup(restore)
		bin, _, _ := strings.Cut(os.Getenv("PATH"), ":")
		s.Require().NoError(os.WriteFile(filepath.Join(bin, "rsync"), []byte(issue587Rsync), 0o755))

		return s.issue587Client(), bin
	}

	s.Run("volume-backup", func() {
		req := s.Require()
		client, _ := setup()
		refusal, _ := issue587Refusals(pool, "v2")
		letGo, err := issue587HoldFile(internalUtil.VarPath("backups", "custom", pool, project.StorageVolume(api.ProjectDefaultName, "v2/held")))
		req.NoError(err)
		held, err := client.CreateStorageVolumeBackup(pool, "v2", api.StorageVolumeBackupsPost{Name: "held", CompressionAlgorithm: "none"})
		req.NoError(err)
		finish := sync.OnceValue(func() error { return letGo(held) })
		defer func() { _ = finish() }()
		req.Eventually(func() bool {
			names, err := client.GetStorageVolumeBackupNames(pool, "v2")
			return err == nil && len(names) == 1
		}, 30*time.Second, 10*time.Millisecond)

		// The refused restore never reaches the instance, so it can't have stopped it.
		var restores atomic.Int32
		unwrap := backupExclusionWrapRestore(func(restoreInstance func() error) error {
			restores.Add(1)

			return restoreInstance()
		})
		defer unwrap()

		req.EqualError(liveMoveWait(client.UpdateInstance("c1", api.InstancePut{Restore: "s0"}, "")), refusal)
		req.Zero(restores.Load())
		req.Equal("live default_v1", s.read(marker("v1")))

		// It doesn't keep the other volume either.
		req.NoError(liveMoveWait(client.CreateStorageVolumeBackup(pool, "v1", api.StorageVolumeBackupsPost{Name: "free", CompressionAlgorithm: "none"})))

		exists := func() bool {
			_, _, err := client.GetInstanceSnapshot("c1", "s0")
			req.True(err == nil || api.StatusErrorCheck(err, http.StatusNotFound), "%v", err)

			return err == nil
		}

		req.EqualError(liveMoveWait(client.DeleteInstanceSnapshot("c1", "s0")), refusal)
		req.True(exists())

		// The expiry leaves the snapshot to a later run.
		snap, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, "c1/s0")
		req.NoError(err)
		err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateInstanceSnapshot(snap.ID(), "", time.Now().Add(-time.Minute))
		})
		req.NoError(err)
		prune, _ := pruneExpiredAndAutoCreateInstanceSnapshotsTask(s.d)
		prune(context.Background())
		req.True(exists())

		req.NoError(finish())
		req.NoError(liveMoveWait(client.UpdateInstance("c1", api.InstancePut{Restore: "s0"}, "")))
		req.Equal(int32(1), restores.Load())
		unwrap()
		req.Equal("snap default_v1/s0", s.read(marker("v1")))
		prune(context.Background())
		req.False(exists())
	})

	s.Run("volume-restore", func() {
		req := s.Require()
		client, bin := setup()
		_, refusal := issue587Refusals(pool, "v2")
		hold := filepath.Join(bin, "hold")
		req.NoError(unix.Mkfifo(hold, 0o600))
		restored := make(chan error, 1)
		go func() {
			restored <- client.UpdateStoragePoolVolume(pool, "custom", "v2", api.StorageVolumePut{Restore: "s0"}, "")
		}()

		finish := sync.OnceValue(func() error {
			return errors.Join(issue587FinishRestore(hold, []byte("go\n"), restored), os.Remove(hold))
		})
		defer func() { _ = finish() }()
		req.Eventually(func() bool {
			_, err := os.Stat(hold + ".reached")
			return err == nil
		}, 30*time.Second, 10*time.Millisecond)

		// A direct backup is refused before its stream starts.
		resp, err := issue587Export(client, "instances/c1", `{"compression_algorithm": "none"}`)
		req.NoError(err)
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		req.NoError(err)
		req.Equal(http.StatusConflict, resp.StatusCode)
		req.Contains(string(body), "can't be backed up while it's being restored")
		req.EqualError(liveMoveWait(client.CreateInstanceBackup("c1", api.InstanceBackupsPost{Name: "full", CompressionAlgorithm: "none"})), refusal)

		// The refused backups released the instance, which a restore would find reserved.
		release, err := operationlock.ReserveSnapshotRestore(api.ProjectDefaultName, "c1")
		req.NoError(err)
		release()

		// A backup of the root disk only doesn't use the dependent volumes.
		req.NoError(liveMoveWait(client.CreateInstanceBackup("c1", api.InstanceBackupsPost{Name: "root", RootOnly: true, CompressionAlgorithm: "none"})))

		req.NoError(finish())
		req.NoError(liveMoveWait(client.CreateInstanceBackup("c1", api.InstanceBackupsPost{Name: "full", CompressionAlgorithm: "none"})))
	})

	s.Run("instance-backup", func() {
		req := s.Require()
		client, _ := setup()
		refusal, _ := issue587Refusals(pool, "v1")
		letGo, err := issue587HoldFile(internalUtil.VarPath("backups", "instances", "c1", "held"))
		req.NoError(err)
		held, err := client.CreateInstanceBackup("c1", api.InstanceBackupsPost{Name: "held", CompressionAlgorithm: "none"})
		req.NoError(err)
		finish := sync.OnceValue(func() error { return letGo(held) })
		defer func() { _ = finish() }()
		req.Eventually(func() bool {
			names, err := client.GetInstanceBackupNames("c1")
			return err == nil && len(names) == 1
		}, 30*time.Second, 10*time.Millisecond)

		err = client.UpdateStoragePoolVolume(pool, "custom", "v1", api.StorageVolumePut{Restore: "s0"}, "")
		req.EqualError(err, refusal)
		req.True(api.StatusErrorCheck(err, http.StatusConflict))
		req.Equal("live default_v1", s.read(marker("v1")))

		req.NoError(finish())
		req.NoError(client.UpdateStoragePoolVolume(pool, "custom", "v1", api.StorageVolumePut{Restore: "s0"}, ""))
		req.Equal("snap default_v1/s0", s.read(marker("v1")))
	})
}
