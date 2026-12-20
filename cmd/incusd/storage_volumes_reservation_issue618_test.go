package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	incus "github.com/lxc/incus/v7/client"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/shared/api"
)

// issue618Changes are the changes of volume "v": a refresh from volume "src" by a copy or a migration, and the rename of its snapshot "snap1".
var issue618Changes = []string{"copy", "migration", "rename"}

// issue618Source is the source server of a copy, which keeps the operation of its side of a migration.
type issue618Source struct {
	incus.InstanceServer

	op incus.Operation
}

// MigrateStoragePoolVolume starts the source's side of a migration.
func (s *issue618Source) MigrateStoragePoolVolume(pool string, volume api.StorageVolumePost) (incus.Operation, error) {
	var err error
	s.op, err = s.InstanceServer.MigrateStoragePoolVolume(pool, volume)

	return s.op, err
}

// issue618Setup creates volume "v" as issue587Setup does and volume "src", which holds the returned data, and returns a client and the change with its source.
func (s *issue525Suite) issue618Setup(change string) (refreshed []byte, client incus.InstanceServer, run func(volumeOnly bool) error, source *issue618Source) {
	s.issue587Setup()
	s.createBlockVolume("src")
	refreshed = bytes.Repeat([]byte{0x33}, issue525Size)
	s.Require().NoError(os.WriteFile(issue525VolumeFile("src"), refreshed, 0o600))
	client = s.issue587Client()

	if change == "rename" {
		return refreshed, client, func(bool) error {
			return liveMoveWait(client.RenameStoragePoolVolumeSnapshot(issue525Pool, "custom", "v", "snap1", api.StorageVolumeSnapshotPost{Name: "renamed"}))
		}, &issue618Source{}
	}

	source = &issue618Source{InstanceServer: client}
	if change == "migration" {
		// A server on another socket is another server to the copy, which then relays a migration between the two.
		socket := filepath.Join(s.tmpdir, "other.socket")
		s.Require().NoError(os.Symlink(s.d.State().OS.GetUnixSocket(), socket))
		other, err := incus.ConnectIncusUnix(socket, nil)
		s.Require().NoError(err)
		s.T().Cleanup(other.Disconnect)
		source.InstanceServer = other
	}

	return refreshed, client, func(volumeOnly bool) error {
		op, err := client.CopyStoragePoolVolume(issue525Pool, source, issue525Pool, api.StorageVolume{Name: "src", Type: "custom", ContentType: "block"}, &incus.StoragePoolVolumeCopyArgs{Name: "v", Mode: "relay", VolumeOnly: volumeOnly, Refresh: true})
		if err != nil {
			return err
		}

		return op.Wait()
	}, source
}

// issue618Export starts a direct export of volume "v" with its snapshots.
func (s *issue525Suite) issue618Export(client incus.InstanceServer) *http.Response {
	resp, err := issue587Export(client, "storage-pools/"+issue525Pool+"/volumes/custom/v", `{"compression_algorithm": "none"}`)
	s.Require().NoError(err)

	return resp
}

// issue618Reserved reports whether a change still reserves a custom volume.
func issue618Reserved() bool {
	customVolumeReservationsLock.Lock()
	defer customVolumeReservationsLock.Unlock()

	return len(customVolumeChanges) > 0
}

// TestIssue618BackupExcludesChanges checks that a backup of a custom volume refuses its refresh and the rename of its snapshots until it ends.
func (s *issue525Suite) TestIssue618BackupExcludesChanges() {
	for _, change := range issue618Changes {
		s.Run(change, func() {
			s.TearDownTest()
			s.SetupTest()
			s.setupDirPool()
			s.realStorage(func() {
				req := s.Require()
				refreshed, client, run, source := s.issue618Setup(change)
				refusal, _ := issue587Refusals(issue525Pool, "v")
				old := bytes.Repeat([]byte{0x11}, issue525Size)
				current := bytes.Repeat([]byte{0x22}, issue525Size)

				// The client stops reading in the middle of the first snapshot.
				resp := s.issue618Export(client)
				defer func() { _ = resp.Body.Close() }()
				req.Equal(http.StatusOK, resp.StatusCode)
				archive := &bytes.Buffer{}
				_, err := io.CopyN(archive, resp.Body, issue525Short)
				req.NoError(err)

				for _, volumeOnly := range []bool{true, false} {
					source.op = nil
					req.ErrorContains(issue587Within(func() error { return run(volumeOnly) }), refusal)
					req.Equal(change == "migration", source.op != nil)
					if source.op != nil {
						// The source learns the reason too.
						req.EqualError(liveMoveWait(source.op, nil), refusal)
					}

					req.True(s.issue587VolumeHolds(current))
					req.True(s.volumeExists("v/snap0"))
					req.True(s.volumeExists("v/snap1"))
				}

				// The archive holds the volume and its snapshots as they were.
				_, err = io.Copy(archive, resp.Body)
				req.NoError(err)
				for name, want := range map[string][]byte{"volume-snapshots/snap0.img": old, "volume-snapshots/snap1.img": old, "volume.img": current} {
					data, err := issue587Archive(bytes.NewReader(archive.Bytes()), "backup/"+name)
					req.NoError(err, name)
					req.True(bytes.Equal(want, data), name)
				}

				// Wait for the backup to release the volume.
				req.Eventually(func() bool { return run(false) == nil }, 30*time.Second, 10*time.Millisecond)
				req.Equal(change != "rename", s.issue587VolumeHolds(refreshed))
				req.Equal(change == "rename", s.volumeExists("v/snap0"))
				req.Equal(change == "rename", s.volumeExists("v/renamed"))
				req.False(issue618Reserved())
			})
		})
	}
}

// TestIssue618ChangesExcludeBackups checks that a refresh of a custom volume and the rename of its snapshot refuse backups until they end.
func (s *issue525Suite) TestIssue618ChangesExcludeBackups() {
	for _, change := range append([]string{"failed-migration"}, issue618Changes...) {
		s.Run(change, func() {
			s.TearDownTest()
			s.SetupTest()
			s.setupDirPool()

			// The rename waits where it reports its end.
			reached := make(chan struct{})
			release := make(chan struct{})
			s.d.events = events.NewServer(false, false, func(event api.Event) {
				if event.Type == api.EventTypeLifecycle && bytes.Contains(event.Metadata, []byte(api.EventLifecycleStorageVolumeSnapshotRenamed)) {
					close(reached)
					<-release
				}
			})

			s.realStorage(func() {
				req := s.Require()
				refreshed, client, run, _ := s.issue618Setup(change)
				current, err := os.ReadFile(issue525VolumeFile("v"))
				req.NoError(err)
				_, refusal := issue587Refusals(issue525Pool, "v")

				var finish func() error
				switch change {
				case "copy":
					// The refresh clears the volume and then waits for the source's data.
					sourceFile := issue525VolumeFile("src")
					req.NoError(os.Remove(sourceFile))
					req.NoError(unix.Mkfifo(sourceFile, 0o600))
					done := make(chan error, 1)
					go func() { done <- run(true) }()
					finish = sync.OnceValue(func() error { return issue587FinishRestore(sourceFile, refreshed, done) })
					defer func() { _ = finish() }()
					req.Eventually(func() bool { return !s.issue587VolumeHolds(current) }, 30*time.Second, 10*time.Millisecond)

				case "migration", "failed-migration":
					// Two refreshes don't refuse each other, and the end of one doesn't release the volume.
					other, otherSender := s.startSink("v", true)
					op, sender := s.startSink("v", true)
					otherSender.fail()
					req.ErrorContains(s.waitOp(other), issue525SourceError)

					finish = func() error {
						if change == "failed-migration" {
							// The source leaves without a word.
							sender.closeNormally()
							return s.waitOp(op)
						}

						err := sender.sendData(issue525Size)
						if err == nil {
							_, err = sender.readAck()
						}

						sender.closeNormally()

						return errors.Join(err, s.waitOp(op))
					}

				case "rename":
					done := make(chan error, 1)
					go func() { done <- run(true) }()
					finish = sync.OnceValue(func() error {
						close(release)
						select {
						case err := <-done:
							return err
						case <-time.After(30 * time.Second):
							return errors.New("Timed out waiting for the rename")
						}
					})
					defer func() { _ = finish() }()
					select {
					case <-reached:
					case <-time.After(30 * time.Second):
						req.FailNow("The rename did not get to its end")
					}
				}

				resp := s.issue618Export(client)
				body, err := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				req.NoError(err)
				req.Equal(http.StatusConflict, resp.StatusCode)
				req.Contains(string(body), "can't be backed up while")
				backup := api.StorageVolumeBackupsPost{Name: "stored", CompressionAlgorithm: "none"}
				req.EqualError(liveMoveWait(client.CreateStorageVolumeBackup(issue525Pool, "v", backup)), refusal)

				err = finish()
				if change == "failed-migration" {
					req.Error(err)
					req.NoError(os.WriteFile(issue525VolumeFile("v"), current, 0o600))
				} else {
					req.NoError(err)
				}

				// The ended change released the volume, and so does one that fails for want of its source or its snapshot.
				req.False(issue618Reserved())
				if change == "copy" || change == "rename" {
					req.NoError(os.Remove(issue525VolumeFile("src")))
					req.Error(run(true))
					req.False(issue618Reserved())
				}

				req.NoError(liveMoveWait(client.CreateStorageVolumeBackup(issue525Pool, "v", backup)))
			})
		})
	}
}
