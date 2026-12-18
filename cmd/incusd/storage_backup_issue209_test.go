package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	clusterRequest "github.com/lxc/incus/v7/internal/server/cluster/request"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/response"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type issue209Suite struct {
	daemonTestSuite
}

// TestIssue209StoredBackups checks that deleting and renaming volumes and buckets act on the members holding their stored backup files.
func TestIssue209StoredBackups(t *testing.T) {
	suite.Run(t, &issue209Suite{})
}

// issue209URL is the URL path of the backups of the shared volume "vol1".
const issue209URL = "/1.0/storage-pools/shared/volumes/custom/vol1/backups/"

// issue209Config is how a fake cluster member answers.
type issue209Config struct {
	holds         map[string]bool // Backup URL paths whose file the member holds.
	errStatus     int             // Status of an error answer to DELETE and POST, if any.
	drop          bool            // Drop the connection on DELETE and POST.
	malformed     bool            // Answer DELETE and POST with an error that is not an API response.
	initialStatus api.StatusCode  // Status in the mutation response (Running if unset).
	opStatus      api.StatusCode  // Final status of the operation (Success if unset).
	waitStatus    int             // Status of an error answer to the operation wait, if any.
	onMutation    func(body string)
}

// issue209Member is a fake cluster member: it answers probes for the backups it holds, and mutations with an operation.
type issue209Member struct {
	mu       sync.Mutex
	requests []string
	config   issue209Config
}

// set changes how the member answers.
func (m *issue209Member) set(f func(c *issue209Config)) {
	m.mu.Lock()
	defer m.mu.Unlock()

	f(&m.config)
}

// reset makes the member answer normally and forget its requests, keeping the backups it holds.
func (m *issue209Member) reset(f func(c *issue209Config)) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.requests = nil
	m.config = issue209Config{holds: m.config.holds}
	f(&m.config)
}

// hold makes the member hold the file of the backup at the URL path.
func (m *issue209Member) hold(path string) *issue209Member {
	m.set(func(c *issue209Config) { c.holds[path] = true })

	return m
}

// received returns "METHOD path?query body" for each request, with "(notify)" for cluster notifications.
func (m *issue209Member) received() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]string{}, m.requests...)
}

// addMember starts a fake member and registers it, with an hour-old heartbeat if offline.
func (s *issue209Suite) addMember(name string, offline bool) *issue209Member {
	member := &issue209Member{config: issue209Config{holds: map[string]bool{}}}
	reply := func(w http.ResponseWriter, status int, raw api.ResponseRaw) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(raw)
	}

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		entry := r.Method + " " + r.URL.Path
		if r.URL.RawQuery != "" {
			entry += "?" + r.URL.RawQuery
		}

		if len(body) > 0 {
			entry += " " + strings.TrimSpace(string(body))
		}

		if r.UserAgent() == clusterRequest.UserAgentNotifier {
			entry += " (notify)"
		}

		member.mu.Lock()
		member.requests = append(member.requests, entry)
		c := member.config
		member.mu.Unlock()

		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/wait"):
			if c.waitStatus != 0 {
				reply(w, c.waitStatus, api.ResponseRaw{Type: api.ErrorResponse, Code: c.waitStatus, Error: "Operation not found"})
				return
			}

			status := c.opStatus
			if status == 0 {
				status = api.Success
			}

			op := api.Operation{ID: "op", Class: "task", Status: status.String(), StatusCode: status}
			if status == api.Failure {
				op.Err = "Failed on " + name
			}

			reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: op})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/export"):
			_, _ = w.Write([]byte("archive on " + name))
		case r.Method == http.MethodGet:
			if !c.holds[r.URL.Path] {
				reply(w, http.StatusNotFound, api.ResponseRaw{Type: api.ErrorResponse, Code: http.StatusNotFound, Error: "Backup file not found on this member"})
				return
			}

			reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success)})
		case c.drop:
			hijacker, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hijacker.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
		case c.malformed:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("Not an API response"))
		case c.errStatus != 0:
			reply(w, c.errStatus, api.ResponseRaw{Type: api.ErrorResponse, Code: c.errStatus, Error: "Refused by " + name})
		default:
			if c.onMutation != nil {
				c.onMutation(string(body))
			}

			status := c.initialStatus
			if status == 0 {
				status = api.Running
			}

			reply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/op", Metadata: api.Operation{ID: "op", Class: "task", Status: status.String(), StatusCode: status}})
		}
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{s.d.endpoints.NetworkCert().KeyPair()}}
	server.StartTLS()
	s.T().Cleanup(server.Close)

	heartbeat := time.Now()
	if offline {
		heartbeat = heartbeat.Add(-time.Hour)
	}

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateNode(name, server.Listener.Addr().String())
		if err != nil {
			return err
		}

		return tx.SetNodeHeartbeat(server.Listener.Addr().String(), heartbeat)
	})
	s.Require().NoError(err)

	return member
}

// clustered makes the daemon a cluster member until the returned function runs.
func (s *issue209Suite) clustered() func() {
	s.d.serverClustered = true

	return func() { s.d.serverClustered = false }
}

// tools puts fake ceph tools alone on PATH: commands containing failing fail, "rbd mv" and radosgw-admin succeed, the rest is "not found".
func (s *issue209Suite) tools(failing string) {
	if failing == "" {
		failing = "nothing fails"
	}

	binDir := s.T().TempDir()
	script := "#!/bin/sh\ncase \"$*\" in *--version*) echo 'ceph version 19.2.0 (0) squid (stable)'; exit 0;; *\"" + failing + "\"*) exit 1;; *\" mv \"*) exit 0;; esac\ncase \"${0##*/}\" in radosgw-admin) exit 0;; esac\nexit 2\n"
	for _, name := range []string{"ceph", "rbd", "radosgw-admin"} {
		s.Require().NoError(os.WriteFile(filepath.Join(binDir, name), []byte(script), 0o755))
	}

	s.T().Setenv("PATH", binDir)
}

// sharedVolume creates the shared ceph volume "vol1" on the pool "shared" with the given backups, the first of them with its file here.
func (s *issue209Suite) sharedVolume(backupNames ...string) {
	ctx := context.Background()
	var poolID int64
	err := s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		poolID, err = tx.GetStoragePoolID(ctx, "shared")

		return err
	})
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		poolID, err = dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "shared", "", "ceph", map[string]string{})
		s.Require().NoError(err)

		err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.StoragePoolCreated("shared")
		})
	}

	s.Require().NoError(err)

	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "vol1", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeBlock, time.Now())
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, "UPDATE storage_volumes SET node_id = NULL WHERE id = ?", volID)
		if err != nil {
			return err
		}

		for _, backupName := range backupNames {
			err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: "vol1/" + backupName, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	if len(backupNames) > 0 {
		s.writeFile(s.volumeBackupPath("vol1/" + backupNames[0]))
	}
}

// volumeBackupPath returns the path of a stored backup of a volume of the pool "shared".
func (s *issue209Suite) volumeBackupPath(name string) string {
	return internalUtil.VarPath("backups", "custom", "shared", project.StorageVolume(api.ProjectDefaultName, name))
}

// writeFile creates a backup file.
func (s *issue209Suite) writeFile(path string) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o700))
	s.Require().NoError(os.WriteFile(path, []byte("archive"), 0o600))
}

// call runs a function with the real storage drivers.
func (s *issue209Suite) call(f func() error) error {
	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = true }()

	return f()
}

// sharedPool loads the pool "shared" with its real driver.
func (s *issue209Suite) sharedPool() storagePools.Pool {
	var pool storagePools.Pool
	err := s.call(func() error {
		var err error
		pool, err = storagePools.LoadByName(s.d.State(), "shared")

		return err
	})
	s.Require().NoError(err)
	s.Require().True(pool.Driver().Info().Remote)

	return pool
}

// deleteVolume deletes "vol1" of the pool through its backend.
func (s *issue209Suite) deleteVolume(pool storagePools.Pool) error {
	return s.call(func() error {
		return pool.DeleteCustomVolume(api.ProjectDefaultName, "vol1", &operations.Operation{})
	})
}

// renameVolume renames "vol1" of the pool to "vol2" through its backend.
func (s *issue209Suite) renameVolume(pool storagePools.Pool) error {
	return s.call(func() error {
		return pool.RenameCustomVolume(api.ProjectDefaultName, "vol1", "vol2", &operations.Operation{})
	})
}

// volumeBackups returns the backup names of a volume of the pool "shared", and whether the volume exists.
func (s *issue209Suite) volumeBackups(volName string) ([]string, bool) {
	var names []string
	exists := true
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "shared")
		if err != nil {
			return err
		}

		_, err = tx.GetStoragePoolVolume(ctx, poolID, api.ProjectDefaultName, db.StoragePoolVolumeTypeCustom, volName, true)
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			exists = false
			return nil
		}

		if err != nil {
			return err
		}

		names, err = tx.GetStoragePoolVolumeBackupsNames(ctx, api.ProjectDefaultName, volName, poolID)

		return err
	})
	s.Require().NoError(err)

	return names, exists
}

// issue209Logger records the warnings about stored backup files left on other members.
type issue209Logger struct {
	logger.Logger

	mu       sync.Mutex
	warnings []string
}

// Warn records the warnings about stored backup files and passes everything on.
func (l *issue209Logger) Warn(msg string, args ...logger.Ctx) {
	if strings.Contains(msg, "may remain") {
		l.mu.Lock()
		for _, ctx := range args {
			l.warnings = append(l.warnings, fmt.Sprintf("%v", ctx))
		}

		l.mu.Unlock()
	}

	l.Logger.Warn(msg, args...)
}

// all returns the recorded warnings as one string.
func (l *issue209Logger) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return strings.Join(l.warnings, "\n")
}

// captureWarnings records the warnings about stored backup files until the test ends.
func (s *issue209Suite) captureWarnings() *issue209Logger {
	previous := logger.Log
	l := &issue209Logger{Logger: previous}
	logger.Log = l
	s.T().Cleanup(func() { logger.Log = previous })

	return l
}

// TestVolumeDeleteHandsBackupsOver checks that deleting a shared volume deletes its backups on the members holding them.
func (s *issue209Suite) TestVolumeDeleteHandsBackupsOver() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	holder := s.addMember("m2", false).hold(issue209URL + "b1")
	s.sharedVolume("b0", "b1", "b2")

	s.Require().NoError(s.deleteVolume(s.sharedPool()))

	s.ElementsMatch([]string{
		"GET " + issue209URL + "b1 (notify)",
		"GET " + issue209URL + "b2 (notify)",
		"DELETE " + issue209URL + "b1?project=default (notify)",
		"GET /1.0/operations/op/wait?project=default&timeout=-1 (notify)",
	}, holder.received())
	s.NoFileExists(s.volumeBackupPath("vol1/b0"))

	_, exists := s.volumeBackups("vol1")
	s.False(exists)
}

// TestVolumeDeleteFailures checks how deleting a shared volume treats a holder that fails or cannot be reached.
func (s *issue209Suite) TestVolumeDeleteFailures() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	warnings := s.captureWarnings()
	holder := s.addMember("m2", false).hold(issue209URL + "b1")
	s.sharedVolume("b0", "b1")
	pool := s.sharedPool()

	// Answered failures are returned, and the volume record stays.
	for name, setup := range map[string]func(c *issue209Config){
		"refused":          func(c *issue209Config) { c.errStatus = http.StatusInternalServerError },
		"operation failed": func(c *issue209Config) { c.opStatus = api.Failure },
		"operation lost":   func(c *issue209Config) { c.waitStatus = http.StatusNotFound },
		"malformed answer": func(c *issue209Config) { c.malformed = true },
		"completed, wait failed": func(c *issue209Config) {
			c.initialStatus = api.Success
			c.waitStatus = http.StatusInternalServerError
		},
	} {
		holder.reset(setup)
		s.Error(s.deleteVolume(pool), name)

		_, exists := s.volumeBackups("vol1")
		s.True(exists, name)
	}

	// A holder that cannot be reached, or whose operation still runs, leaves its file behind with a warning.
	for name, setup := range map[string]func(c *issue209Config){
		"unreachable":   func(c *issue209Config) { c.drop = true },
		"still running": func(c *issue209Config) { c.opStatus = api.Running },
		"already gone":  func(c *issue209Config) { c.errStatus = http.StatusNotFound },
	} {
		holder.reset(setup)
		before := warnings.all()
		s.NoError(s.deleteVolume(pool), name)

		_, exists := s.volumeBackups("vol1")
		s.False(exists, name)
		if name == "already gone" {
			s.Equal(before, warnings.all(), name)
		} else {
			newWarnings := strings.TrimPrefix(warnings.all(), before)
			s.Contains(newWarnings, "vol1/b1", name)
			s.Contains(newWarnings, "member:https://", name)
		}

		s.sharedVolume("b0", "b1")
	}
}

// TestVolumeDeleteUncheckedAndDuplicates checks that deleting a shared volume goes on, with a warning, when a backup's holder is unknown.
func (s *issue209Suite) TestVolumeDeleteUncheckedAndDuplicates() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	warnings := s.captureWarnings()
	offline := s.addMember("m3", true).hold(issue209URL + "b1")
	first := s.addMember("m4", false).hold(issue209URL + "b2")
	second := s.addMember("m5", false).hold(issue209URL + "b2")
	s.sharedVolume("b0", "b1", "b2")

	s.Require().NoError(s.deleteVolume(s.sharedPool()))

	s.Empty(offline.received())
	for _, member := range []*issue209Member{first, second} {
		for _, request := range member.received() {
			s.True(strings.HasPrefix(request, "GET "), request)
		}
	}

	s.Contains(warnings.all(), "m3")
	s.Contains(warnings.all(), "more than one cluster member")

	_, exists := s.volumeBackups("vol1")
	s.False(exists)
}

// TestVolumeRenameHandsBackupsOver checks that renaming a shared volume renames its backups on the members holding them.
func (s *issue209Suite) TestVolumeRenameHandsBackupsOver() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	holder := s.addMember("m2", false).hold(issue209URL + "b1")
	holder.set(func(c *issue209Config) {
		// Rename the record as the real holder does.
		c.onMutation = func(body string) {
			if strings.Contains(body, `"vol2/b1"`) {
				_ = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.RenameVolumeBackup(ctx, api.ProjectDefaultName, "shared", "vol1/b1", "vol2/b1")
				})
			}
		}
	})

	s.sharedVolume("b0", "b1")

	s.Require().NoError(s.renameVolume(s.sharedPool()))

	s.Equal([]string{
		"GET " + issue209URL + "b1 (notify)",
		"POST " + issue209URL + `b1?project=default {"name":"vol2/b1"} (notify)`,
		"GET /1.0/operations/op/wait?project=default&timeout=-1 (notify)",
	}, holder.received())
	s.FileExists(s.volumeBackupPath("vol2/b0"))

	names, exists := s.volumeBackups("vol2")
	s.True(exists)
	s.ElementsMatch([]string{"vol2/b0", "vol2/b1"}, names)
}

// TestVolumeRenameRefused checks that renaming a shared volume is refused, unchanged, while a backup's file cannot be found.
func (s *issue209Suite) TestVolumeRenameRefused() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	s.addMember("m2", false)
	s.sharedVolume("b0", "b1")
	pool := s.sharedPool()

	check := func(status int, text string) {
		err := s.renameVolume(pool)
		s.True(api.StatusErrorCheck(err, status), "%d: %v", status, err)
		s.ErrorContains(err, text)
		s.FileExists(s.volumeBackupPath("vol1/b0"))

		names, exists := s.volumeBackups("vol1")
		s.True(exists)
		s.ElementsMatch([]string{"vol1/b0", "vol1/b1"}, names)
	}

	// Nobody holds it.
	check(http.StatusNotFound, "not found on any cluster member")

	// A member that might hold it cannot be checked.
	s.addMember("m3", true)
	check(http.StatusServiceUnavailable, "not checked: m3")

	// Two members hold it.
	s.addMember("m4", false).hold(issue209URL + "b1")
	s.addMember("m5", false).hold(issue209URL + "b1")
	check(http.StatusConflict, "more than one cluster member")
}

// TestVolumeRenameRevert checks that a failed rename of a shared volume hands its backups back.
func (s *issue209Suite) TestVolumeRenameRevert() {
	restore := s.clustered()
	defer restore()
	s.tools(" mv ")
	holder := s.addMember("m2", false).hold(issue209URL + "b1")
	s.sharedVolume("b0", "b1")
	pool := s.sharedPool()

	// The storage rename fails: the backups are handed back.
	s.Error(s.renameVolume(pool))
	s.Contains(holder.received(), `POST /1.0/storage-pools/shared/volumes/custom/vol2/backups/b1?project=default {"name":"vol1/b1"} (notify)`)
	s.FileExists(s.volumeBackupPath("vol1/b0"))

	// A rename still running on the holder is not a success.
	s.tools("")
	holder.reset(func(c *issue209Config) { c.opStatus = api.Running })
	s.ErrorContains(s.renameVolume(pool), "Running")

	_, exists := s.volumeBackups("vol1")
	s.True(exists)
}

// serve runs a handler with the given path values and returns its answer, after its operation, if any, ended.
func (s *issue209Suite) serve(handler func(d *Daemon, r *http.Request) response.Response, method string, url string, body string, values map[string]string, notification bool) (int, string) {
	req := httptest.NewRequest(method, url, strings.NewReader(body))
	for key, value := range values {
		req.SetPathValue(key, value)
	}

	if notification {
		req.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
	}

	var resp response.Response
	_ = s.call(func() error {
		resp = handler(s.d, req)
		return nil
	})

	rec := httptest.NewRecorder()
	if resp.Code() != http.StatusAccepted {
		err := resp.Render(rec)
		if err != nil {
			return 0, err.Error()
		}

		return rec.Code, rec.Body.String()
	}

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().NoError(resp.Render(rec))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = op.Wait(ctx)
	if err != nil {
		return http.StatusInternalServerError, err.Error()
	}

	return rec.Code, rec.Body.String()
}

// issue209Values returns the path values of a request for a backup of a volume of the pool "shared".
func issue209Values(volName string, backupName string) map[string]string {
	return map[string]string{"poolName": "shared", "type": "custom", "volumeName": volName, "backupName": backupName}
}

// TestBackupHandlers checks the backup handlers of a shared volume: own files for other members, hand-overs for users.
func (s *issue209Suite) TestBackupHandlers() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	holder := s.addMember("m2", false).hold(issue209URL + "b1")
	s.sharedVolume("b0", "b1", "b2")
	s.writeFile(s.volumeBackupPath("vol1/b2"))

	// Probes are answered from this member's own file.
	code, body := s.serve(storagePoolVolumeTypeCustomBackupGet, "GET", issue209URL+"b0", "", issue209Values("vol1", "b0"), true)
	s.Equal(http.StatusOK, code, body)
	code, body = s.serve(storagePoolVolumeTypeCustomBackupGet, "GET", issue209URL+"b1", "", issue209Values("vol1", "b1"), true)
	s.Equal(http.StatusNotFound, code, body)

	// A full new name is refused from users, here and before a hand-over.
	for _, backupName := range []string{"b0", "b1"} {
		code, body = s.serve(storagePoolVolumeTypeCustomBackupPost, "POST", issue209URL+backupName, `{"name":"vol2/x"}`, issue209Values("vol1", backupName), false)
		s.Equal(http.StatusBadRequest, code, body)
	}

	s.Empty(holder.received())

	// User requests for a backup whose file is on m2 are handed over, without target and with their body.
	target := "?target=" + s.d.State().ServerName
	renameBody := " { \"name\": \"b9\" }\n"
	forwardedBody := make(chan string, 1)
	holder.set(func(c *issue209Config) {
		c.onMutation = func(body string) {
			if body != "" {
				forwardedBody <- body
			}
		}
	})

	code, body = s.serve(storagePoolVolumeTypeCustomBackupPost, "POST", issue209URL+"b1"+target, renameBody, issue209Values("vol1", "b1"), false)
	s.Equal(http.StatusAccepted, code, body)
	select {
	case receivedBody := <-forwardedBody:
		s.Equal(renameBody, receivedBody)

	default:
		s.Fail("Rename body was not handed over")
	}

	s.serve(storagePoolVolumeTypeCustomBackupDelete, "DELETE", issue209URL+"b1"+target, "", issue209Values("vol1", "b1"), false)
	_, body = s.serve(storagePoolVolumeTypeCustomBackupExportGet, "GET", issue209URL+"b1/export"+target, "", issue209Values("vol1", "b1"), false)
	s.Equal("archive on m2", body)

	var handedOver []string
	for _, request := range holder.received() {
		if request != "GET "+issue209URL+"b1 (notify)" {
			handedOver = append(handedOver, request)
		}
	}

	s.Equal([]string{
		"POST " + issue209URL + `b1 { "name": "b9" } (notify)`,
		"DELETE " + issue209URL + "b1 (notify)",
		"GET " + issue209URL + "b1/export (notify)",
	}, handedOver)

	names, _ := s.volumeBackups("vol1")
	s.ElementsMatch([]string{"vol1/b0", "vol1/b1", "vol1/b2"}, names)

	// A member renaming the volume hands over a full new name: file and record move here, and back.
	code, body = s.serve(storagePoolVolumeTypeCustomBackupPost, "POST", issue209URL+"b0", `{"name":"vol2/b0"}`, issue209Values("vol1", "b0"), true)
	s.Equal(http.StatusAccepted, code, body)
	s.FileExists(s.volumeBackupPath("vol2/b0"))
	code, body = s.serve(storagePoolVolumeTypeCustomBackupPost, "POST", "/1.0/storage-pools/shared/volumes/custom/vol2/backups/b0", `{"name":"vol1/b0"}`, issue209Values("vol2", "b0"), true)
	s.Equal(http.StatusAccepted, code, body)
	s.FileExists(s.volumeBackupPath("vol1/b0"))

	// A handed-over delete is served from this member's file; without the file it is refused, and nobody is asked.
	code, body = s.serve(storagePoolVolumeTypeCustomBackupDelete, "DELETE", issue209URL+"b2", "", issue209Values("vol1", "b2"), true)
	s.Equal(http.StatusAccepted, code, body)
	s.NoFileExists(s.volumeBackupPath("vol1/b2"))
	before := len(holder.received())
	code, body = s.serve(storagePoolVolumeTypeCustomBackupDelete, "DELETE", issue209URL+"b1", "", issue209Values("vol1", "b1"), true)
	s.Equal(http.StatusNotFound, code, body)
	s.Len(holder.received(), before)

	names, _ = s.volumeBackups("vol1")
	s.ElementsMatch([]string{"vol1/b0", "vol1/b1"}, names)

	// Standalone, or with the file here, nobody is asked.
	s.d.serverClustered = false
	_, body = s.serve(storagePoolVolumeTypeCustomBackupExportGet, "GET", issue209URL+"b1/export", "", issue209Values("vol1", "b1"), false)
	s.Contains(body, "no such file")
	s.d.serverClustered = true
	code, body = s.serve(storagePoolVolumeTypeCustomBackupDelete, "DELETE", issue209URL+"b0", "", issue209Values("vol1", "b0"), false)
	s.Equal(http.StatusAccepted, code, body)
	s.Len(holder.received(), before)
}

// bucket creates the bucket "gamma" on a new pool with the given backups, the first of them with its file here.
func (s *issue209Suite) bucket(poolName string, driver string, config map[string]string, backupNames ...string) {
	ctx := context.Background()
	poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), poolName, "", driver, config)
	s.Require().NoError(err)

	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated(poolName)
		if err != nil {
			return err
		}

		bucketID, err := tx.CreateStoragePoolBucket(ctx, poolID, api.ProjectDefaultName, driver == "dir", api.StorageBucketsPost{Name: "gamma"})
		if err != nil {
			return err
		}

		for _, backupName := range backupNames {
			err = tx.CreateStoragePoolBucketBackup(ctx, db.StoragePoolBucketBackup{BucketID: bucketID, Name: "gamma/" + backupName, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	s.writeFile(s.bucketBackupsPath(poolName) + "/" + backupNames[0])
}

// bucketBackupsPath returns the backups directory of the bucket "gamma" of a pool.
func (s *issue209Suite) bucketBackupsPath(poolName string) string {
	return internalUtil.VarPath("backups", "buckets", poolName, project.StorageBucket(api.ProjectDefaultName, "gamma"))
}

// bucketDelete deletes the bucket "gamma" of a pool through the API handler.
func (s *issue209Suite) bucketDelete(poolName string) (int, string) {
	return s.serve(storagePoolBucketDelete, "DELETE", "/1.0/storage-pools/"+poolName+"/buckets/gamma", "", map[string]string{"poolName": poolName, "bucketName": "gamma"}, false)
}

// TestBucketDeleteRemovesBackups checks that deleting a bucket deletes its stored backups, here and on the members holding them.
func (s *issue209Suite) TestBucketDeleteRemovesBackups() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	holder := s.addMember("m2", false).hold("/1.0/storage-pools/bpool/buckets/gamma/backups/b1").hold("/1.0/storage-pools/obj/buckets/gamma/backups/b1")

	// A member-local bucket is cleaned locally, including strays: no member is asked.
	s.bucket("bpool", "dir", map[string]string{"source": s.T().TempDir()}, "b0", "b1")
	s.writeFile(s.bucketBackupsPath("bpool") + "/stray")
	code, body := s.bucketDelete("bpool")
	s.Equal(http.StatusOK, code, body)
	s.NoDirExists(s.bucketBackupsPath("bpool"))
	s.Empty(holder.received())

	// A shared bucket's backup stored on another member is deleted there.
	s.bucket("obj", "cephobject", map[string]string{}, "b0", "b1")
	code, body = s.bucketDelete("obj")
	s.Equal(http.StatusOK, code, body)
	s.NoDirExists(s.bucketBackupsPath("obj"))
	s.Contains(holder.received(), "DELETE /1.0/storage-pools/obj/buckets/gamma/backups/b1?project=default (notify)")
}

// TestBucketDeleteStorageFailure checks that a shared bucket's backups are deleted before its storage, which may fail.
func (s *issue209Suite) TestBucketDeleteStorageFailure() {
	restore := s.clustered()
	defer restore()
	s.tools("bucket rm")
	holder := s.addMember("m2", false).hold("/1.0/storage-pools/obj/buckets/gamma/backups/b1")
	offline := s.addMember("m3", true).hold("/1.0/storage-pools/obj/buckets/gamma/backups/b2")
	s.bucket("obj", "cephobject", map[string]string{}, "b0", "b1", "b2")
	holder.set(func(c *issue209Config) {
		c.onMutation = func(_ string) {
			_ = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.DeleteStoragePoolBucketBackup(ctx, api.ProjectDefaultName, "obj", "gamma/b1")
			})
		}
	})

	code, body := s.bucketDelete("obj")
	s.Equal(http.StatusInternalServerError, code, body)
	s.NoDirExists(s.bucketBackupsPath("obj"))
	s.Contains(holder.received(), "DELETE /1.0/storage-pools/obj/buckets/gamma/backups/b1?project=default (notify)")
	s.Empty(offline.received())

	var names []string
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "obj")
		if err != nil {
			return err
		}

		bucket, err := tx.GetStoragePoolBucket(ctx, poolID, api.ProjectDefaultName, false, "gamma")
		if err != nil {
			return err
		}

		names, err = tx.GetStoragePoolBucketBackupsName(ctx, bucket.ID)

		return err
	})
	s.Require().NoError(err)

	// The backup whose holder could not be checked keeps its record while the bucket stays.
	s.Equal([]string{"gamma/b2"}, names)
}

// TestBackupDeleteUnchecked checks that deleting a backup whose file may be on an unchecked member warns about it.
func (s *issue209Suite) TestBackupDeleteUnchecked() {
	restore := s.clustered()
	defer restore()
	s.tools("")
	warnings := s.captureWarnings()
	offline := s.addMember("m3", true).hold(issue209URL + "b1")
	s.sharedVolume("b0", "b1")

	code, body := s.serve(storagePoolVolumeTypeCustomBackupDelete, "DELETE", issue209URL+"b1", "", issue209Values("vol1", "b1"), false)
	s.Equal(http.StatusAccepted, code, body)
	s.Empty(offline.received())

	names, _ := s.volumeBackups("vol1")
	s.Equal([]string{"vol1/b0"}, names)
	s.Contains(warnings.all(), "m3")
}

// TestBucketDeleteRecordFailure checks that a bucket delete whose record cannot be deleted fails.
func (s *issue209Suite) TestBucketDeleteRecordFailure() {
	s.bucket("bpool", "dir", map[string]string{"source": s.T().TempDir()}, "b0")
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, "CREATE TRIGGER issue209_keep_bucket BEFORE DELETE ON storage_buckets BEGIN SELECT RAISE(ABORT, 'issue209 kept the bucket'); END")
		return err
	})
	s.Require().NoError(err)

	code, body := s.bucketDelete("bpool")
	s.Equal(http.StatusInternalServerError, code)
	s.Contains(body, "issue209 kept the bucket")

	// The backups went before the bucket.
	s.NoDirExists(s.bucketBackupsPath("bpool"))
	err = s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		poolID, err := tx.GetStoragePoolID(ctx, "bpool")
		if err != nil {
			return err
		}

		bucket, err := tx.GetStoragePoolBucket(ctx, poolID, api.ProjectDefaultName, true, "gamma")
		if err != nil {
			return err
		}

		names, err := tx.GetStoragePoolBucketBackupsName(ctx, bucket.ID)
		s.Empty(names)

		return err
	})
	s.NoError(err)
}

// TestMemberLocalVolume checks that a member-local volume's backups are never looked for on other members.
func (s *issue209Suite) TestMemberLocalVolume() {
	restore := s.clustered()
	defer restore()
	holder := s.addMember("m2", false).hold("/1.0/storage-pools/lpool/volumes/custom/lvol/backups/b1").hold("/1.0/storage-pools/lpool/volumes/custom/lvol/backups/b2")

	ctx := context.Background()
	poolID, err := dbStoragePoolCreateAndUpdateCache(ctx, s.d.State(), "lpool", "", "dir", map[string]string{"source": s.T().TempDir()})
	s.Require().NoError(err)

	err = s.d.State().DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		err := tx.StoragePoolCreated("lpool")
		if err != nil {
			return err
		}

		volID, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, "lvol", "", db.StoragePoolVolumeTypeCustom, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil {
			return err
		}

		for _, name := range []string{"lvol/b1", "lvol/b2"} {
			err = tx.CreateStoragePoolVolumeBackup(ctx, db.StoragePoolVolumeBackup{VolumeID: volID, Name: name, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
			if err != nil {
				return err
			}
		}

		return nil
	})
	s.Require().NoError(err)

	values := map[string]string{"poolName": "lpool", "type": "custom", "volumeName": "lvol", "backupName": "b1"}
	code, body := s.serve(storagePoolVolumeTypeCustomBackupDelete, "DELETE", "/1.0/storage-pools/lpool/volumes/custom/lvol/backups/b1", "", values, false)
	s.Equal(http.StatusAccepted, code, body)

	var pool storagePools.Pool
	err = s.call(func() error {
		pool, err = storagePools.LoadByName(s.d.State(), "lpool")
		if err != nil {
			return err
		}

		return pool.DeleteCustomVolume(api.ProjectDefaultName, "lvol", &operations.Operation{})
	})
	s.NoError(err)
	s.Empty(holder.received())
}
