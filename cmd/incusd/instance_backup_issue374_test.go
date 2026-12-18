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
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/request"
	"github.com/lxc/incus/v7/internal/server/response"
	internalUtil "github.com/lxc/incus/v7/internal/util"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type issue374Suite struct {
	daemonTestSuite
}

// TestIssue374InstanceBackups checks that an instance's delete and rename reach the cluster member holding each stored
// backup's file, and that a failed rename is undone.
func TestIssue374InstanceBackups(t *testing.T) {
	suite.Run(t, &issue374Suite{})
}

// issue374Member is a fake cluster member that holds stored backup files and serves the backup requests handed to it
// like a real member: it changes the backup records and answers with an operation.
type issue374Member struct {
	mu       sync.Mutex
	requests []string
	holds    map[string]bool // Backup URL paths whose file the member holds.
	refuse   int             // Status of an error answer to DELETE and POST, if any.
	drop     bool            // Drop the connection of DELETE and POST after making the change.
	waitErr  int             // Status of an error answer to the operation wait, if any.
	running  bool            // Answer the operation wait with a still running operation.
	keep     bool            // Accept DELETE and POST without making the change.
}

// hold makes the member hold the file of the backup at the URL path.
func (m *issue374Member) hold(path string) *issue374Member {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.holds[path] = true

	return m
}

// set changes how the member answers.
func (m *issue374Member) set(f func(m *issue374Member)) {
	m.mu.Lock()
	defer m.mu.Unlock()

	f(m)
}

// received returns "METHOD path?query body" for each request, with "(notify)" for cluster notifications.
func (m *issue374Member) received() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]string{}, m.requests...)
}

// issue374BackupPath returns the URL path of an instance backup from its full name.
func issue374BackupPath(fullName string) string {
	instanceName, backupName, _ := api.GetParentAndSnapshotName(fullName)

	return "/1.0/instances/" + instanceName + "/backups/" + backupName
}

// issue374Wait is the operation wait request a hand-off sends.
const issue374Wait = "GET /1.0/operations/op/wait?project=default&timeout=-1 (notify)"

// addMember starts a fake member and registers it, with an hour-old heartbeat if offline.
func (s *issue374Suite) addMember(name string, offline bool) *issue374Member {
	member := &issue374Member{holds: map[string]bool{}}
	reply := func(w http.ResponseWriter, status int, raw api.ResponseRaw) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(raw)
	}

	fail := func(w http.ResponseWriter, status int, message string) {
		reply(w, status, api.ResponseRaw{Type: api.ErrorResponse, Code: status, Error: message})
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
		holds := member.holds[r.URL.Path]
		refuse, drop, waitErr, running, keep := member.refuse, member.drop, member.waitErr, member.running, member.keep
		member.mu.Unlock()

		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/wait"):
			if waitErr != 0 {
				fail(w, waitErr, "Operation not found")
				return
			}

			op := api.Operation{ID: "op", Class: "task", Status: api.Success.String(), StatusCode: api.Success}
			if running {
				op.Status, op.StatusCode = api.Running.String(), api.Running
			}

			reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success), Metadata: op})
		case r.Method == http.MethodGet:
			if !holds {
				fail(w, http.StatusNotFound, "Backup file not found on this member")
				return
			}

			reply(w, http.StatusOK, api.ResponseRaw{Type: api.SyncResponse, Status: api.Success.String(), StatusCode: int(api.Success)})
		case refuse != 0:
			fail(w, refuse, "Refused by "+name)
		case !holds:
			fail(w, http.StatusNotFound, "Backup file not found on this member")
		default:
			if !keep {
				status, message := s.holderChange(member, r.Method, r.URL.Path, body)
				if status != 0 {
					fail(w, status, message)
					return
				}
			}

			if drop {
				hijacker, ok := w.(http.Hijacker)
				if ok {
					conn, _, err := hijacker.Hijack()
					if err == nil {
						_ = conn.Close()
					}
				}

				return
			}

			op := api.Operation{ID: "op", Class: "task", Status: api.Running.String(), StatusCode: api.Running}
			reply(w, http.StatusAccepted, api.ResponseRaw{Type: api.AsyncResponse, Status: api.OperationCreated.String(), StatusCode: int(api.OperationCreated), Operation: "/1.0/operations/op", Metadata: op})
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

// holderChange makes the change a member holding a backup's file makes for a DELETE or a POST: the record, and which
// file it holds. It returns the status of an error answer, if any.
func (s *issue374Suite) holderChange(member *issue374Member, method string, path string, body []byte) (int, string) {
	parts := strings.Split(strings.TrimPrefix(path, "/1.0/instances/"), "/")
	if len(parts) != 3 || parts[1] != "backups" {
		return http.StatusBadRequest, "Unexpected request"
	}

	oldName := parts[0] + "/" + parts[2]
	newName := ""
	if method == http.MethodPost {
		req := api.InstanceBackupPost{}
		err := json.Unmarshal(body, &req)
		if err != nil {
			return http.StatusBadRequest, err.Error()
		}

		newName = req.Name
	}

	status := 0
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.GetInstanceBackup(ctx, api.ProjectDefaultName, oldName)
		if err != nil {
			status = http.StatusNotFound
			return nil
		}

		if newName == "" {
			return tx.DeleteInstanceBackup(ctx, api.ProjectDefaultName, oldName)
		}

		_, err = tx.GetInstanceBackup(ctx, api.ProjectDefaultName, newName)
		if err == nil {
			status = http.StatusConflict
			return nil
		}

		return tx.RenameInstanceBackup(ctx, api.ProjectDefaultName, oldName, newName)
	})
	if err != nil {
		return http.StatusInternalServerError, err.Error()
	}

	if status != 0 {
		return status, "Refused like the holder would"
	}

	member.mu.Lock()
	defer member.mu.Unlock()

	delete(member.holds, path)
	if newName != "" {
		member.holds[issue374BackupPath(newName)] = true
	}

	return 0, ""
}

// clustered makes the daemon a cluster member until the returned function runs.
func (s *issue374Suite) clustered() func() {
	s.d.serverClustered = true

	return func() { s.d.serverClustered = false }
}

// create creates a stopped instance of the type.
func (s *issue374Suite) create(instType instancetype.Type, name string, devices deviceConfig.Devices) instance.Instance {
	st := s.d.State()
	st.InstanceTypes = map[instancetype.Type]error{instancetype.Container: nil, instancetype.VM: nil}

	inst, op, _, err := instance.CreateInternal(st, db.InstanceArgs{Type: instType, Name: name, Devices: devices}, nil, true, true, false)
	s.Require().NoError(err)
	op.Done(nil)

	return inst
}

// load loads the instance by name.
func (s *issue374Suite) load(name string) instance.Instance {
	inst, err := instance.LoadByProjectAndName(s.d.State(), api.ProjectDefaultName, name)
	s.Require().NoError(err)

	return inst
}

// backupFile returns the path of a stored backup's file on this member.
func (s *issue374Suite) backupFile(fullName string) string {
	return internalUtil.VarPath("backups", "instances", project.Instance(api.ProjectDefaultName, fullName))
}

// writeFile writes a file and its parent directories.
func (s *issue374Suite) writeFile(path string, content string) {
	s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o700))
	s.Require().NoError(os.WriteFile(path, []byte(content), 0o600))
}

// addBackup records a stored backup of the instance, with its file here if withFile.
func (s *issue374Suite) addBackup(inst instance.Instance, fullName string, withFile bool) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.CreateInstanceBackup(ctx, db.InstanceBackup{InstanceID: inst.ID(), Name: fullName, CreationDate: time.Now(), ExpiryDate: time.Now().Add(time.Hour)})
	})
	s.Require().NoError(err)

	if withFile {
		s.writeFile(s.backupFile(fullName), fullName)
	}
}

// backups returns the stored backup names of the instance with the ID.
func (s *issue374Suite) backups(instID int) []string {
	names := []string{}
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		rows, err := tx.Tx().QueryContext(ctx, "SELECT name FROM instances_backups WHERE instance_id = ? ORDER BY name", instID)
		if err != nil {
			return err
		}

		defer func() { _ = rows.Close() }()

		result := []string{}
		for rows.Next() {
			var name string
			err = rows.Scan(&name)
			if err != nil {
				return err
			}

			result = append(result, name)
		}

		names = result

		return rows.Err()
	})
	s.Require().NoError(err)

	return names
}

// instanceNames returns the names of the instance records.
func (s *issue374Suite) instanceNames() []string {
	names := []string{}
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		rows, err := tx.Tx().QueryContext(ctx, "SELECT name FROM instances ORDER BY name")
		if err != nil {
			return err
		}

		defer func() { _ = rows.Close() }()

		result := []string{}
		for rows.Next() {
			var name string
			err = rows.Scan(&name)
			if err != nil {
				return err
			}

			result = append(result, name)
		}

		names = result

		return rows.Err()
	})
	s.Require().NoError(err)

	return names
}

// exec runs an SQL statement on the cluster database.
func (s *issue374Suite) exec(stmt string) {
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.Tx().ExecContext(ctx, stmt)
		return err
	})
	s.Require().NoError(err)
}

// issue374Logger records the warnings about stored backup files that may remain on another member.
type issue374Logger struct {
	logger.Logger

	mu       sync.Mutex
	warnings []string
}

// Warn records the warning about a backup file that may remain and passes everything on.
func (l *issue374Logger) Warn(msg string, args ...logger.Ctx) {
	if strings.HasPrefix(msg, "Deleted backup record whose file may remain") {
		l.mu.Lock()
		l.warnings = append(l.warnings, fmt.Sprint(args))
		l.mu.Unlock()
	}

	l.Logger.Warn(msg, args...)
}

// captureWarnings records the warnings about backup files that may remain until the returned function runs.
func (s *issue374Suite) captureWarnings() (*issue374Logger, func()) {
	previous := logger.Log
	l := &issue374Logger{Logger: previous}
	logger.Log = l

	return l, func() { logger.Log = previous }
}

// TestDeleteHandsBackupsOver checks that deleting an instance deletes each stored backup on the member holding its file.
func (s *issue374Suite) TestDeleteHandsBackupsOver() {
	restore := s.clustered()
	defer restore()

	m2 := s.addMember("m2", false)

	for i, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		name := fmt.Sprintf("i%d", i)
		inst := s.create(instType, name, nil)
		s.addBackup(inst, name+"/b0", true)
		s.addBackup(inst, name+"/b1", false)
		s.addBackup(inst, name+"/b2", false)
		m2.hold(issue374BackupPath(name + "/b1"))

		before := len(m2.received())
		s.Require().NoError(inst.Delete(true, true))

		s.Equal([]string{
			"GET " + issue374BackupPath(name+"/b1") + " (notify)",
			"DELETE " + issue374BackupPath(name+"/b1") + "?project=default (notify)",
			issue374Wait,
			"GET " + issue374BackupPath(name+"/b2") + " (notify)",
		}, m2.received()[before:], instType.String())

		s.NoFileExists(s.backupFile(name + "/b0"))
		s.Empty(s.backups(inst.ID()))
		s.NotContains(s.instanceNames(), name)
	}
}

// TestDeleteWithoutHolder checks that a backup whose file is on no member that could be checked leaves a warning.
func (s *issue374Suite) TestDeleteWithoutHolder() {
	restore := s.clustered()
	defer restore()

	warnings, restoreLog := s.captureWarnings()
	defer restoreLog()

	m2 := s.addMember("m2", false)
	m3 := s.addMember("m3", true)
	m4 := s.addMember("m4", false)

	// An offline member is not asked, and is named in the warning.
	inst := s.create(instancetype.Container, "c1", nil)
	s.addBackup(inst, "c1/b0", false)
	m3.hold(issue374BackupPath("c1/b0"))

	s.Require().NoError(inst.Delete(true, true))
	s.Empty(m3.received())
	s.Require().Len(warnings.warnings, 1)
	s.Contains(warnings.warnings[0], "m3")
	s.NotContains(s.instanceNames(), "c1")

	// Two members holding the file: neither is asked to delete it, and both are named.
	inst = s.create(instancetype.Container, "c2", nil)
	s.addBackup(inst, "c2/b0", false)
	m2.hold(issue374BackupPath("c2/b0"))
	m4.hold(issue374BackupPath("c2/b0"))

	before2, before4 := len(m2.received()), len(m4.received())
	s.Require().NoError(inst.Delete(true, true))
	s.Require().Len(warnings.warnings, 2)
	s.Contains(warnings.warnings[1], "m2")
	s.Contains(warnings.warnings[1], "m4")
	s.Equal([]string{"GET " + issue374BackupPath("c2/b0") + " (notify)"}, m2.received()[before2:])
	s.Equal([]string{"GET " + issue374BackupPath("c2/b0") + " (notify)"}, m4.received()[before4:])
	s.NotContains(s.instanceNames(), "c2")
}

// TestDeleteHandOffFailures checks that an instance delete fails while the member holding a backup's file refuses it.
func (s *issue374Suite) TestDeleteHandOffFailures() {
	restore := s.clustered()
	defer restore()

	m2 := s.addMember("m2", false)

	// A refused hand-off fails the delete and keeps the instance and the backup.
	inst := s.create(instancetype.Container, "c1", nil)
	s.addBackup(inst, "c1/b0", false)
	m2.hold(issue374BackupPath("c1/b0"))
	m2.set(func(m *issue374Member) { m.refuse = http.StatusInternalServerError })

	s.Require().Error(inst.Delete(true, true))
	s.Contains(s.instanceNames(), "c1")
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))

	// A lost operation is an error as well, and the record is not deleted here.
	m2.set(func(m *issue374Member) { m.refuse = 0; m.keep = true; m.waitErr = http.StatusNotFound })
	s.Require().Error(s.load("c1").Delete(true, true))
	s.Contains(s.instanceNames(), "c1")
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))

	// So is an operation still running when the wait ends.
	m2.set(func(m *issue374Member) { m.waitErr = 0; m.running = true })
	s.Require().Error(s.load("c1").Delete(true, true))
	s.Contains(s.instanceNames(), "c1")
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))

	// A backup already gone on the holder only has its record left here.
	m2.set(func(m *issue374Member) { m.running = false; m.keep = false; m.refuse = http.StatusNotFound })
	inst = s.create(instancetype.Container, "c2", nil)
	s.addBackup(inst, "c2/b0", false)
	m2.hold(issue374BackupPath("c2/b0"))

	s.Require().NoError(inst.Delete(true, true))
	s.Empty(s.backups(inst.ID()))
	s.NotContains(s.instanceNames(), "c2")
}

// TestRenameHandsBackupsOver checks that renaming an instance renames each stored backup on the member holding its file.
func (s *issue374Suite) TestRenameHandsBackupsOver() {
	restore := s.clustered()
	defer restore()

	m2 := s.addMember("m2", false)

	for i, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		name := fmt.Sprintf("i%d", i)
		newName := fmt.Sprintf("r%d", i)
		inst := s.create(instType, name, nil)
		s.addBackup(inst, name+"/b0", true)
		s.addBackup(inst, name+"/b1", false)
		m2.hold(issue374BackupPath(name + "/b1"))

		before := len(m2.received())
		s.Require().NoError(inst.Rename(newName, true), instType.String())

		s.Equal([]string{
			"GET " + issue374BackupPath(name+"/b1") + " (notify)",
			"POST " + issue374BackupPath(name+"/b1") + `?project=default {"name":"` + newName + `/b1"} (notify)`,
			issue374Wait,
		}, m2.received()[before:], instType.String())

		s.Equal([]string{newName + "/b0", newName + "/b1"}, s.backups(inst.ID()))
		s.FileExists(s.backupFile(newName + "/b0"))
		s.NoFileExists(s.backupFile(name + "/b0"))
		s.Contains(s.instanceNames(), newName)
	}
}

// TestRenameRefusedRollsBack checks that a rename refused for a backup whose file is not found leaves the instance as
// it was.
func (s *issue374Suite) TestRenameRefusedRollsBack() {
	restore := s.clustered()
	defer restore()

	m2 := s.addMember("m2", false)

	for i, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		name := fmt.Sprintf("i%d", i)
		inst := s.create(instType, name, nil)
		s.addBackup(inst, name+"/b0", true)
		s.addBackup(inst, name+"/b1", false)

		before := len(m2.received())
		err := inst.Rename("x"+name, true)
		s.Require().Error(err, instType.String())
		s.True(api.StatusErrorCheck(err, http.StatusNotFound), err)

		s.Contains(s.instanceNames(), name)
		s.NotContains(s.instanceNames(), "x"+name)
		s.Equal([]string{name + "/b0", name + "/b1"}, s.backups(inst.ID()))
		s.FileExists(s.backupFile(name + "/b0"))
		s.NoFileExists(s.backupFile("x" + name + "/b0"))
		s.Empty(s.load(name).LocalConfig()["volatile.apply_template"])
		s.Equal([]string{"GET " + issue374BackupPath(name+"/b1") + " (notify)"}, m2.received()[before:])
	}

	// A member that could not be checked is named.
	s.addMember("m3", true)
	inst := s.create(instancetype.Container, "c1", nil)
	s.addBackup(inst, "c1/b0", false)

	err := inst.Rename("c2", false)
	s.Require().Error(err)
	s.True(api.StatusErrorCheck(err, http.StatusServiceUnavailable), err)
	s.Contains(err.Error(), "m3")
	s.Contains(s.instanceNames(), "c1")
}

// TestRenameHandsBackBack checks that a failed rename hands back the backups renamed on the members holding them, also
// when the answer of the holder was lost.
func (s *issue374Suite) TestRenameHandsBackBack() {
	restore := s.clustered()
	defer restore()

	m2 := s.addMember("m2", false)

	// A later backup is refused by a leftover archive under the new name.
	inst := s.create(instancetype.Container, "c1", nil)
	s.addBackup(inst, "c1/b0", false)
	s.addBackup(inst, "c1/b1", true)
	s.writeFile(s.backupFile("c2/b1"), "leftover")
	m2.hold(issue374BackupPath("c1/b0"))

	s.Require().Error(inst.Rename("c2", false))
	s.Equal([]string{
		"GET " + issue374BackupPath("c1/b0") + " (notify)",
		"POST " + issue374BackupPath("c1/b0") + `?project=default {"name":"c2/b0"} (notify)`,
		issue374Wait,
		"POST " + issue374BackupPath("c2/b0") + `?project=default {"name":"c1/b0"} (notify)`,
		issue374Wait,
	}, m2.received())
	s.Equal([]string{"c1/b0", "c1/b1"}, s.backups(inst.ID()))
	s.Contains(s.instanceNames(), "c1")

	// The holder renamed it but its answer was lost.
	for _, lose := range []func(m *issue374Member){
		func(m *issue374Member) { m.drop = true },
		func(m *issue374Member) { m.waitErr = http.StatusInternalServerError },
	} {
		inst := s.create(instancetype.Container, "c3", nil)
		s.addBackup(inst, "c3/b0", false)
		m2.hold(issue374BackupPath("c3/b0"))
		m2.set(lose)

		s.Require().Error(inst.Rename("c4", false))
		m2.set(func(m *issue374Member) { m.drop = false; m.waitErr = 0 })

		s.Contains(m2.received(), "POST "+issue374BackupPath("c4/b0")+`?project=default {"name":"c3/b0"} (notify)`)
		s.Equal([]string{"c3/b0"}, s.backups(inst.ID()))
		s.Contains(s.instanceNames(), "c3")
		s.Require().NoError(s.load("c3").Delete(true, true))
	}
}

// TestRenameKeepsNames checks that a backup keeping its name is not looked for on other members.
func (s *issue374Suite) TestRenameKeepsNames() {
	restore := s.clustered()
	defer restore()

	m2 := s.addMember("m2", false)

	// The copy of a pool move takes back the instance's name, and owns its backups under that name.
	inst := s.create(instancetype.Container, "c1-copy", nil)
	s.addBackup(inst, "c1/b0", false)
	s.addBackup(inst, "c1/b1", true)
	m2.hold(issue374BackupPath("c1/b0"))

	s.Require().NoError(inst.Rename("c1", false))
	s.Empty(m2.received())
	s.Equal([]string{"c1/b0", "c1/b1"}, s.backups(inst.ID()))
	s.FileExists(s.backupFile("c1/b1"))
	s.Contains(s.instanceNames(), "c1")

	// A local backup keeping its name still executes the existing rename.
	s.exec("CREATE TRIGGER issue374_same_name BEFORE UPDATE OF name ON instances_backups WHEN OLD.name = NEW.name BEGIN SELECT RAISE(ABORT, 'issue374 same-name rename'); END")
	defer s.exec("DROP TRIGGER issue374_same_name")

	for i, instType := range []instancetype.Type{instancetype.Container, instancetype.VM} {
		name := fmt.Sprintf("local%d", i)
		local := s.create(instType, name+"-copy", nil)
		s.addBackup(local, name+"/b0", true)

		err := local.Rename(name, false)
		s.Require().ErrorContains(err, "issue374 same-name rename")
		s.Contains(s.instanceNames(), name+"-copy")
		s.NotContains(s.instanceNames(), name)
		s.Equal([]string{name + "/b0"}, s.backups(local.ID()))
		s.FileExists(s.backupFile(name + "/b0"))
	}

	s.Empty(m2.received())
}

// serve runs an instance backup handler, as a cluster notification if notification, and waits for its operation.
func (s *issue374Suite) serve(handler func(d *Daemon, r *http.Request) response.Response, url string, body string, values map[string]string, notification bool) (int, string, error) {
	req := httptest.NewRequest(http.MethodPost, url, strings.NewReader(body))
	for key, value := range values {
		req.SetPathValue(key, value)
	}

	if notification {
		req.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
		req = req.WithContext(context.WithValue(req.Context(), request.CtxProtocol, "cluster"))
	}

	return s.serveRequest(handler, req)
}

// serveRequest runs a handler on the request and waits for its operation.
func (s *issue374Suite) serveRequest(handler func(d *Daemon, r *http.Request) response.Response, req *http.Request) (int, string, error) {
	resp := handler(s.d, req)

	rec := httptest.NewRecorder()
	if resp.Code() != http.StatusAccepted {
		err := resp.Render(rec)
		return rec.Code, rec.Body.String(), err
	}

	op, err := operations.OperationGetInternal(resp.String())
	s.Require().NoError(err)
	s.Require().NoError(resp.Render(rec))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return rec.Code, rec.Body.String(), op.Wait(ctx)
}

// TestBackupPostHandedOver checks that the member holding a backup's file serves a rename handed over by another
// member, and that users still cannot rename a backup to another instance.
func (s *issue374Suite) TestBackupPostHandedOver() {
	restore := s.clustered()
	defer restore()

	m2 := s.addMember("m2", false)

	// The instance, renamed from "c1", is on another member as after healing; the backup's file is here.
	inst := s.create(instancetype.Container, "c2", nil)
	var localNode int64
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.Tx().QueryRowContext(ctx, "SELECT node_id FROM instances WHERE id = ?", inst.ID()).Scan(&localNode)
	})
	s.Require().NoError(err)

	s.exec(fmt.Sprintf("UPDATE instances SET node_id = (SELECT id FROM nodes WHERE name = 'm2') WHERE id = %d", inst.ID()))
	s.addBackup(inst, "c1/b0", true)

	values := map[string]string{"name": "c1", "backupName": "b0"}
	code, _, err := s.serve(instanceBackupPost, "/1.0/instances/c1/backups/b0", `{"name":"c2/b0"}`, values, true)
	s.Require().NoError(err)
	s.Equal(http.StatusAccepted, code)
	s.Equal([]string{"c2/b0"}, s.backups(inst.ID()))
	s.FileExists(s.backupFile("c2/b0"))
	s.NoFileExists(s.backupFile("c1/b0"))

	// Its undo.
	values = map[string]string{"name": "c2", "backupName": "b0"}
	code, _, err = s.serve(instanceBackupPost, "/1.0/instances/c2/backups/b0", `{"name":"c1/b0"}`, values, true)
	s.Require().NoError(err)
	s.Equal(http.StatusAccepted, code)
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))
	s.FileExists(s.backupFile("c1/b0"))
	s.Empty(m2.received())

	// Invalid full names, a file that is not here, and the undo of a rename never made.
	values = map[string]string{"name": "c1", "backupName": "b0"}
	for _, name := range []string{"c2/", "c2/..", "c2/a/b", "-c2/b0", "", ".", ".."} {
		code, _, _ = s.serve(instanceBackupPost, "/1.0/instances/c1/backups/b0", `{"name":"`+name+`"}`, values, true)
		s.Equal(http.StatusBadRequest, code, name)
	}

	s.Require().NoError(os.Remove(s.backupFile("c1/b0")))
	code, _, _ = s.serve(instanceBackupPost, "/1.0/instances/c1/backups/b0", `{"name":"c2/b0"}`, values, true)
	s.Equal(http.StatusNotFound, code)

	values = map[string]string{"name": "c2", "backupName": "b0"}
	code, _, _ = s.serve(instanceBackupPost, "/1.0/instances/c2/backups/b0", `{"name":"c1/b0"}`, values, true)
	s.Equal(http.StatusNotFound, code)
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))

	// The undo of a rename never made leaves another instance's backup of that name alone.
	other := s.create(instancetype.Container, "o1", nil)
	s.addBackup(other, "c2/b0", true)
	s.writeFile(s.backupFile("c1/b0"), "c1/b0")
	code, _, _ = s.serve(instanceBackupPost, "/1.0/instances/c2/backups/b0", `{"name":"c1/b0"}`, values, true)
	s.Equal(http.StatusConflict, code)
	s.Equal([]string{"c2/b0"}, s.backups(other.ID()))
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))
	s.FileExists(s.backupFile("c2/b0"))
	s.Require().NoError(os.Remove(s.backupFile("c1/b0")))

	// A user's full name is refused, on the instance's own member.
	s.exec(fmt.Sprintf("UPDATE instances SET node_id = %d WHERE id = %d", localNode, inst.ID()))
	s.writeFile(s.backupFile("c1/b0"), "c1/b0")
	values = map[string]string{"name": "c2", "backupName": "b0"}
	code, _, _ = s.serve(instanceBackupPost, "/1.0/instances/c2/backups/b0", `{"name":"c3/b0"}`, values, false)
	s.Equal(http.StatusBadRequest, code)
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))

	// So is the full name of a user sending the notifier User-Agent, directly or through another member.
	for _, forwarded := range []bool{false, true} {
		req := httptest.NewRequest(http.MethodPost, "/1.0/instances/c2/backups/b0", strings.NewReader(`{"name":"c3/b0"}`))
		for key, value := range values {
			req.SetPathValue(key, value)
		}

		req.Header.Set("User-Agent", clusterRequest.UserAgentNotifier)
		if forwarded {
			req.Header.Set(request.HeaderForwardedUsername, "user")
			req = req.WithContext(context.WithValue(req.Context(), request.CtxProtocol, "cluster"))
		}

		code, _, _ = s.serveRequest(instanceBackupPost, req)
		s.Equal(http.StatusBadRequest, code)
		s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))
		s.FileExists(s.backupFile("c1/b0"))
	}
}

// dirPool creates the dir pool "dpool" with its volume directories, and returns its ID.
func (s *issue374Suite) dirPool() int64 {
	poolPath := internalUtil.VarPath("storage-pools", "dpool")
	for _, dir := range []string{"containers", "containers-snapshots"} {
		s.Require().NoError(os.MkdirAll(filepath.Join(poolPath, dir), 0o711))
	}

	id, err := dbStoragePoolCreateAndUpdateCache(context.Background(), s.d.State(), "dpool", "", "dir", map[string]string{"source": poolPath})
	s.Require().NoError(err)

	return id
}

// dirInstance creates a stopped container on the dir pool with its volume, a log file and, if withSnapshot, the
// snapshot "snap0".
func (s *issue374Suite) dirInstance(poolID int64, name string, withSnapshot bool) instance.Instance {
	root := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "dpool"}}
	s.create(instancetype.Container, name, root)

	volPath := internalUtil.VarPath("storage-pools", "dpool", "containers", name)
	s.Require().NoError(os.MkdirAll(volPath, 0o711))
	s.Require().NoError(os.Symlink(volPath, internalUtil.VarPath("containers", name)))

	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePoolVolume(ctx, api.ProjectDefaultName, name, "", db.StoragePoolVolumeTypeContainer, poolID, map[string]string{}, db.StoragePoolVolumeContentTypeFS, time.Now())
		if err != nil || !withSnapshot {
			return err
		}

		_, err = tx.CreateStorageVolumeSnapshot(ctx, api.ProjectDefaultName, name+"/snap0", "", db.StoragePoolVolumeTypeContainer, poolID, map[string]string{}, time.Now(), time.Time{})

		return err
	})
	s.Require().NoError(err)

	if withSnapshot {
		snap, op, _, err := instance.CreateInternal(s.d.State(), db.InstanceArgs{Type: instancetype.Container, Name: name + "/snap0", Snapshot: true, Devices: root}, nil, true, true, false)
		s.Require().NoError(err)
		op.Done(nil)
		s.Require().True(snap.IsSnapshot())

		snapDir := internalUtil.VarPath("storage-pools", "dpool", "containers-snapshots", name)
		s.Require().NoError(os.MkdirAll(filepath.Join(snapDir, "snap0"), 0o711))
		s.Require().NoError(os.Symlink(snapDir, internalUtil.VarPath("containers-snapshots", name)))
	}

	s.writeFile(filepath.Join(internalUtil.LogPath(name), "lxc.log"), "log of "+name)
	s.writeFile(filepath.Join(internalUtil.RunPath(name), "saved"), "run of "+name)

	return s.load(name)
}

// volumeNames returns the names of the volume records and of the volume snapshot records.
func (s *issue374Suite) volumeNames(poolID int64) []string {
	names := []string{}
	err := s.d.State().DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		rows, err := tx.Tx().QueryContext(ctx, `
SELECT storage_volumes.name FROM storage_volumes WHERE storage_pool_id = ?
UNION ALL
SELECT storage_volumes.name || '/' || storage_volumes_snapshots.name FROM storage_volumes_snapshots
  JOIN storage_volumes ON storage_volumes.id = storage_volumes_snapshots.storage_volume_id
  WHERE storage_volumes.storage_pool_id = ?
ORDER BY 1`, poolID, poolID)
		if err != nil {
			return err
		}

		defer func() { _ = rows.Close() }()

		result := []string{}
		for rows.Next() {
			var name string
			err = rows.Scan(&name)
			if err != nil {
				return err
			}

			result = append(result, name)
		}

		names = result

		return rows.Err()
	})
	s.Require().NoError(err)

	return names
}

// onRealStorage runs f with the storage pools loaded as real ones.
func (s *issue374Suite) onRealStorage(f func() error) error {
	s.d.os.MockMode = false
	defer func() { s.d.os.MockMode = true }()

	return f()
}

// requireOnStorage checks the instance's storage, records and log under the name, and nothing under the other name.
func (s *issue374Suite) requireOnStorage(poolID int64, name string, other string, withSnapshot bool) {
	wantVolumes := []string{name}
	if withSnapshot {
		wantVolumes = append(wantVolumes, name+"/snap0")
	}

	s.Equal(wantVolumes, s.volumeNames(poolID))
	s.Contains(s.instanceNames(), name)
	s.NotContains(s.instanceNames(), other)
	s.DirExists(internalUtil.VarPath("storage-pools", "dpool", "containers", name))
	s.NoDirExists(internalUtil.VarPath("storage-pools", "dpool", "containers", other))
	_, err := os.Stat(internalUtil.VarPath("containers", name))
	s.NoError(err)
	s.NoFileExists(internalUtil.VarPath("containers", other))
	s.FileExists(filepath.Join(internalUtil.LogPath(name), "lxc.log"))
	s.NoDirExists(internalUtil.LogPath(other))
	s.FileExists(filepath.Join(internalUtil.RunPath(name), "saved"))
	s.NoDirExists(internalUtil.RunPath(other))
	if withSnapshot {
		s.DirExists(internalUtil.VarPath("storage-pools", "dpool", "containers-snapshots", name, "snap0"))
		s.DirExists(internalUtil.VarPath("containers-snapshots", name, "snap0"))
	}
}

// TestRenameRollsBackStorage checks that a failed rename puts the storage, the records and the log back under the old
// name, the snapshots included.
func (s *issue374Suite) TestRenameRollsBackStorage() {
	poolID := s.dirPool()

	// A backup refused by a leftover archive under the new name, with the rename template trigger set.
	inst := s.dirInstance(poolID, "c1", true)
	s.addBackup(inst, "c1/b0", true)
	s.writeFile(s.backupFile("c2/b0"), "leftover")

	s.Require().Error(s.onRealStorage(func() error { return inst.Rename("c2", true) }))
	s.requireOnStorage(poolID, "c1", "c2", true)
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))
	s.FileExists(s.backupFile("c1/b0"))
	s.Empty(s.load("c1").LocalConfig()["volatile.apply_template"])

	// The last step fails, after the cloud-init instance ID was reset.
	s.Require().NoError(os.Remove(s.backupFile("c2/b0")))
	s.Require().NoError(s.load("c1").VolatileSet(map[string]string{"volatile.cloud-init.instance-id": "id-1"}))
	s.writeFile(internalUtil.VarPath("storage-pools", "dpool", "containers", "c1", "backup.yaml", "blocker"), "")

	err := s.onRealStorage(func() error { return s.load("c1").Rename("c2", true) })
	s.Require().ErrorContains(err, "backup.yaml")
	s.requireOnStorage(poolID, "c1", "c2", true)
	s.Equal([]string{"c1/b0"}, s.backups(inst.ID()))
	s.Equal("id-1", s.load("c1").LocalConfig()["volatile.cloud-init.instance-id"])
	s.Empty(s.load("c1").LocalConfig()["volatile.apply_template"])

	// The rename succeeds once the step can be done, and keeps the log in place of an earlier instance's.
	s.Require().NoError(os.RemoveAll(internalUtil.VarPath("storage-pools", "dpool", "containers", "c1", "backup.yaml")))
	s.writeFile(filepath.Join(internalUtil.LogPath("c2"), "stale"), "log of an earlier c2")
	s.Require().NoError(s.onRealStorage(func() error { return s.load("c1").Rename("c2", false) }))
	s.requireOnStorage(poolID, "c2", "c1", true)
	s.NoFileExists(filepath.Join(internalUtil.LogPath("c2"), "stale"))
	s.Equal([]string{"c2/b0"}, s.backups(inst.ID()))
	s.Equal("log of c1", func() string {
		content, err := os.ReadFile(filepath.Join(internalUtil.LogPath("c2"), "lxc.log"))
		s.Require().NoError(err)

		return string(content)
	}())
}

// TestRenameRollsBackRecordFailures checks that a failed instance or snapshot record rename puts the storage back.
func (s *issue374Suite) TestRenameRollsBackRecordFailures() {
	poolID := s.dirPool()

	// The instance record (an instance without snapshots).
	inst := s.dirInstance(poolID, "c1", false)
	s.exec("CREATE TRIGGER issue374_instance BEFORE UPDATE OF name ON instances WHEN NEW.name = 'c2' BEGIN SELECT RAISE(ABORT, 'issue374 marker'); END")

	err := s.onRealStorage(func() error { return inst.Rename("c2", false) })
	s.Require().ErrorContains(err, "issue374 marker")
	s.requireOnStorage(poolID, "c1", "c2", false)

	// A snapshot record.
	s.exec("DROP TRIGGER issue374_instance")
	s.Require().NoError(s.onRealStorage(func() error { return s.load("c1").Delete(true, true) }))

	s.dirInstance(poolID, "c3", true)
	s.exec("CREATE TRIGGER issue374_snapshot BEFORE UPDATE OF name ON instances_snapshots WHEN NEW.name = 'snap1' BEGIN SELECT RAISE(ABORT, 'issue374 marker'); END")

	err = s.onRealStorage(func() error { return s.load("c3/snap0").Rename("c3/snap1", false) })
	s.Require().ErrorContains(err, "issue374 marker")

	// Snapshot names must not turn the path moves into removal of a parent's files.
	s.exec("DROP TRIGGER issue374_snapshot")
	logPath := filepath.Join(internalUtil.LogPath("c3"), "lxc.log")
	runPath := filepath.Join(internalUtil.RunPath("c3"), "lxc.log")
	s.writeFile(runPath, "run of c3")
	from := "c3/snap0"

	for _, to := range []string{"c3/lxc.log", "c3/snap0"} {
		err = s.onRealStorage(func() error { return s.load(from).Rename(to, false) })
		s.Require().NoError(err)

		for path, want := range map[string]string{logPath: "log of c3", runPath: "run of c3"} {
			content, err := os.ReadFile(path)
			s.Require().NoError(err)
			s.Equal(want, string(content), path)
		}

		from = to
	}

	s.Equal([]string{"c3", "c3/snap0"}, s.volumeNames(poolID))
	s.DirExists(internalUtil.VarPath("storage-pools", "dpool", "containers-snapshots", "c3", "snap0"))
	s.NoDirExists(internalUtil.VarPath("storage-pools", "dpool", "containers-snapshots", "c3", "snap1"))
}
