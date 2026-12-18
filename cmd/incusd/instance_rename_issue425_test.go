package main

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"

	"github.com/lxc/incus/v7/internal/server/backup"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	internalUtil "github.com/lxc/incus/v7/internal/util"
)

// TestIssue425RecordFailureKeepsSnapshots checks that failed record renames preserve snapshots and their paths.
func (s *issue374Suite) TestIssue425RecordFailureKeepsSnapshots() {
	poolID := s.dirPool()
	s.dirInstance(poolID, "c1", true)

	triggers := []string{
		"CREATE TRIGGER issue425_record BEFORE UPDATE OF name ON instances WHEN NEW.name = 'c2' BEGIN SELECT RAISE(ABORT, 'issue425 marker'); END",
		"CREATE TRIGGER issue425_record BEFORE UPDATE OF name ON instances_snapshots WHEN NEW.name = OLD.name BEGIN SELECT RAISE(ABORT, 'issue425 marker'); END",
	}

	for _, trigger := range triggers {
		s.exec(trigger)
		err := s.onRealStorage(func() error { return s.load("c1").Rename("c2", false) })
		s.Require().ErrorContains(err, "issue425 marker")
		s.exec("DROP TRIGGER issue425_record")

		s.requireOnStorage(poolID, "c1", "c2", true)
		for _, dir := range []string{"containers", "containers-snapshots"} {
			_, err = os.Lstat(internalUtil.VarPath(dir, "c2"))
			s.ErrorIs(err, os.ErrNotExist)
		}

		s.load("c1/snap0")
	}

	s.Require().NoError(s.onRealStorage(func() error { return s.load("c1").Rename("c2", false) }))
	s.requireOnStorage(poolID, "c2", "c1", true)
	s.load("c2/snap0")
}

// TestIssue425LookupErrorRefusesRename checks that a failed name lookup prevents the rename.
func (s *issue374Suite) TestIssue425LookupErrorRefusesRename() {
	poolID := s.dirPool()
	s.dirInstance(poolID, "c1", false)
	s.dirInstance(poolID, "c2", false)

	const instanceIDSQL = `SELECT instances.id FROM instances
  JOIN projects ON instances.project_id = projects.id
  WHERE projects.name = ? AND instances.name = ?`

	stmts := maps.Clone(dbCluster.PreparedStmts)
	matches := 0
	for code := range stmts {
		query, err := dbCluster.StmtString(code)
		s.Require().NoError(err)
		if strings.TrimSpace(query) == instanceIDSQL {
			delete(stmts, code)
			matches++
		}
	}

	s.Require().Equal(1, matches)

	newRequest := func(name string) *http.Request {
		body := `{"name":"` + name + `"}`
		req := httptest.NewRequest(http.MethodPost, "/1.0/instances/c1", strings.NewReader(body))
		req.SetPathValue("name", "c1")
		return req
	}

	req := newRequest("c2")
	req = req.WithContext(dbCluster.WithPreparedStmts(req.Context(), stmts))
	resp := instancePost(s.d, req)
	s.Require().Equal(http.StatusInternalServerError, resp.Code(), resp.String())
	s.Contains(resp.String(), `Failed checking whether name "c2" is in use`)
	s.Contains(resp.String(), "No prepared statement registered with code")
	s.Equal([]string{"c1", "c2"}, s.instanceNames())
	s.Equal([]string{"c1", "c2"}, s.volumeNames(poolID))

	resp = instancePost(s.d, newRequest("c2"))
	s.Equal(http.StatusConflict, resp.Code(), resp.String())

	err := s.onRealStorage(func() error {
		code, body, err := s.serveRequest(instancePost, newRequest("c3"))
		s.Equal(http.StatusAccepted, code, body)
		return err
	})
	s.Require().NoError(err)
	s.Equal([]string{"c2", "c3"}, s.instanceNames())
	s.Equal([]string{"c2", "c3"}, s.volumeNames(poolID))
}

// TestIssue426SnapshotRenameUpdatesParent checks parent backup refresh and its failure reporting.
func (s *issue374Suite) TestIssue426SnapshotRenameUpdatesParent() {
	poolID := s.dirPool()
	parent := s.dirInstance(poolID, "c1", true)
	backupPath := filepath.Join(parent.Path(), "backup.yaml")
	s.Require().NoError(s.onRealStorage(parent.UpdateBackupFile))

	assertBackup := func(name string) {
		config, err := backup.ParseConfigYamlFile(backupPath)
		s.Require().NoError(err)
		s.Require().Len(config.Snapshots, 1)
		s.Equal(name, config.Snapshots[0].Name)
		s.Require().Len(config.VolumeSnapshots, 1)
		s.Equal(name, config.VolumeSnapshots[0].Name)
	}

	rename := func(oldName string, newName string) error {
		url := "/1.0/instances/c1/snapshots/" + oldName
		body := `{"name":"` + newName + `"}`
		req := httptest.NewRequest(http.MethodPost, url, strings.NewReader(body))
		req.SetPathValue("name", "c1")
		req.SetPathValue("snapshotName", oldName)

		return s.onRealStorage(func() error {
			code, body, err := s.serveRequest(instanceSnapshotHandler, req)
			s.Equal(http.StatusAccepted, code, body)
			return err
		})
	}

	assertBackup("snap0")
	s.Require().NoError(rename("snap0", "snap1"))
	assertBackup("snap1")

	before, err := os.ReadFile(backupPath)
	s.Require().NoError(err)
	s.exec("CREATE TRIGGER issue426_snapshot BEFORE UPDATE OF name ON instances_snapshots WHEN NEW.name = 'snap2' BEGIN SELECT RAISE(ABORT, 'issue426 marker'); END")
	err = rename("snap1", "snap2")
	s.Require().ErrorContains(err, "issue426 marker")
	s.exec("DROP TRIGGER issue426_snapshot")

	after, err := os.ReadFile(backupPath)
	s.Require().NoError(err)
	s.Equal(before, after)
	s.Equal([]string{"c1", "c1/snap1"}, s.volumeNames(poolID))
	s.load("c1/snap1")

	s.Require().NoError(os.Remove(backupPath))
	blocker := filepath.Join(backupPath, "blocker")
	s.writeFile(blocker, "keep")

	err = rename("snap1", "snap3")
	s.Require().ErrorContains(err, `Snapshot renamed to "c1/snap3", but failed updating parent backup file:`)
	s.Equal([]string{"c1", "c1/snap3"}, s.volumeNames(poolID))
	snapshots, err := parent.Snapshots()
	s.Require().NoError(err)
	s.Require().Len(snapshots, 1)
	s.Equal("c1/snap3", snapshots[0].Name())

	snapshotDir := internalUtil.VarPath("storage-pools", "dpool", "containers-snapshots", "c1")
	s.DirExists(filepath.Join(snapshotDir, "snap3"))
	s.NoDirExists(filepath.Join(snapshotDir, "snap1"))
	s.NoDirExists(filepath.Join(snapshotDir, "snap2"))
	s.FileExists(blocker)
}
