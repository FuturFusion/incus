package main

import (
	"os"
	"path/filepath"
)

// TestIssue638SnapshotWithoutVolume checks that a refresh on one server copies again a target snapshot whose records
// exist but whose volume never arrived, as a refresh that stopped during the copy leaves it.
func (s *refreshIntegritySuite) TestIssue638SnapshotWithoutVolume() {
	source, target, _ := s.prepare(false, true)
	restore := s.realStorage()
	defer restore()

	s.Require().NoError(s.refresh(source, target, false))
	s.rootSnapshot("v2/s1", true)

	// The volume of v2/s1 is gone, its records stay.
	s.Require().NoError(os.RemoveAll(filepath.Dir(filepath.Dir(refreshIntegrityRoot("rpool", "v2/s1")))))

	s.Require().NoError(s.refresh(source, target, false))
	s.rootSnapshot("v2/s1", true)
	s.data(refreshIntegrityRoot("rpool", "v2/s1"), []byte("snapshot src/s1"))
	s.data(refreshIntegrityCustomPath("dstvol/s1"), []byte{'T'})
	s.data(refreshIntegrityRoot("rpool", "v2"), []byte("root src"))
}
