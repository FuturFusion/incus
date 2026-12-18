package main

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/version"
)

// issue58PatchTestSuite runs the block format check patch on the mock daemon.
type issue58PatchTestSuite struct {
	daemonTestSuite
}

// TestIssue58PatchTestSuite runs the block format check patch tests.
func TestIssue58PatchTestSuite(t *testing.T) {
	suite.Run(t, &issue58PatchTestSuite{})
}

// TestBlockFormatCheckPatchWaitsForEveryMember checks that the block format check patch is retried at the next start while a cluster member doesn't support the check yet, and recorded as applied once every member does.
func (s *issue58PatchTestSuite) TestBlockFormatCheckPatchWaitsForEveryMember() {
	const patchName = "fincus_storage_lvmcluster_block_format_check"

	required := slices.Index(version.APIExtensions, "fincus_storage_block_format_check") + 1
	s.Require().Positive(required)

	// A fresh database records every patch as applied without running it, so forget this one.
	_, err := s.d.db.Node.Exec("DELETE FROM patches WHERE name = ?", patchName)
	s.Require().NoError(err)

	appliedBefore, err := s.d.db.Node.GetAppliedPatches()
	s.Require().NoError(err)
	s.Require().NotContains(appliedBefore, patchName)

	// Another member still runs a version without the block format check.
	var memberID int64
	err = s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		memberID, err = tx.CreateNode("issue58-member", "192.0.2.58:8443")
		if err != nil {
			return err
		}

		return tx.SetNodeVersion(memberID, [2]int{dbCluster.SchemaVersion, required - 1})
	})
	s.Require().NoError(err)

	s.Require().NoError(patchesApply(s.d, patchPostDaemonStorage))

	applied, err := s.d.db.Node.GetAppliedPatches()
	s.Require().NoError(err)
	s.Require().ElementsMatch(appliedBefore, applied)

	// Once that member supports it too, the next start applies the patch.
	err = s.d.db.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		return tx.SetNodeVersion(memberID, [2]int{dbCluster.SchemaVersion, required})
	})
	s.Require().NoError(err)

	s.Require().NoError(patchesApply(s.d, patchPostDaemonStorage))

	applied, err = s.d.db.Node.GetAppliedPatches()
	s.Require().NoError(err)
	s.Require().ElementsMatch(append(appliedBefore, patchName), applied)
}
