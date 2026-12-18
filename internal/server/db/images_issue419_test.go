//go:build linux && cgo && !agent

package db

import (
	"context"
	"fmt"
	"time"
)

// Test_ImageSourceProtocolIssue419 checks that "lxd" is stored and looked up as the Incus protocol.
func (s *dbTestSuite) Test_ImageSourceProtocolIssue419() {
	rows := []struct {
		write  string
		lookup string
		code   int
	}{
		{write: "incus", lookup: "lxd", code: 0},
		{write: "lxd", lookup: "incus", code: 0},
		{write: "lxd", lookup: "lxd", code: 0},
		{write: "incus", lookup: "incus", code: 0},
		{write: "direct", lookup: "direct", code: 1},
		{write: "simplestreams", lookup: "simplestreams", code: 2},
		{write: "oci", lookup: "oci", code: 3},
	}

	project := "default"
	for i, row := range rows {
		server := fmt.Sprintf("issue419-%d.remote", i)
		var createErr error
		var lookupErr error
		fingerprint := ""
		code := -1

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := s.db.Transaction(ctx, func(ctx context.Context, tx *ClusterTx) error {
			createErr = tx.CreateImageSource(ctx, 1, server, row.write, "", "issue419")
			if createErr != nil {
				return nil
			}

			fingerprint, lookupErr = tx.GetCachedImageSourceFingerprint(ctx, project, server, row.lookup, "issue419", "", 0)

			return tx.Tx().QueryRowContext(ctx, "SELECT protocol FROM images_source WHERE server=?", server).Scan(&code)
		})
		cancel()

		s.NoError(err, "row %d", i)
		s.NoError(createErr, "row %d: write %q", i, row.write)
		s.NoError(lookupErr, "row %d: lookup %q", i, row.lookup)
		s.Equal("fingerprint", fingerprint, "row %d", i)
		s.Equal(row.code, code, "row %d", i)
	}

	// An unknown protocol is still refused by both functions.
	var createErr error
	var lookupErr error
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := s.db.Transaction(ctx, func(ctx context.Context, tx *ClusterTx) error {
		createErr = tx.CreateImageSource(ctx, 1, "issue419-unknown.remote", "bogus", "", "issue419")
		_, lookupErr = tx.GetCachedImageSourceFingerprint(ctx, project, "issue419-unknown.remote", "bogus", "issue419", "", 0)

		return nil
	})
	s.NoError(err)
	s.EqualError(createErr, "Invalid protocol: bogus")
	s.EqualError(lookupErr, "Invalid protocol: bogus")
}
