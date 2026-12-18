package instance

import (
	"errors"
)

// ErrNotImplemented is the "Not implemented" error.
var ErrNotImplemented = errors.New("Not implemented")

// ErrMigrationTargetExecutionCommitted marks a migration failure after the target may have run the instance.
var ErrMigrationTargetExecutionCommitted = errors.New("The instance may already have run on the migration target, so migration rollback was skipped and manual reconciliation is required")
