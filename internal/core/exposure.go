package core

// Read-only state-directory seams for the operator's secrets-exposure
// check (`recall secrets check-exposure`). cmd/ and the check never
// import internal/store; these wrappers are their way to the database.
// Nothing here creates, migrates or writes a database.

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// The log tables the exposure check searches, in its report order.
const (
	LogTableQueryLog      = store.TableQueryLog
	LogTableQueryResults  = store.TableQueryResults
	LogTableInvocationLog = store.TableInvocationLog
)

// LogTables returns the three log tables in report order.
func LogTables() []string {
	return []string{LogTableQueryLog, LogTableQueryResults, LogTableInvocationLog}
}

// Errors ScanLogTableStateDir returns, matched with errors.Is.
var (
	// ErrNoDatabase: the state directory holds no database file.
	ErrNoDatabase = store.ErrNoDatabase

	// ErrTableMissing: the database has no such table.
	ErrTableMissing = store.ErrTableMissing
)

// ScanLogTableStateDir calls fn with the bytes of every non-NULL cell
// of table (one of LogTables) in the database of stateDir, opened
// read-only and never migrated or created (store.ScanLogTable).
func ScanLogTableStateDir(ctx context.Context, stateDir, table string, fn func(cell []byte)) error {
	return store.ScanLogTable(ctx, stateDir, table, fn)
}

// ResolveDeploymentStateDirReadOnly resolves the deployment as
// ResolveDeploymentStateDir does, with the same result, but never
// writes: when connectors.yaml declares an instance and the latch is not
// yet set, it does not open the store to set it. The deployment is a
// connector deployment either way (resolvedDeployment), so status
// output is the same as `recall status` would print.
func ResolveDeploymentStateDirReadOnly(ctx context.Context, stateDir string) (Deployment, error) {
	cfg, err := LoadDeploymentConfig(ctx, stateDir)
	if err != nil {
		var cerr *config.ConnectorsConfigError
		if errors.As(err, &cerr) {
			return Deployment{Kind: DeploymentConfigError, ConfigError: cerr}, nil
		}
		return Deployment{}, err
	}
	latch, err := store.ReadEnforcementLatch(ctx, stateDir)
	if err != nil {
		return Deployment{}, fmt.Errorf("core.ResolveDeploymentStateDirReadOnly: %w", err)
	}
	return resolvedDeployment(cfg, latch), nil
}
