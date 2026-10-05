package core

// The instance-data seam (SR-1.1, SR-3.1, SR-3.4): the bindings and
// serve learn which connector instances hold data through core, so
// cmd/recall never imports internal/store (binding purity).

import (
	"context"

	"github.com/gabemahoney/recall/internal/store"
)

// InstanceDataStateDir returns, sorted, the names of the connector
// instances for which the database of stateDir holds instance data
// (any connector item, poster or membership). It is the set the
// connectors.yaml name-permanence check takes
// (config.LoadConnectorsConfig).
//
// The database is opened read-only, never migrated and never created,
// so a caller can decide before writing anything. A missing database,
// or one older than the connector tables, gives an empty set. Legacy
// items never count. See store.InstanceDataNames.
func InstanceDataStateDir(ctx context.Context, stateDir string) ([]string, error) {
	return store.InstanceDataNames(ctx, stateDir)
}
