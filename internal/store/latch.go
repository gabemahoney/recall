package store

// The enforcement latch (SR-13.2, migration 009).
//
// The latch records that a recall process has seen a configured
// connector instance. Once set, the state directory is a connector
// deployment for good (SR-13.1): removing connectors.yaml never returns
// it to open mode. The store offers exactly three operations: an
// idempotent set, a read over an open handle, and a read-only read by
// state directory that runs no migration and creates nothing. There is
// deliberately no clear or unset anywhere.

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// latchSchemaVersion is the user_version at which the enforcement_latch
// table exists (009). A database below it has never had the latch set.
const latchSchemaVersion = 9

// EnforcementLatch is the latch's state.
type EnforcementLatch struct {
	// Set reports whether the latch is set.
	Set bool

	// SetAt is when the latch was first set, UTC, to the second. Zero
	// when Set is false.
	SetAt time.Time
}

// SetEnforcementLatch sets the latch if it is not set yet, stamping the
// store clock's current time (SetClock) as the first-set time, and
// returns the latch's state afterwards. Setting it again is a no-op: the
// first-set time never changes. Safe under concurrent setters (another
// process setting it first just makes this call a no-op).
//
// It reads first and writes only when the latch is unset, so the common
// case (already set) takes no write lock and cannot wait on a writer
// such as serve. Two setters that both read unset each run the
// idempotent insert; the first one's set_at stands.
func (s *Store) SetEnforcementLatch(ctx context.Context) (EnforcementLatch, error) {
	latch, err := readEnforcementLatch(ctx, s.db)
	if err != nil {
		return EnforcementLatch{}, fmt.Errorf("store.SetEnforcementLatch: %w", err)
	}
	if latch.Set {
		return latch, nil
	}
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO enforcement_latch (id, set_at) VALUES (1, ?) ON CONFLICT(id) DO NOTHING`,
		s.now().Unix()); err != nil {
		return EnforcementLatch{}, fmt.Errorf("store.SetEnforcementLatch: %w", err)
	}
	latch, err = readEnforcementLatch(ctx, s.db)
	if err != nil {
		return EnforcementLatch{}, fmt.Errorf("store.SetEnforcementLatch: %w", err)
	}
	return latch, nil
}

// EnforcementLatch reads the latch over the open store.
func (s *Store) EnforcementLatch(ctx context.Context) (EnforcementLatch, error) {
	latch, err := readEnforcementLatch(ctx, s.db)
	if err != nil {
		return EnforcementLatch{}, fmt.Errorf("store.EnforcementLatch: %w", err)
	}
	return latch, nil
}

// ReadEnforcementLatch reads the latch of the database in stateDir
// read-only (withReadOnlyDB): it runs no migration and never creates the
// database. A missing database file, or one whose schema predates the
// latch (user_version below 9), reads as unset with no error. Any other
// failure to open or read is an error.
func ReadEnforcementLatch(ctx context.Context, stateDir string) (EnforcementLatch, error) {
	var latch EnforcementLatch
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < latchSchemaVersion {
			return nil
		}
		var err error
		latch, err = readEnforcementLatch(ctx, db)
		return err
	})
	if err != nil {
		return EnforcementLatch{}, fmt.Errorf("store.ReadEnforcementLatch: %w", err)
	}
	return latch, nil
}

// readEnforcementLatch reads the latch table. Any row means set, and the
// earliest set_at is the first-set time: the one-row rule is the
// application's (009's header), so the read does not depend on it.
func readEnforcementLatch(ctx context.Context, db *sql.DB) (EnforcementLatch, error) {
	var setAt sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT MIN(set_at) FROM enforcement_latch`).Scan(&setAt); err != nil {
		return EnforcementLatch{}, fmt.Errorf("read enforcement latch: %w", err)
	}
	if !setAt.Valid {
		return EnforcementLatch{}, nil
	}
	return EnforcementLatch{Set: true, SetAt: time.Unix(setAt.Int64, 0).UTC()}, nil
}
