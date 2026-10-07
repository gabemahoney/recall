package store

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
)

// migrationsFS holds the ordered SQL migration files. Each file's name
// starts with a zero-padded version number followed by an underscore and
// a slug (e.g. "001_initial.sql"). The version integer is authoritative;
// the slug exists purely for human readability.
//
//go:embed migrations/*.sql
var migrationsFS embed.FS

// Migrate advances the database schema to the latest embedded migration
// version. Version tracking uses SQLite's built-in `user_version` pragma
// rather than a bespoke schema_migrations table — SR-1.1 only requires
// versioned migrations, and `user_version` is atomic with the surrounding
// transaction, keeping the schema-plus-version step naturally idempotent.
//
// This function is safe to call on every Open. If the DB is already at
// the latest version, it is a cheap read.
func Migrate(ctx context.Context, db *sql.DB) error {
	migrations, err := loadMigrations()
	if err != nil {
		return err
	}

	current, err := currentUserVersion(ctx, db)
	if err != nil {
		return err
	}

	for _, m := range migrations {
		if m.version <= current {
			continue
		}
		if err := applyMigration(ctx, db, m); err != nil {
			return fmt.Errorf("apply migration %03d (%s): %w", m.version, m.name, err)
		}
	}
	return nil
}

type migration struct {
	version int
	name    string
	sql     string
}

func loadMigrations() ([]migration, error) {
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations: %w", err)
	}
	out := make([]migration, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		v, err := parseVersion(e.Name())
		if err != nil {
			return nil, err
		}
		body, err := fs.ReadFile(migrationsFS, "migrations/"+e.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", e.Name(), err)
		}
		out = append(out, migration{version: v, name: e.Name(), sql: string(body)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	return out, nil
}

// parseVersion extracts the integer prefix of a migration filename such
// as "001_initial.sql". The version must be strictly numeric.
func parseVersion(name string) (int, error) {
	i := strings.IndexAny(name, "_.")
	if i <= 0 {
		return 0, fmt.Errorf("migration %q missing version prefix", name)
	}
	v, err := strconv.Atoi(name[:i])
	if err != nil {
		return 0, fmt.Errorf("migration %q: parse version: %w", name, err)
	}
	if v <= 0 {
		return 0, fmt.Errorf("migration %q: version must be positive", name)
	}
	return v, nil
}

func currentUserVersion(ctx context.Context, db *sql.DB) (int, error) {
	var v int
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&v); err != nil {
		return 0, fmt.Errorf("read user_version: %w", err)
	}
	return v, nil
}

// applyMigration runs a migration's SQL body inside a transaction and
// bumps user_version in the same transaction so a mid-migration crash
// cannot leave the DB half-migrated.
//
// Another process opening the database at the same time may have
// applied the migration since Migrate read the version, so the version
// is read again inside the transaction and the migration skipped when
// it is already applied. Store's transactions begin IMMEDIATE (Open's
// _txlock), so that read is made under the write lock and is current.
//
// user_version is set with a literal integer because SQLite refuses
// parameter substitution inside PRAGMA statements.
func applyMigration(ctx context.Context, db *sql.DB, m migration) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var current int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&current); err != nil {
		return fmt.Errorf("read user_version: %w", err)
	}
	if current >= m.version {
		return nil
	}
	if _, err := tx.ExecContext(ctx, m.sql); err != nil {
		return fmt.Errorf("exec sql: %w", err)
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", m.version)); err != nil {
		return fmt.Errorf("set user_version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}
