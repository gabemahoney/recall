package store

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/gabemahoney/recall/internal/config"
)

// ErrReadOnly is the privacy-safe reason for a dropped read-only log write.
var ErrReadOnly = errors.New("state directory is read-only")

// ReadOnlyStateDirError explains a prerequisite for a one-shot CLI read.
type ReadOnlyStateDirError struct {
	StateDir string
	Reason   string
	Err      error
}

func (e *ReadOnlyStateDirError) Error() string {
	return fmt.Sprintf("read-only state directory %q: %s", e.StateDir, e.Reason)
}

func (e *ReadOnlyStateDirError) Unwrap() error { return e.Err }

// OpenExistingReadOnly is the strict CLI fallback. Unlike OpenReadOnly's
// inspection contract, companions must already exist and the schema must be
// current: this path must never initialize, migrate or rebuild WAL state.
func OpenExistingReadOnly(ctx context.Context, stateDir string) (*Store, error) {
	refuse := func(reason string, err error) (*Store, error) {
		return nil, &ReadOnlyStateDirError{StateDir: stateDir, Reason: reason, Err: err}
	}
	info, err := os.Stat(stateDir)
	if errors.Is(err, os.ErrNotExist) {
		return refuse("directory does not exist; initialize it with write access first", err)
	}
	if err != nil {
		return refuse(fmt.Sprintf("cannot read existing directory: %v", err), err)
	}
	if !info.IsDir() {
		return refuse("path is not a directory", nil)
	}
	dbPath := config.DBPath(stateDir)
	info, err = os.Stat(dbPath)
	if errors.Is(err, os.ErrNotExist) {
		return refuse("recall.db does not exist; initialize it with write access first", err)
	}
	if err != nil {
		return refuse(fmt.Sprintf("cannot read existing database: %v", err), err)
	}
	if !info.Mode().IsRegular() {
		return refuse("recall.db is not a regular file", nil)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if err := readableRegularFile(dbPath + suffix); err != nil {
			return refuse("recall.db-wal and recall.db-shm must already exist and be readable; run recall serve with write access first", err)
		}
	}
	s, err := OpenReadOnly(stateDir)
	if err != nil {
		return refuse(fmt.Sprintf("cannot read existing database: %v", err), err)
	}
	version, err := currentUserVersion(ctx, s.db)
	if err != nil {
		_ = s.Close()
		return refuse(fmt.Sprintf("cannot read existing database: %v", err), err)
	}
	migrations, err := loadMigrations()
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	required := migrations[len(migrations)-1].version
	if version != required {
		_ = s.Close()
		return refuse(fmt.Sprintf("database schema %d requires migration to %d; run recall with write access first", version, required), nil)
	}
	return s, nil
}

func readableRegularFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	info, statErr := f.Stat()
	closeErr := f.Close()
	if statErr != nil {
		return statErr
	}
	if closeErr != nil {
		return closeErr
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%q is not a regular file", path)
	}
	return nil
}
