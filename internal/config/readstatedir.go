package config

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// ResolveReadStateDir preserves ResolveStateDir's initialization behavior when
// writable. Permission failures instead select an existing-state read-only
// path, which core validates before opening SQLite. Opening an existing DB for
// writing also detects a read-only database inside a writable directory.
func ResolveReadStateDir(flagVal string) (dir string, readOnly bool, err error) {
	dir, err = ResolveStateDir(flagVal)
	if err != nil {
		if !stateWriteDenied(err) {
			return "", false, err
		}
		dir, err = StateDirPath(flagVal)
		return dir, true, err
	}
	f, err := os.OpenFile(DBPath(dir), os.O_RDWR, 0)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return dir, false, nil
	case stateWriteDenied(err):
		return dir, true, nil
	case err != nil:
		return "", false, fmt.Errorf("state directory %q: open existing database for writing: %w", dir, err)
	}
	if err := f.Close(); err != nil {
		return "", false, fmt.Errorf("state directory %q: close database write probe: %w", dir, err)
	}
	return dir, false, nil
}

func stateWriteDenied(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EROFS)
}
