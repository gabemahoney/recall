package testkit

// Read-only state fixtures retain a real writer and committed WAL frames.
// Consumers may seed their own deployment through Load before freezing it.

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
)

// ReadOnlyWALScope isolates the three ordered items added by PrepareReadOnlyWAL.
const ReadOnlyWALScope = "readonly-wal-fixture"

// ReadOnlyStateOptions selects which filesystem boundary denies writes.
type ReadOnlyStateOptions struct {
	WritableDirectory bool // Keep directories writable; database files still deny writes.
}

// SkipIfRoot skips chmod-based cases where root would bypass write denial.
func SkipIfRoot(tb testing.TB) {
	tb.Helper()
	if os.Geteuid() == 0 {
		tb.Skip("running as root, which writes a file without write permission")
	}
}

// DenyStateWrites denies writes to a test-owned tree, or only its files when
// WritableDirectory is set. Cleanup restores modes; probes verify permissions.
func DenyStateWrites(tb testing.TB, dir string, opts ...ReadOnlyStateOptions) {
	tb.Helper()
	SkipIfRoot(tb)
	var opt ReadOnlyStateOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	modes := map[string]os.FileMode{}
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		modes[path] = info.Mode().Perm()
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		// Restore the directory before the writer is returned/closed.
		if err := os.Chmod(dir, modes[dir]); err != nil {
			tb.Error(err)
		}
		for path, mode := range modes {
			if err := os.Chmod(path, mode); err != nil {
				tb.Error(err)
			}
		}
	})
	for path := range modes {
		info, err := os.Stat(path)
		if err != nil {
			tb.Fatal(err)
		}
		mode := os.FileMode(0o444)
		if info.IsDir() {
			if opt.WritableDirectory {
				continue
			}
			mode = 0o555
		}
		if err := os.Chmod(path, mode); err != nil {
			tb.Fatal(err)
		}
	}
	f, err := os.CreateTemp(dir, ".denied-write-")
	if opt.WritableDirectory {
		if err != nil {
			tb.Fatalf("database-only fixture directory is not writable: %v", err)
		}
		if err := f.Close(); err != nil {
			tb.Fatal(err)
		}
		if err := os.Remove(f.Name()); err != nil {
			tb.Fatal(err)
		}
	} else {
		if err == nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
			tb.Fatal("read-only fixture still permits creating a file")
		}
		if !errors.Is(err, os.ErrPermission) {
			tb.Fatalf("write probe: %v; want permission denied", err)
		}
	}
	if _, ok := modes[config.DBPath(dir)]; ok {
		f, err = os.OpenFile(config.DBPath(dir), os.O_RDWR, 0)
		if err == nil {
			_ = f.Close()
			tb.Fatal("read-only fixture still permits opening recall.db for writing")
		}
		if !errors.Is(err, os.ErrPermission) {
			tb.Fatalf("database write probe: %v; want permission denied", err)
		}
	}
}

// PrepareReadOnlyWAL adds three browse items to a migrated Load handle and
// returns their IDs newest first. The last item is committed after a truncating
// checkpoint with auto-checkpoint disabled. beforeFreeze may mint a logged
// cursor or observe writable results. A pinned writer survives until cleanup;
// withoutSHM removes only the shm companion to model the original reproduction.
// Options can preserve directory write access to exercise the database trigger.
func PrepareReadOnlyWAL(tb testing.TB, h *Handle, withoutSHM bool, beforeFreeze func(), opts ...ReadOnlyStateOptions) []int64 {
	tb.Helper()
	SkipIfRoot(tb)
	ctx := tb.Context()
	h.Store.DB().SetMaxOpenConns(1)
	if _, err := h.Store.DB().ExecContext(ctx, "PRAGMA wal_autocheckpoint=0"); err != nil {
		tb.Fatal(err)
	}
	var ids []int64
	insert := func(n int) {
		it, err := h.Store.InsertItem(ctx, coretype.Item{
			Source: "readonly-fixture", ExternalID: string(rune('a' + n)),
			Scope: ReadOnlyWALScope, Timestamp: time.Unix(int64(n+1), 0).UTC(),
			Text: "read-only WAL fixture item",
		})
		if err != nil {
			tb.Fatal(err)
		}
		ids = append([]int64{it.ID}, ids...)
	}
	insert(0)
	insert(1)
	var busy, frames, checkpointed int
	if err := h.Store.DB().QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &checkpointed); err != nil || busy != 0 {
		tb.Fatalf("checkpoint: busy=%d frames=%d checkpointed=%d err=%v", busy, frames, checkpointed, err)
	}
	insert(2)
	if beforeFreeze != nil {
		beforeFreeze()
	}
	conn, err := h.Store.DB().Conn(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = conn.Close() })
	for _, suffix := range []string{"-wal", "-shm"} {
		info, err := os.Stat(config.DBPath(h.StateDir) + suffix)
		if err != nil || (err == nil && info.Size() == 0) {
			tb.Fatalf("live WAL fixture %s: info=%v err=%v", suffix, info, err)
		}
	}
	if withoutSHM {
		if err := os.Remove(config.DBPath(h.StateDir) + "-shm"); err != nil {
			tb.Fatal(err)
		}
	}
	DenyStateWrites(tb, h.StateDir, opts...)
	return ids
}
