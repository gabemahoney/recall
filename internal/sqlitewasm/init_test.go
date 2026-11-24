package sqlitewasm

// Scope: opt-in compilation caching across fresh processes, default behavior
// without the seam, and usable SQLite when the optional cache is unavailable.

import (
	"context"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	_ "github.com/gabemahoney/recall/testkit/proctmp"
	"github.com/ncruces/go-sqlite3"
)

func TestCompilationCache(t *testing.T) {
	t.Parallel()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	run := func(t *testing.T, mode, dir string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "-test.run=^TestCompilationCacheChild$")
		for _, kv := range os.Environ() {
			if !strings.HasPrefix(kv, CompileCacheDirEnvVar+"=") && !strings.HasPrefix(kv, "SQLITE_CACHE_TEST_MODE=") {
				cmd.Env = append(cmd.Env, kv)
			}
		}
		cmd.Env = append(cmd.Env, "SQLITE_CACHE_TEST_MODE="+mode)
		if dir != "" {
			cmd.Env = append(cmd.Env, CompileCacheDirEnvVar+"="+dir)
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %v\n%s", mode, err, out)
		}
		warning := "recall: SQLite compilation cache unavailable; using uncached compilation\n"
		if strings.Contains(string(out), warning) != (mode == "unusable") {
			t.Fatalf("%s: unexpected cache warning: %s", mode, out)
		}
	}
	run(t, "unset", "")
	dir := filepath.Join(t.TempDir(), "cache")
	run(t, "cached", dir)
	// Pin old mtimes so recompilation/replacement cannot accidentally look
	// like reuse on a filesystem with coarse timestamp resolution.
	stamp := time.Unix(1, 0)
	before := map[string]int64{}
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		before[path] = info.Size()
		return os.Chtimes(path, stamp, stamp)
	})
	if err != nil || len(before) == 0 {
		t.Fatalf("cold open did not populate cache: %v, files=%d", err, len(before))
	}
	run(t, "cached", dir)
	after := map[string]int64{}
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.ModTime().Equal(stamp) {
			t.Errorf("warm open rewrote cache file %s", d.Name())
		}
		after[path] = info.Size()
		return nil
	})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("warm open changed cache contents: %v", err)
	}
	// Reuse a valid serialization to isolate failures after construction.
	var entry string
	for path := range before {
		entry = path
		break
	}
	valid, err := os.ReadFile(entry)
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(dir, entry)
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range []string{"unreadable entry", "unwritable version directory", "invalid serialized entry"} {
		t.Run(failure, func(t *testing.T) {
			cacheDir := t.TempDir()
			path := filepath.Join(cacheDir, rel)
			versionDir := filepath.Dir(path)
			if err := os.MkdirAll(versionDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if failure == "unwritable version directory" {
				if err := os.Chmod(versionDir, 0o500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := os.Chmod(versionDir, 0o700); err != nil {
						t.Error(err)
					}
				})
				// Confirm the permission premise rather than silently passing as root.
				f, err := os.CreateTemp(versionDir, "permission-probe-")
				if err == nil {
					f.Close()
					t.Fatal("version directory is writable; permission regression requires a non-root test user")
				}
			} else {
				data := valid
				mode := os.FileMode(0o600)
				if failure == "unreadable entry" {
					mode = 0
				} else {
					data = []byte("invalid serialized entry")
				}
				if err := os.WriteFile(path, data, mode); err != nil {
					t.Fatal(err)
				}
				if failure == "unreadable entry" {
					t.Cleanup(func() {
						if err := os.Chmod(path, 0o600); err != nil {
							t.Error(err)
						}
					})
					if _, err := os.ReadFile(path); err == nil {
						t.Fatal("cache entry is readable; permission regression requires a non-root test user")
					}
				}
			}
			run(t, "unusable", cacheDir)
		})
	}
	unusable := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(unusable, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	run(t, "unusable", unusable)
}

func TestCompilationCacheChild(t *testing.T) {
	mode := os.Getenv("SQLITE_CACHE_TEST_MODE")
	if mode == "" {
		return // Only the parent test re-execs this helper with a mode.
	}
	for range 2 {
		db, err := sqlite3.Open(":memory:")
		if err != nil {
			t.Fatal(err)
		}
		err = db.Exec("CREATE TABLE cache_probe(value); INSERT INTO cache_probe VALUES (1)")
		closeErr := db.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("SQLite operations: %v; close: %v", err, closeErr)
		}
	}
	if cached := sqlite3.RuntimeConfig != nil; cached != (mode == "cached") {
		t.Fatalf("%s: cache runtime configured=%v", mode, cached)
	}
}
