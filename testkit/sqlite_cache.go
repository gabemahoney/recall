package testkit

// One private SQLite compilation cache per test process, shared by its recall
// children. proctmp owns the directory even if a test timeout prevents cleanup.

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"

	"github.com/gabemahoney/recall/internal/sqlitewasm"
	"github.com/gabemahoney/recall/testkit/proctmp"
)

// Resolve at package init: individual tests may later replace TMPDIR or HOME.
var recallCompileCacheDir = func() string {
	if dir := proctmp.Dir(); dir != "" {
		return filepath.Join(dir, "sqlite-compile-cache")
	}
	return ""
}()

func recallCompileCacheEnv() string {
	return sqlitewasm.CompileCacheDirEnvVar + "=" + recallCompileCacheDir
}

var recallCompileCacheOnce sync.Once
var recallCompileCacheErr error

// Both binary builders call this before returning. The same WASM is linked
// into ordinary and supervisor-hook recall, so only one needs to warm it.
func warmRecallCompileCache(bin string) error {
	recallCompileCacheOnce.Do(func() {
		if recallCompileCacheDir == "" {
			recallCompileCacheErr = fmt.Errorf("testkit: SQLite compilation cache needs a private process temp directory")
			return
		}
		if err := os.MkdirAll(recallCompileCacheDir, 0o700); err != nil {
			recallCompileCacheErr = err
			return
		}
		dir, err := os.MkdirTemp(proctmp.Dir(), "sqlite-warm-")
		if err != nil {
			recallCompileCacheErr = err
			return
		}
		defer func() {
			if err := os.RemoveAll(dir); err != nil && recallCompileCacheErr == nil {
				recallCompileCacheErr = fmt.Errorf("remove SQLite cache warmup state: %w", err)
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), SurfaceCallTimeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "--state-dir", dir, "status", "--json")
		cmd.Env = HermeticRecallEnv(os.Environ())
		if err := CheckSidecarEnv(cmd.Env); err != nil {
			recallCompileCacheErr = err
			return
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			recallCompileCacheErr = fmt.Errorf("warm SQLite compilation cache: %w\n%s", err, out)
		}
	})
	return recallCompileCacheErr
}
