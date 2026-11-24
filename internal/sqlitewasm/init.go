// Package sqlitewasm embeds SQLite 3.47.0 with sqlite-vec v0.1.6, a schema
// hash-table fix and a Topic scorer that counts phrase occurrences directly.
// build/rebuild.py reproduces the bundle from pinned upstream C sources.
package sqlitewasm

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math/bits"
	"os"

	// Initialize the upstream bundle first, including when another package
	// imports its vector serialization helpers, then select our rebuilt one.
	_ "github.com/asg017/sqlite-vec-go-bindings/ncruces"
	"github.com/ncruces/go-sqlite3"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"
)

// CompileCacheDirEnvVar opts into a disk cache of compiled SQLite WASM.
// This test seam must name a private directory: cached machine code must not
// be writable by other users. Unset or empty keeps the driver's defaults.
const CompileCacheDirEnvVar = "RECALL_SQLITE_COMPILE_CACHE_DIR"

//go:embed sqlite3.wasm
var binary []byte

func init() {
	sqlite3.Binary = binary
	if dir := os.Getenv(CompileCacheDirEnvVar); dir != "" {
		cfg, err := compileCacheConfig(dir)
		if err != nil {
			// Caching is optional, including when loading, decoding or
			// persisting entries fails after directory construction succeeded.
			fmt.Fprintln(os.Stderr, "recall: SQLite compilation cache unavailable; using uncached compilation")
			return
		}
		sqlite3.RuntimeConfig = cfg
	}
}

// compileCacheConfig tests the actual cache-backed compile before the driver's
// sync.Once can latch a cache error. A successful compile leaves this exact WASM
// module in the cache's shared engine, so the driver needs no further disk I/O.
func compileCacheConfig(dir string) (cfg wazero.RuntimeConfig, err error) {
	ctx := context.Background()
	cache, err := wazero.NewCompilationCacheWithDir(dir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			// Discard even partially compiled code on failure; SQLite will
			// use its own uncached runtime on its first initialization.
			err = errors.Join(err, cache.Close(ctx))
		}
	}()
	// Match go-sqlite3 v0.20.0's memory limits AND enabled core features:
	// the shared cache creates its engine when this first runtime opens.
	pages := uint32(4096)
	if bits.UintSize < 64 {
		pages = 512
	}
	cfg = wazero.NewRuntimeConfig().WithMemoryLimitPages(pages).
		WithCoreFeatures(api.CoreFeaturesV2 | experimental.CoreFeaturesThreads).
		WithCompilationCache(cache)
	rt := wazero.NewRuntimeWithConfig(ctx, cfg)
	_, err = rt.CompileModule(ctx, binary)
	err = errors.Join(err, rt.Close(ctx))
	if err != nil {
		return nil, err
	}
	// Closing this temporary runtime preserves the shared engine. Do not close
	// the CompiledModule or cache: the driver's runtime must reuse that code.
	return cfg, nil
}
