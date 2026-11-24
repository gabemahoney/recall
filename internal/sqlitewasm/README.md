# Embedded SQLite bundle

The store imports this package to select a source-built SQLite WASM bundle.
It uses SQLite 3.47.0, ncruces/go-sqlite3 v0.20.0 and sqlite-vec v0.1.6.
[build/sources.json](build/sources.json) pins every source and toolchain
archive by URL and SHA-256, and records the expected patched and unpatched
artifact hashes. Licensing is in [LICENSE](LICENSE).

## Schema hash guard

Each Topic owner has two FTS5 indexes, including their SQLite shadow tables.
Opening a connection loads the schema even when its first query reads only
the active-model or Topic embedding-state singleton. Schema initialization
must avoid repeatedly rebuilding an already sufficiently large hash table.

[build/hash-no-shrink.patch](build/hash-no-shrink.patch) changes the capped
`rehash` guard from `new_size==pH->htsize` to `new_size<=pH->htsize`. SQLite's
soft allocation limit caps the requested bucket count at 128, while its
allocator can provide space for 129 buckets. The guard treats that existing
allocation as sufficient; otherwise each insertion beyond the growth threshold
can rebuild the whole table. The patch preserves source line counts because
SQLite uses `__LINE__` in internal error codes.

The guard changes schema hash allocation only. Serve still reconciles the
Topic model synchronously before starting Topic background work and the MCP
listener. Startup scaling
verification and measurement instructions are in the
[test writing guide](../../docs/guides/test-writing-guide.md#startup-schema-scaling).

## Topic BM25 scorer

[build/topic-bm25.patch](build/topic-bm25.patch) registers `recall_bm25` for
Topic lexical reads that rank directly from a value FTS cursor. It uses the
same BM25 statistics, auxiliary-data cache, formula and column-weight addition
order as native `bm25`. Its frequency calculation reads each phrase's
position list directly, avoiding the merged occurrence array. For a
single-column index with no explicit weights, each occurrence is one position
varint: the scorer counts terminating bytes without decoding offsets. Such a
list has no column markers, and its bounded integer count is exactly equal to
native BM25's repeated unit-weight additions. Explicit weights and
multi-column indexes use the position-list iterator and preserve column-weight
addition order. Native `bm25` retains its own occurrence enumeration and
remains the score-bit oracle.
Topic matching, ranking and cursor invariants are in
[topics-search.md §21](../../docs/architecture/topics-search.md#21-lexical-matching-and-scoring).

Both local patches preserve existing source line numbers because SQLite uses
`__LINE__` in internal error codes; the scorer helper is appended to the
amalgamation. The bundle retains the upstream compiler flags, exports,
extensions and sqlite-vec registration recipe. Database formats, connection
pooling and pragmas retain their contracts; no schema migration is required.

## Runtime compilation cache

The optional [SQLite compilation cache](../../docs/operator/serve.md#sqlite-compilation-cache)
reuses native code across recall processes. `init.go` precompiles the bundled
module before configuring the driver's one-shot initialization, so cache
errors can fall back safely. A successful compile stays in the shared
engine's memory cache for subsequent SQLite opens. The runtime retains the
driver's core features and memory limits: 4096 WASM pages on 64-bit platforms,
512 on 32-bit platforms.

## Rebuild and verify

Run from the repository root on Linux x86-64. Prerequisites are Python 3 with
`tarfile` data filters (Python 3.12 or later supplies them), `curl`, `patch`
and `bash`. The script downloads WASI SDK 24 and Binaryen 119 into the supplied
scratch directory and uses them there. It does not install a toolchain.

Use an owned scratch location; each `--work-dir` must not exist yet. A cache
may be reused, and every cached archive is verified before extraction.

```sh
sqlite_scratch=$(mktemp -d)
python3 internal/sqlitewasm/build/rebuild.py \
  --work-dir "$sqlite_scratch/patched" \
  --cache-dir "$sqlite_scratch/downloads" \
  --output "$sqlite_scratch/patched.wasm"
cmp internal/sqlitewasm/sqlite3.wasm "$sqlite_scratch/patched.wasm"
```

The build applies the upstream ncruces patches and sqlite-vec binding patch,
then `hash-no-shrink.patch` and `topic-bm25.patch`, in that order, before
running the pinned upstream `embed/build.sh`.
It uses the release's fixed sqlite-vec version header and limits Binaryen to
four threads. The script rejects a mismatched input or output hash and
replaces the output only after verification. Omitting `--output` writes the
verified patched bundle to `internal/sqlitewasm/sqlite3.wasm`.

To verify the upstream reproduction independently, build without either local
patch. This mode requires an explicit output path:

```sh
python3 internal/sqlitewasm/build/rebuild.py \
  --unpatched \
  --work-dir "$sqlite_scratch/unpatched" \
  --cache-dir "$sqlite_scratch/downloads" \
  --output "$sqlite_scratch/unpatched.wasm"
```

This output must match the manifest's `unpatched_sha256`, which identifies
the upstream sqlite-vec-go-bindings v0.1.6 bundle. A second patched build in a
different fresh work directory must reproduce the shipped artifact and the
manifest's `patched_sha256`. Downloads, extracted sources and build products
stay in the supplied directories for inspection.

## Maintaining the bundle

`init.go` imports the upstream sqlite-vec binding before assigning the local
bytes to `sqlite3.Binary`. This dependency order ensures upstream initialization
finishes first, including when another package imports its vector serialization
helpers. Both embedded blobs remain linked, adding roughly 1.5 MB of raw bundle
data to the executable. Ordinary Go builds use the checked-in artifact and
need no WASM toolchain or network access for this step.

Keep the Go dependency pins, archive manifest, patches and artifact consistent.
An upstream version or build-option change requires reviewing both patches,
reproducing that upstream bundle, then building and validating the patched
artifact with updated expected hashes. Check WAL and concurrent reader/writer
behavior, FTS insert/delete/rollback/match, sqlite-vec KNN forms and partitions,
Topic model transitions, and startup ordering/failure behavior as well as the
linked startup scaling regression. Run `TestTopicBM25NativeEquivalence` and
`TestTopicBM25SingleColumnNativeEquivalence` against the shipped bundle to
compare exact score bits with native `bm25`, including FTS detail modes,
multi-byte position varints, repeated and overlapping phrases, Boolean and
NEAR queries, and default and explicit column weights. Topic lexical
result and cursor equivalence checks are described in the
[test-writing-topics.md, Store tests and transaction records](../../docs/guides/test-writing-topics.md#store-tests-and-transaction-records).
A checksum alone does not establish those behavioral contracts.
