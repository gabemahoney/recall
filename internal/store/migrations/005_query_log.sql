-- 005_query_log.sql — query-log persistence (SR-1.1).
--
-- Two tables record what recall was asked and what it returned, so
-- feedback and eval tooling can attribute results back to the request
-- that produced them. query_log holds one row per executed query (or
-- fresh-query refusal); query_results holds one row per delivered
-- envelope, keyed to its query_log row.
--
-- request_id is the canonical UUIDv4 minted per fresh query (SR-2.1);
-- its UNIQUE constraint is load-bearing — continuation appends locate
-- the originating row by request_id, and a refused continuation relies
-- on the uniqueness to avoid inserting a duplicate (SR-3.2/3.3).
--
-- timestamp is unix seconds, matching the items.timestamp convention
-- laid down in 001_initial.sql — no application here uses sub-second
-- resolution, so a plain INTEGER epoch stays consistent across tables.
--
-- Foreign keys are ON for every connection (store.Open pragma), so the
-- query_results.query_log_id -> query_log(id) reference is enforced.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: query_results.item_id carries NO
-- foreign key to items(id). Item deletion/forget must NOT cascade to or
-- purge log rows, and dangling item ids are accepted (per the PRD
-- privacy note): the log records what was delivered at query time even
-- after the underlying item is gone. This follows the repo convention
-- of documenting deliberately-unenforced constraints in the migration
-- header (cf. the enforced cascade on annotations.item_id in 001).
--
-- DELIBERATELY UNENFORCED CONSTRAINT: query_results has NO
-- UNIQUE(query_log_id, rank). Continuation appends are idempotent only
-- in their effect on the parent row's result_count/has_more (set to
-- absolute values, not incremented — see AppendQueryResults), so
-- replaying a cursor re-appends duplicate (query_log_id, rank) rows by
-- design rather than erroring or upserting. This is the ruled,
-- test-pinned semantics: readers of query_results MUST tolerate
-- duplicate rank rows arising from replays and dedupe/aggregate as
-- their use case requires.
--
-- Type latitude (SR-1.1 leaves several unstated): text/intent/mode/
-- filters_json/refusal_reason are TEXT — free-form strings and JSON
-- blobs, mirroring items.metadata_json's opaque-JSON treatment for
-- filters_json. k/latency_ms/result_count are INTEGER counts. refused
-- and has_more are INTEGER booleans (0/1), matching the annotations/
-- pending_work idiom of INTEGER flags. half_life_days is REAL: the
-- resolved decay value may be fractional after normalization.

------------------------------------------------------------------------
-- Query log (SR-1.1) — one row per executed query or fresh refusal.
------------------------------------------------------------------------
CREATE TABLE query_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id      TEXT    UNIQUE NOT NULL,     -- canonical UUIDv4 (SR-2.1)
    timestamp       INTEGER NOT NULL,            -- unix seconds
    surface         TEXT    NOT NULL,            -- cli | rest | mcp | direct
    text            TEXT,                        -- raw query text
    intent          TEXT,                        -- nullable free-form intent
    mode            TEXT,                        -- resolved effective mode
    filters_json    TEXT,                        -- normalized FilterSpec as JSON
    k               INTEGER,                     -- resolved k
    half_life_days  REAL,                        -- resolved decay half-life (may be fractional)
    refused         INTEGER NOT NULL DEFAULT 0,  -- 0/1: gate refusal on fresh query
    refusal_reason  TEXT,                        -- nullable refusal reason string
    latency_ms      INTEGER,                     -- entry-to-page-assembly (fresh only)
    result_count    INTEGER,                     -- cumulative delivered count
    has_more        INTEGER                      -- 0/1: more pages available
);

------------------------------------------------------------------------
-- Query results (SR-1.1) — one row per delivered envelope.
--
-- item_id records the envelope's smallest constituent item ID (the same
-- identifier keyset pagination uses), so chunk and item envelopes are
-- attributed uniformly. score is the envelope's final post-decay,
-- post-dedup score as delivered. See the header note above on why
-- item_id carries no FK to items.
------------------------------------------------------------------------
CREATE TABLE query_results (
    query_log_id  INTEGER NOT NULL REFERENCES query_log(id),
    rank          INTEGER NOT NULL,   -- 1..n in delivery order
    item_id       INTEGER NOT NULL,   -- smallest constituent item id (no FK; see header)
    score         REAL    NOT NULL    -- final delivered score
);

-- Continuation appends and result lookups key on query_log_id.
CREATE INDEX query_results_by_log
    ON query_results(query_log_id);
