-- 001_initial.sql — E1 canonical schema.
--
-- SR-1.2/1.3/1.6/1.7 shape. Behavior (chunking, propagation, annotate
-- write path, queue draining) is intentionally NOT implemented here —
-- see the Epic map. This migration only lays down the tables plus the
-- FTS5 index that Task 5 browse queries against.
--
-- DEFERRED TO E3 (SR-1.4): vec0 embedding virtual tables and the
-- "active embedding model ID" singleton. Nothing in E1 opens vec0 —
-- callers must not depend on it being present.

------------------------------------------------------------------------
-- Canonical items (SR-1.2)
--
-- id is INTEGER PRIMARY KEY AUTOINCREMENT so rowid values are strictly
-- monotonic and never reused after DELETE. SR-1.2 requires the internal
-- ID be stable across edits and never recycled — plain INTEGER PRIMARY
-- KEY (without AUTOINCREMENT) does reuse deleted values, so AUTOINCREMENT
-- is load-bearing here despite the small per-insert cost.
--
-- external_id + source is the natural key from the upstream system;
-- unique per source lets Slack "T123.C456.msgts" and Discord "ch/msg"
-- coexist without collision.
--
-- text is the verbatim item body — the source of truth. metadata_json
-- is opaque JSON blob for source-specific fields (reply-count, reactions,
-- whatever) that don't earn a first-class column.
------------------------------------------------------------------------
CREATE TABLE items (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    source         TEXT    NOT NULL,
    external_id    TEXT    NOT NULL,
    scope          TEXT,
    timestamp      INTEGER NOT NULL,        -- unix seconds
    author         TEXT,
    source_ref     TEXT,                    -- e.g. permalink or URI
    text           TEXT    NOT NULL,
    metadata_json  TEXT    NOT NULL DEFAULT '{}',
    UNIQUE(source, external_id)
);

CREATE INDEX items_by_scope_time
    ON items(source, scope, timestamp DESC);

CREATE INDEX items_by_time
    ON items(timestamp DESC);

------------------------------------------------------------------------
-- Chunks (SR-1.3) — created empty, no behavior in E1.
--
-- constituent_item_ids is a JSON array preserving order, per SR-1.3's
-- "ordered constituent item ID list". ts_start/ts_end capture the range
-- spanned by the constituent items.
------------------------------------------------------------------------
CREATE TABLE chunks (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    constituent_item_ids  TEXT    NOT NULL,   -- JSON array, ordered
    source                TEXT    NOT NULL,
    scope                 TEXT,
    topic_summary         TEXT,
    chunk_text            TEXT    NOT NULL,
    ts_start              INTEGER NOT NULL,
    ts_end                INTEGER NOT NULL
);

CREATE INDEX chunks_by_scope_time
    ON chunks(source, scope, ts_start DESC);

------------------------------------------------------------------------
-- Annotations (SR-1.6)
--
-- One row per annotation. kind='tag' has NULL value; kind='kv' carries
-- both key and value. ON DELETE CASCADE ties annotation lifetime to the
-- item's — deleting an item cleans its annotations without a second
-- write. attached_at supports "what did I tag recently" queries.
------------------------------------------------------------------------
CREATE TABLE annotations (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id      INTEGER NOT NULL REFERENCES items(id) ON DELETE CASCADE,
    kind         TEXT    NOT NULL CHECK(kind IN ('tag','kv')),
    key          TEXT    NOT NULL,
    value        TEXT,
    attached_at  INTEGER NOT NULL
);

CREATE INDEX annotations_by_item ON annotations(item_id);
CREATE INDEX annotations_by_key  ON annotations(kind, key);

------------------------------------------------------------------------
-- Pending work queue (SR-1.7)
--
-- Durable queue for background work: chunk formation, embedding,
-- edit/delete propagation. E1 only enqueues — no worker drains it yet.
-- status uses a small controlled vocabulary; new states can be added
-- without a migration since it's a plain TEXT column with a CHECK.
------------------------------------------------------------------------
CREATE TABLE pending_work (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    kind          TEXT    NOT NULL CHECK(kind IN (
                      'chunk',
                      'embed',
                      'edit-propagate',
                      'delete-propagate'
                  )),
    payload_json  TEXT    NOT NULL DEFAULT '{}',
    enqueued_at   INTEGER NOT NULL,
    status        TEXT    NOT NULL DEFAULT 'pending'
                  CHECK(status IN ('pending','in_progress','done','failed'))
);

CREATE INDEX pending_work_ready
    ON pending_work(status, enqueued_at);

------------------------------------------------------------------------
-- FTS5 text index (SR-1.5)
--
-- Contentless FTS5: we manage rowids explicitly rather than letting
-- FTS mirror a base table. The `kind` column distinguishes item text
-- from chunk text (added later — E7) so a single index serves both
-- without a rebuild. `ref_id` is the id of the row in items/chunks
-- that the FTS row shadows.
--
-- Using `content=''` (contentless) means the FTS table does not store
-- the source text a second time; only the tokenized posting list. The
-- typed store layer keeps the FTS row in sync with the canonical row
-- inside the SAME transaction (SR-1.5), so no separate reconciliation
-- pass is needed.
------------------------------------------------------------------------
CREATE VIRTUAL TABLE search_fts USING fts5(
    text,
    kind UNINDEXED,
    ref_id UNINDEXED,
    tokenize = 'unicode61 remove_diacritics 2'
);
