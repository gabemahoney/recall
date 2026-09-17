-- 004_pending_summary.sql
--
-- Widen pending_work.kind's CHECK to admit 'summary' (E8 tier-2
-- follow-up work — see coretype.PendingSummary). SQLite treats CHECK
-- as an immutable table-level constraint: the only in-place change
-- vehicle is table-recreate, so this migration rebuilds pending_work
-- with the expanded whitelist, copies rows verbatim, drops the old
-- table, and rebuilds the ready index. The transaction wrapper in
-- applyMigration keeps the rebuild atomic; a crash mid-migration
-- rolls back to the pre-004 shape and Open re-drives it.
--
-- NB: no data mutation. AUTOINCREMENT is dropped on the rebuild
-- because pending_work.id is never referenced by FK; a fresh
-- AUTOINCREMENT preserves monotonicity by copying the sqlite_sequence
-- row after the copy.
------------------------------------------------------------------------

CREATE TABLE pending_work_new (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    kind          TEXT    NOT NULL CHECK(kind IN (
                      'chunk',
                      'embed',
                      'edit-propagate',
                      'delete-propagate',
                      'summary'
                  )),
    payload_json  TEXT    NOT NULL DEFAULT '{}',
    enqueued_at   INTEGER NOT NULL,
    status        TEXT    NOT NULL DEFAULT 'pending'
                  CHECK(status IN ('pending','in_progress','done','failed'))
);

INSERT INTO pending_work_new (id, kind, payload_json, enqueued_at, status)
    SELECT id, kind, payload_json, enqueued_at, status FROM pending_work;

-- Preserve AUTOINCREMENT monotonicity across the rebuild. If the
-- source row is missing (no rows ever inserted) the INSERT OR IGNORE
-- is a no-op and the new table starts at 1.
INSERT OR IGNORE INTO sqlite_sequence(name, seq)
    SELECT 'pending_work_new', seq FROM sqlite_sequence WHERE name = 'pending_work';
UPDATE sqlite_sequence SET seq = (
    SELECT seq FROM sqlite_sequence WHERE name = 'pending_work'
) WHERE name = 'pending_work_new'
  AND EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'pending_work');

DROP INDEX IF EXISTS pending_work_ready;
DROP TABLE pending_work;
ALTER TABLE pending_work_new RENAME TO pending_work;

-- Fix up sqlite_sequence's name column so future AUTOINCREMENT allocs
-- key off the correct table name.
UPDATE sqlite_sequence SET name = 'pending_work' WHERE name = 'pending_work_new';

CREATE INDEX pending_work_ready
    ON pending_work(status, enqueued_at);
