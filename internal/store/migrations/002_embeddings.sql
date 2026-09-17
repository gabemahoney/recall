-- 002_embeddings.sql — E3 embedding schema (SR-1.4).
--
-- Resolves the E1 deferral note in 001_initial.sql: this migration lays
-- down the vec0 virtual table and the service-metadata singleton that
-- E1 explicitly punted.
--
-- # Table shape
--
-- One vec0 virtual table holds every embedding. Layout, in vec0 grammar:
--
--   row_key   TEXT PRIMARY KEY   — "<kind>:<id>:<model_id>". Three
--                                  colon-joined components. Item id=5
--                                  and chunk id=5 cannot collide
--                                  because kind is in the key; two
--                                  different model_ids for the same
--                                  (kind, id) can COEXIST as separate
--                                  rows during an E15 upgrade window,
--                                  which is what makes the deferred
--                                  old-vector deletion pass safe (the
--                                  SR-1.4 KNN model_id filter keeps
--                                  the stale model row unreachable
--                                  regardless). vec0 only supports a
--                                  single primary key column, hence
--                                  the flattening. Construction and
--                                  parse live in embeddings.go
--                                  (embeddingRowKey /
--                                  parseEmbeddingRowKey) — the ONE
--                                  encoding site (grep-audit target).
--   source    TEXT PARTITION KEY — canonical item/chunk locality; per
--                                  SR-1.4 embeddings partition by
--                                  source (Slack/GitHub/…) so a scoped
--                                  KNN never scans across sources.
--   scope     TEXT PARTITION KEY — canonical sub-namespace (Slack
--                                  channel, repo, …). Written as the
--                                  empty string when the item has no
--                                  scope so partition equality is a
--                                  plain "=".
--   kind      TEXT PARTITION KEY — 'item' | 'chunk'. E3 only writes
--                                  'item'; the column exists now so
--                                  E7 chunk embeddings can share this
--                                  table without a rebuild.
--   model_id  TEXT (metadata)    — the embedding model that produced
--                                  this row. Per-row, not partition:
--                                  KNN reads always constrain by
--                                  model_id = active (see the SINGLE
--                                  KNN constructor in embeddings.go)
--                                  so vectors from a stale model are
--                                  structurally unreachable (SR-1.4).
--   embedding float[1024]        — the vector itself. 1024 is the
--                                  SR-4.1 model dimension; mirrored
--                                  as the Go constant EmbeddingDim.
--                                  A future model with a different
--                                  dimension means a vec0 rebuild
--                                  (E15 refuses at startup and E16
--                                  documents the rebuild path).
--
-- vec0 partition-key columns support only equality/range operators,
-- which matches how KNN queries scope embeddings — always by exact
-- source/scope/kind. Metadata TEXT columns support equality filtering
-- inside the vec0 MATCH query, which is what model_id enforcement
-- needs.
--
-- # Extension precondition
--
-- CREATE VIRTUAL TABLE … USING vec0 requires the sqlite-vec extension
-- to be registered on the connection. store.Open probes vec_version()
-- before invoking the migration runner, so if sqlite-vec were missing
-- Open would have failed loudly already; if that probe is somehow
-- bypassed, CREATE VIRTUAL TABLE surfaces "no such module: vec0" and
-- this migration fails inside its transaction, leaving user_version
-- untouched.
--
-- # Service metadata
--
-- The service_metadata table is a tiny key/value singleton store for
-- process-scoped configuration that must survive restarts but does
-- NOT belong on any canonical row. Its first inhabitant is the
-- single active embedding model ID, seeded here as NULL — meaning
-- unset. The store API (Get/SetActiveModelID) is the only writer;
-- SR-1.4 requires the active-model refusal to be structural, not
-- convention, and having exactly one persisted record is what makes
-- that possible.

CREATE VIRTUAL TABLE embeddings USING vec0(
    row_key TEXT PRIMARY KEY,
    source TEXT PARTITION KEY,
    scope TEXT PARTITION KEY,
    kind TEXT PARTITION KEY,
    model_id TEXT,
    embedding float[1024]
);

CREATE TABLE service_metadata (
    key   TEXT PRIMARY KEY,
    value TEXT
);

INSERT INTO service_metadata(key, value)
VALUES ('active_embedding_model_id', NULL);
