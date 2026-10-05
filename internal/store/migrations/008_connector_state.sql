-- 008_connector_state.sql — conversations, per-conversation ingest
-- state, per connector item data, memberships, membership snapshot
-- state and per-instance connector health (SR-2.1, SR-2.2, SR-2.3).
--
-- Six new tables. No existing table is rebuilt or altered; the only
-- link to an existing table is a new foreign key FROM connector_items
-- TO items(id), which changes nothing in items.
--
--   conversations              one row per (instance, native ID).
--   conversation_ingest_state  at most one row per conversation.
--   connector_items            at most one row per connector item.
--   memberships                one row per (instance, conversation,
--                              poster).
--   membership_snapshots       at most one row per conversation.
--   connector_health           at most one row per instance.
--
-- Conversations are keyed by their conversation reference
-- `<instance>:<native-conversation-id>` (SR-1.3), and memberships by
-- that reference and the poster ID (007), so membership queries sort
-- by the same strings the surfaces return, bytewise (SR-8.7).
--
-- Timestamps are UTC unix seconds, the repo convention (001, 005, 006,
-- 007). Booleans are INTEGER 0/1 with a CHECK; a boolean domain never
-- widens, so those CHECKs can never force a table rebuild.
--
-- # Enforced by the schema
--
--   • conversations.ref is the PRIMARY KEY and equals instance || ':'
--     || native_id (CHECK); UNIQUE(instance, native_id) also holds.
--   • conversation_ingest_state, membership_snapshots: conversation_ref
--     is the PRIMARY KEY and references conversations(ref).
--   • connector_items.item_id is the PRIMARY KEY and references
--     items(id) ON DELETE CASCADE (see lifetime below).
--   • memberships: PRIMARY KEY(conversation_ref, poster_id), each a
--     foreign key (conversations, posters). Both must start with
--     instance || ':' (CHECK), so a membership never crosses instances
--     and (conversation_ref, poster_id) is unique per instance.
--   • connector_health.instance is the PRIMARY KEY.
--   • fetched_count is never negative. A snapshot's last-attempt result
--     and error class agree: ok has no error class, an error has one.
--     last_successful_at and complete are both set or both NULL.
--
-- # Per connector item data: lifetime (SR-4.2)
--
-- connector_items holds the hash of the raw source text and the author
-- name recorded at ingest for an item a connector stored. Its lifetime
-- is exactly the item's: the row is written in the same transaction as
-- the item and goes with it through ON DELETE CASCADE when the item is
-- deleted (store.PropagateDelete deletes the items row with foreign
-- keys ON). There is no tombstone: once an item is deleted nothing of
-- it remains here, so a later re-delivery of the same (source, external
-- ID) is treated as a new message. Legacy items have no row.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: conversations.kind is one of
-- public_channel, private_channel, dm or group_dm (SR-2.2), enforced by
-- the application, NOT by a CHECK. Widening a SQLite CHECK needs a
-- table rebuild (004), and existing tables are never rebuilt (SR-2.1).
-- The column carries only NOT NULL.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the error-class columns
-- (conversation_ingest_state.last_error_class,
-- membership_snapshots.last_error_class) hold one of the closed SR-4.3
-- classes: auth, rate_limited, conversation_unavailable,
-- source_unavailable, malformed_source, internal. connector_health.state
-- is ok, backfilling, or one of those classes. Both sets are enforced
-- by the application as typed constants, not by CHECK, for the same
-- no-rebuild reason. The columns carry only NOT NULL where a value is
-- always present.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: memberships are never deleted
-- (SR-2.3). A member who leaves keeps its row with is_current = 0;
-- item deletion, legacy forget and connector reconfiguration leave
-- rows in place. Conversations are likewise kept: memberships and the
-- per-conversation state reference them. This lifetime rule is
-- application-enforced (006 convention); there is no DELETE trigger.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: well-formedness of instance
-- names, conversation references and native IDs (SR-1.1, SR-1.3) is
-- enforced by the application through internal/ident, beyond the
-- composition CHECKs above.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: there is NO foreign key from
-- items.source/items.scope to conversations. items is an existing table
-- and is never rebuilt; legacy items use the same columns with other
-- meanings. A connector item's source is its instance and its scope its
-- conversation's native ID by the application (SR-1.1).
--
-- DELIBERATELY UNENFORCED CONSTRAINT: conversation_ingest_state.cursor
-- is opaque to recall. Only the connector that wrote it interprets it;
-- the schema stores it verbatim and NULL means none yet.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: fetched_count is the number of
-- distinct messages fetched from the source and not since seen deleted,
-- thread replies included, excluding exactly the messages the connector
-- skips (SR-2.2). Counting is application logic; the schema only keeps
-- it non-negative.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: connector_items.raw_text_hash is
-- computed by the application (one hash function, hex-encoded) over the
-- raw source text, and an edit replaces the searchable text only when
-- it differs (SR-4.2). author_name is the author's name as the connector
-- knew it at ingest, trimmed and NFC-normalized like 007's names; NULL
-- means none was recorded.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: memberships first_seen/last_seen
-- and is_current follow the SR-4.1 membership-report rules (complete vs
-- incomplete reports, confirmed non-members), applied by the
-- application. A failed snapshot leaves memberships unchanged and
-- records only the attempt in membership_snapshots, unless the source
-- produced a partial report before its read failed: that report's rows
-- are applied as a successful report's are, and the attempt is still
-- recorded as failed (the last successful snapshot is kept). For an
-- incomplete report, a poster that the report neither lists as a
-- member nor confirms absent is unknown (SR-4.1) and must not be
-- treated as current (SR-12.2): its is_current is never newly set to 1,
-- and after the report it is 0, because no column records which
-- posters a report listed and readers take is_current = 1 as "listed
-- by the last applied report". The membership recorder enforces this;
-- the schema cannot tell a complete report from an incomplete one.
--
-- Not here: the enforcement latch (its own later migration), the
-- per-thread-root state and per-method request counts of a later
-- connector (added additively by that work).

------------------------------------------------------------------------
-- Conversations (SR-2.2)
------------------------------------------------------------------------
CREATE TABLE conversations (
    ref           TEXT    PRIMARY KEY NOT NULL,  -- <instance>:<native-conversation-id>
    instance      TEXT    NOT NULL,              -- connector instance name
    native_id     TEXT    NOT NULL,              -- native conversation ID
    current_name  TEXT,                          -- NULL = unknown
    kind          TEXT    NOT NULL,              -- public_channel|private_channel|dm|group_dm (app-enforced)
    included      INTEGER NOT NULL DEFAULT 0 CHECK (included IN (0, 1)),
    UNIQUE (instance, native_id),
    CHECK (instance <> '' AND native_id <> ''),
    CHECK (ref = instance || ':' || native_id),
    CHECK (current_name IS NULL OR current_name <> '')
);

------------------------------------------------------------------------
-- Per-conversation ingest state (SR-2.2, SR-4.2)
------------------------------------------------------------------------
CREATE TABLE conversation_ingest_state (
    conversation_ref         TEXT    PRIMARY KEY NOT NULL REFERENCES conversations(ref),
    cursor                   TEXT,                                   -- opaque connector cursor; NULL = none
    backfill_complete        INTEGER NOT NULL DEFAULT 0 CHECK (backfill_complete IN (0, 1)),
    last_successful_sync_at  INTEGER,                                -- NULL = never
    last_error_class         TEXT,                                   -- NULL = none (SR-4.3 class, app-enforced)
    fetched_count            INTEGER NOT NULL DEFAULT 0 CHECK (fetched_count >= 0)
);

------------------------------------------------------------------------
-- Per connector item data (SR-2.2, SR-4.2, SR-9.2)
------------------------------------------------------------------------
CREATE TABLE connector_items (
    item_id        INTEGER PRIMARY KEY REFERENCES items(id) ON DELETE CASCADE,
    raw_text_hash  TEXT    NOT NULL,   -- hash of the raw source text (app-computed)
    author_name    TEXT,               -- author name at ingest; NULL = none recorded
    CHECK (raw_text_hash <> ''),
    CHECK (author_name IS NULL OR author_name <> '')
);

------------------------------------------------------------------------
-- Memberships (SR-2.2, SR-2.3)
------------------------------------------------------------------------
CREATE TABLE memberships (
    instance          TEXT    NOT NULL,
    conversation_ref  TEXT    NOT NULL REFERENCES conversations(ref),
    poster_id         TEXT    NOT NULL REFERENCES posters(id),
    first_seen        INTEGER NOT NULL,   -- unix seconds (observation time)
    last_seen         INTEGER NOT NULL,   -- unix seconds (observation time)
    is_current        INTEGER NOT NULL CHECK (is_current IN (0, 1)),
    PRIMARY KEY (conversation_ref, poster_id),
    CHECK (instance <> ''),
    CHECK (substr(conversation_ref, 1, length(instance) + 1) = instance || ':'),
    CHECK (substr(poster_id, 1, length(instance) + 1) = instance || ':')
);

-- Conversations a poster is in, ordered by conversation reference
-- (SR-8.7). Members of a conversation use the primary key.
CREATE INDEX memberships_by_poster
    ON memberships(poster_id, conversation_ref);

------------------------------------------------------------------------
-- Per-conversation membership snapshot state (SR-2.2)
------------------------------------------------------------------------
CREATE TABLE membership_snapshots (
    conversation_ref    TEXT    PRIMARY KEY NOT NULL REFERENCES conversations(ref),
    last_successful_at  INTEGER,            -- last successful snapshot; NULL = never
    complete            INTEGER CHECK (complete IN (0, 1)),  -- completeness of that snapshot; NULL = never
    last_attempt_at     INTEGER NOT NULL,   -- time of the last attempt
    last_attempt_ok     INTEGER NOT NULL CHECK (last_attempt_ok IN (0, 1)),
    last_error_class    TEXT,               -- SR-4.3 class of a failed last attempt (app-enforced)
    CHECK ((last_successful_at IS NULL) = (complete IS NULL)),
    CHECK ((last_attempt_ok = 1) = (last_error_class IS NULL))
);

------------------------------------------------------------------------
-- Per-instance connector health (SR-2.2)
------------------------------------------------------------------------
CREATE TABLE connector_health (
    instance                     TEXT    PRIMARY KEY NOT NULL,
    state                        TEXT    NOT NULL,  -- ok | backfilling | SR-4.3 class (app-enforced)
    error_detail                 TEXT,              -- e.g. a 1-based line number; NULL = none
    last_successful_cycle_at     INTEGER,           -- NULL = never
    last_full_poster_refresh_at  INTEGER,           -- NULL = never
    CHECK (instance <> ''),
    CHECK (state <> '')
);
