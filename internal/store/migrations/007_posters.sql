-- 007_posters.sql — posters, accrued names and the observation
-- sequence (SR-2.1, SR-2.2, SR-2.3, SR-7).
--
-- Three new tables. No existing table is touched.
--
--   posters              one row per poster, keyed by its poster ID
--                        `<instance>:<native-id>` (SR-1.2).
--   poster_names         one row per (poster, accrued name).
--   observation_sequence a single-row durable counter. Every
--                        observation takes its next value (SR-7.2), so
--                        first-seen/last-seen ORDER comes from sequence
--                        numbers, never from timestamps: observations
--                        within one second still order correctly.
--
-- Timestamps are UTC unix seconds, the repo convention (001, 005, 006).
-- They are recall's observation times from an injectable clock, not the
-- source's times.
--
-- # Linked source identities (SR-2.2, SR-7.3)
--
-- There is no table for them. The rule is derived: a poster's linked
-- source identities are exactly [posters.id]. Cross-source linking is
-- deferred; a later additive migration adds a table when it lands.
--
-- # Enforced by the schema
--
--   • posters.id is the PRIMARY KEY and equals instance || ':' ||
--     native_id (CHECK); instance and native_id are non-empty.
--   • posters.id, instance and native_id are immutable: an UPDATE that
--     changes any of them aborts (trigger posters_identity_immutable).
--   • is_bot and gone are tri-state: 1, 0 or NULL (unknown). The CHECK
--     admits only those values (SQLite passes a CHECK on NULL). A
--     boolean domain never widens, so a CHECK here can never force a
--     table rebuild.
--   • current_name is NULL (unknown) or non-empty.
--   • poster_names is UNIQUE(poster_id, name). The default BINARY
--     collation compares bytewise, so "Alice" and "alice" are two rows
--     (case preserved, SR-7.2).
--   • poster_names.poster_id references posters(id). Foreign keys are
--     ON for every connection (store.Open), so a name cannot exist
--     without its poster, and a poster with names cannot be deleted.
--   • poster_names.name is non-empty; lookup_form is NOT NULL on every
--     row.
--   • A name entry is never rewritten (SR-2.3): an UPDATE that changes
--     poster_id, name, first_seen or first_seen_seq, or that moves
--     last_seen_seq backwards, aborts (trigger poster_names_append_only).
--     last_seen_seq >= first_seen_seq on every row (CHECK).
--     Exactly two columns are deliberately outside that guard:
--     lookup_form, which a later re-normalization (Epic 16) rewrites in
--     place when the SR-8.6 lookup normalization changes, and last_seen
--     (the time), which may be set to any value so that a wall-clock
--     step backwards does not abort an observation (see the last
--     unenforced constraint below). "Never rewritten" means the name
--     itself, its poster and its first-seen time and sequence number.
--   • observation_sequence holds exactly one row (id = 1, seeded here
--     at last_value = 0). Its value only ever increases: an UPDATE that
--     does not raise it, and any DELETE, abort (triggers
--     observation_sequence_monotonic / observation_sequence_no_delete),
--     so a value is never reset or reused across restarts. The next
--     sequence number is last_value + 1; the first is 1.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: posters and poster_names are
-- never deleted (SR-2.3). Item deletion, legacy forget, connector
-- reconfiguration and a poster going gone all leave them in place. This
-- is a lifetime rule enforced by the application, following the 006
-- convention for lifetime/retention rules; the schema adds no DELETE
-- trigger. (The foreign keys from poster_names here and from
-- memberships in 008 do make a poster delete fail while it has names
-- or memberships.)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: well-formedness of the poster ID
-- beyond the CHECK above (instance name charset and length, the
-- reserved instance name, valid UTF-8 and no whitespace, control or
-- format characters in the native part; SR-1.1, SR-1.2) is enforced by
-- the application through internal/ident. SQL has no practical way to
-- test UTF-8 validity or Unicode whitespace, control and format
-- classes.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: there is NO foreign key from
-- items.author to posters(id). items is an existing table (001) and is
-- never rebuilt (SR-2.1); legacy items carry free-form authors that are
-- not poster IDs. Connector items' authors are poster IDs by the
-- application (SR-1.4), and the application creates the author's poster
-- in the same write.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: poster_names.name is trimmed and
-- Unicode NFC-normalized by the application before it is written
-- (SR-7.2). SQLite has no Unicode normalization, so the schema cannot
-- check it; the UNIQUE constraint is correct only because every writer
-- passes names through the one normalization function.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: poster_names.lookup_form is
-- computed by the application: the SR-8.6 lookup normalization (NFKC,
-- case folding, combining accents removed, trimmed, internal whitespace
-- collapsed to one space, one leading '@' removed), from the same
-- function the name lookup applies to queries. It may be empty (for
-- example a name that is only "@"), so it carries NOT NULL and no
-- non-empty CHECK. It is the only stored normalized form. Later
-- name-lookup work that needs further forms (phonetic codes, trigrams)
-- adds them in its own additive migration.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: posters.current_name is set only
-- from poster reports, to the name of the poster's most recent report
-- by sequence number, and is always one of that poster's accrued names
-- (SR-7.2). A message's author name never sets it. The schema cannot
-- tell a poster report from a message, nor cheaply cross-check the
-- name against poster_names, so the application enforces both.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: is_bot and gone take the latest
-- reported value (SR-7.3); "latest" is application ordering. Unknown
-- (NULL) is interpreted by the application: unknown bot counts as not a
-- bot, unknown gone as not gone.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: sequence numbers in poster_names
-- were handed out by observation_sequence, and last_seen moves forward
-- with last_seen_seq. The schema checks sequence order only within a
-- row; a wall-clock step backwards is tolerated rather than aborting
-- an observation, so last_seen time is not trigger-checked.

------------------------------------------------------------------------
-- Posters (SR-2.2, SR-7)
------------------------------------------------------------------------
CREATE TABLE posters (
    id            TEXT    PRIMARY KEY NOT NULL,  -- poster ID <instance>:<native-id>
    instance      TEXT    NOT NULL,              -- connector instance name
    native_id     TEXT    NOT NULL,              -- immutable source ID (may contain ':')
    is_bot        INTEGER CHECK (is_bot IN (0, 1)),  -- NULL = unknown
    gone          INTEGER CHECK (gone IN (0, 1)),    -- NULL = unknown
    current_name  TEXT,                          -- NULL = unknown; poster reports only
    CHECK (instance <> '' AND native_id <> ''),
    CHECK (id = instance || ':' || native_id),
    CHECK (current_name IS NULL OR current_name <> '')
);

-- List posters with a source filter, ordered by poster ID (SR-8.4).
CREATE INDEX posters_by_instance
    ON posters(instance, id);

CREATE TRIGGER posters_identity_immutable
BEFORE UPDATE OF id, instance, native_id ON posters
FOR EACH ROW
WHEN NEW.id IS NOT OLD.id
  OR NEW.instance IS NOT OLD.instance
  OR NEW.native_id IS NOT OLD.native_id
BEGIN
    SELECT RAISE(ABORT, 'posters: id, instance and native_id are immutable');
END;

------------------------------------------------------------------------
-- Accrued names (SR-2.2, SR-7.2)
------------------------------------------------------------------------
CREATE TABLE poster_names (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    poster_id       TEXT    NOT NULL REFERENCES posters(id),
    name            TEXT    NOT NULL,   -- trimmed + NFC, case preserved
    lookup_form     TEXT    NOT NULL,   -- SR-8.6 lookup normalization
    first_seen      INTEGER NOT NULL,   -- unix seconds (observation time)
    last_seen       INTEGER NOT NULL,   -- unix seconds (observation time)
    first_seen_seq  INTEGER NOT NULL,   -- observation sequence number
    last_seen_seq   INTEGER NOT NULL,   -- observation sequence number
    UNIQUE (poster_id, name),
    CHECK (name <> ''),
    CHECK (last_seen_seq >= first_seen_seq)
);

-- A poster's names in first-seen order (SR-8.2).
CREATE INDEX poster_names_by_poster_seq
    ON poster_names(poster_id, first_seen_seq);

-- Name lookup over every accrued name (SR-8.6).
CREATE INDEX poster_names_by_lookup_form
    ON poster_names(lookup_form);

-- Guards everything but lookup_form (re-normalized in place by Epic 16)
-- and last_seen (the time; not checked so a wall-clock step backwards
-- cannot abort an observation). Both are deliberately updatable.
CREATE TRIGGER poster_names_append_only
BEFORE UPDATE ON poster_names
FOR EACH ROW
WHEN NEW.poster_id IS NOT OLD.poster_id
  OR NEW.name IS NOT OLD.name
  OR NEW.first_seen IS NOT OLD.first_seen
  OR NEW.first_seen_seq IS NOT OLD.first_seen_seq
  OR NEW.last_seen_seq < OLD.last_seen_seq
BEGIN
    SELECT RAISE(ABORT, 'poster_names: an entry only ever gets a later last-seen time and sequence number');
END;

------------------------------------------------------------------------
-- Observation sequence (SR-7.2) — durable, monotonic, never reset.
------------------------------------------------------------------------
CREATE TABLE observation_sequence (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    last_value  INTEGER NOT NULL CHECK (last_value >= 0)  -- last number handed out; 0 = none yet
);

INSERT INTO observation_sequence(id, last_value) VALUES (1, 0);

CREATE TRIGGER observation_sequence_monotonic
BEFORE UPDATE ON observation_sequence
FOR EACH ROW
WHEN NEW.id IS NOT OLD.id OR NEW.last_value <= OLD.last_value
BEGIN
    SELECT RAISE(ABORT, 'observation_sequence: the value only ever increases');
END;

CREATE TRIGGER observation_sequence_no_delete
BEFORE DELETE ON observation_sequence
FOR EACH ROW
BEGIN
    SELECT RAISE(ABORT, 'observation_sequence: the counter is never deleted');
END;
