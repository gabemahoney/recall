-- 022_connector_credentials.sql — per-Credential health and request
-- accounting, insert-once Tenant binding and the Cutover Purge record
-- (SR-6.1, SR-6.2, SR-8.3).
--
-- Six new tables. connector_request_counts (013) is dropped without
-- carrying its rows over: requests now name the Credential that sent
-- them. connector_list_exclusions (014) is dropped with the retired
-- DM-list warning. connector_rate_limits is retained.
-- Existing conversations, memberships, pending work and its FIFO index
-- are unchanged. Timestamps are UTC unix seconds, as in 008 and 013.
--
--   connector_credentials                 one report per instance/name
--   connector_credential_request_counts   one count per instance/name/method/minute
--   connector_tenants                     one permanent Tenant per instance
--   connector_purges                      one pending/running/done record per instance
--   connector_purge_population            the saved Cutover Population while pending
--   connector_purge_conversations         the unfinished part of the fixed Purge Set
--
-- # Enforced by the schema
--
-- Primary keys make each of the identities above unique. Required names,
-- methods and states are nonempty; optional report strings are NULL or
-- nonempty. Request minutes are whole UTC minutes and counts are positive.
-- A refusal has both a timestamp and a positive population size, or neither.
-- A fixed set has both a timestamp and a nonnegative original count, or neither.
-- Population and unfinished-set rows reference their purge record and
-- conversation, and their conversation references belong to that instance.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: instance and Credential names
-- (duplicate_of included), poster IDs, Tenant IDs, needed scopes and
-- Credential states are validated before writes, without echoing rejected
-- values. Credential states and pending/running/done are application enums,
-- not CHECK enums: extending one must not require rebuilding a table (008).
-- There is no configured-instance table to reference. Report poster IDs
-- need not already have a posters row; reports can precede poster refresh.
-- Credential names are secrets-file keys, never credential values.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: report replacement is atomic with
-- the instance's cycle health write. Mid-cycle rate-limit and recovered-panic
-- writes keep reports. A Tenant is inserted once, and never changed or deleted.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: request counts only grow through
-- additive upserts. The same transaction prunes that instance's rows older
-- than the current UTC minute minus 59 minutes. Readers ignore old rows
-- even between flushes. No request is counted per conversation. These are
-- 013's accounting rules, now independently per Credential and method.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: creating pending and capturing every
-- then-stored conversation in connector_purge_population is one transaction,
-- before the first listing under this release. A restart never recaptures it.
-- Only that saved population minus an eligible, complete listing can become
-- the fixed Purge Set; conversations first recorded later never join it.
-- A candidate equal to the whole nonempty population is refused: pending
-- and all data stay, and refused_at/refused_population_size record the refusal.
-- A later eligible cycle evaluates again; there is no override.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: fixing the set atomically records
-- fixed_at, conversation_count and running (or done for an empty set),
-- inserts the unfinished set, deletes the population and clears the refusal.
-- The original count and fixed set never change. Each conversation's purge
-- removes its unfinished row and conversation in the same transaction after
-- removing its owned data. Once no unfinished row remains, done and
-- completed_at are recorded; an empty set records completion when fixed.
-- These lifecycle/atomicity rules and cross-table counts are enforced by
-- the purge writer, not triggers. The Cutover Purge is 008's one exception
-- to never deleting memberships/conversations; ordinary deselection still
-- keeps both, and done is permanent.
--
-- # Re-running
--
-- Every object is created IF NOT EXISTS and the retired tables are dropped
-- IF EXISTS. Reapplying the migration leaves the same schema and rows.

CREATE TABLE IF NOT EXISTS connector_credentials (
    instance      TEXT NOT NULL,
    credential    TEXT NOT NULL,
    state         TEXT NOT NULL,
    poster_id     TEXT,
    duplicate_of  TEXT,
    needed_scope  TEXT,
    PRIMARY KEY (instance, credential),
    CHECK (instance <> '' AND credential <> '' AND state <> ''),
    CHECK (poster_id IS NULL OR poster_id <> ''),
    CHECK (duplicate_of IS NULL OR duplicate_of <> ''),
    CHECK (needed_scope IS NULL OR needed_scope <> '')
);

CREATE TABLE IF NOT EXISTS connector_credential_request_counts (
    instance    TEXT    NOT NULL,
    credential  TEXT    NOT NULL,
    method      TEXT    NOT NULL,
    minute_at   INTEGER NOT NULL,
    count       INTEGER NOT NULL,
    PRIMARY KEY (instance, credential, method, minute_at),
    CHECK (instance <> '' AND credential <> '' AND method <> ''),
    CHECK (minute_at % 60 = 0),
    CHECK (count > 0)
);

CREATE TABLE IF NOT EXISTS connector_tenants (
    instance  TEXT    PRIMARY KEY NOT NULL,
    tenant_id TEXT    NOT NULL,
    bound_at  INTEGER NOT NULL,
    CHECK (instance <> '' AND tenant_id <> '')
);

CREATE TABLE IF NOT EXISTS connector_purges (
    instance                 TEXT    PRIMARY KEY NOT NULL,
    state                    TEXT    NOT NULL,
    refused_at               INTEGER,
    refused_population_size  INTEGER CHECK (refused_population_size > 0),
    fixed_at                 INTEGER,
    conversation_count       INTEGER CHECK (conversation_count >= 0),
    completed_at             INTEGER,
    CHECK (instance <> '' AND state <> ''),
    CHECK ((refused_at IS NULL) = (refused_population_size IS NULL)),
    CHECK ((fixed_at IS NULL) = (conversation_count IS NULL))
);

CREATE TABLE IF NOT EXISTS connector_purge_population (
    instance          TEXT NOT NULL REFERENCES connector_purges(instance),
    conversation_ref  TEXT NOT NULL REFERENCES conversations(ref),
    PRIMARY KEY (instance, conversation_ref),
    CHECK (instance <> ''),
    CHECK (substr(conversation_ref, 1, length(instance) + 1) = instance || ':')
);

CREATE TABLE IF NOT EXISTS connector_purge_conversations (
    instance          TEXT NOT NULL REFERENCES connector_purges(instance),
    conversation_ref  TEXT NOT NULL REFERENCES conversations(ref),
    PRIMARY KEY (instance, conversation_ref),
    CHECK (instance <> ''),
    CHECK (substr(conversation_ref, 1, length(instance) + 1) = instance || ':')
);

DROP TABLE IF EXISTS connector_request_counts;
DROP TABLE IF EXISTS connector_list_exclusions;
