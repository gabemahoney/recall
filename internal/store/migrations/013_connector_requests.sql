-- 013_connector_requests.sql — per-instance, per-method request
-- accounting and the rate-limited mark of connector health (SR-5.2,
-- SR-4.3, SR-14.3, SR-2.1, SR-2.2).
--
-- Two new tables. No existing table, index or trigger is changed; every
-- existing row keeps its bytes. (The rate-limited mark is a table of its
-- own rather than a column added to connector_health, so this migration
-- stays re-runnable over its own objects and 008's table is untouched.)
--
--   connector_request_counts  one row per (instance, method, minute) in
--                             which the instance sent at least one
--                             request with that method: the number of
--                             requests sent. Nothing is kept per
--                             conversation.
--   connector_rate_limits     one row per instance that is being rate
--                             limited: from the first rate limit a cycle
--                             meets until a cycle completes without one.
--                             No row: not limited.
--
-- # Why
--
-- Status shows, for admin only, each instance's requests per source
-- method in the last 60 minutes and the busiest single minute among
-- them (SR-5.2, SR-14.2), and every caller sees whether the instance is
-- being rate limited (SR-4.3). Both come from durable state that serve
-- writes, so the CLI and MCP agree (SR-14.3), and the counts survive a
-- restart. Rows are source-neutral: `method` is whatever the connector
-- names a request kind (for a web API, the method called).
--
--   minute_at      the start of the UTC minute the requests were sent
--                  in, unix seconds (the repo convention): always a
--                  whole minute.
--   count          the number of requests sent in that minute, at least 1.
--   limited_since  when the instance's current rate limit was first
--                  recorded, unix seconds.
--
-- The last-60-minutes total of a method at time t is the sum of its
-- rows whose minute_at is at or after the start of t's minute minus 59
-- minutes (the current minute and the 59 before it); the busiest single
-- minute is the largest count among those rows. Status computes both
-- when it is read, so they age without a write.
--
-- # Enforced by the schema
--
--   • (instance, method, minute_at) is the PRIMARY KEY: one row per
--     instance, method and minute.
--   • instance and method are never empty; minute_at is a whole minute;
--     count is at least 1.
--   • connector_rate_limits.instance is the PRIMARY KEY: at most one row
--     per instance.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: instance (in both tables) is a
-- valid instance name (SR-1.1) of a configured instance. The store checks
-- the name on every write; nothing references a table of instances
-- (there is none; connector_health is not referenced either, since a
-- rate limit can be recorded before the instance's first health row), so
-- a foreign key is not possible.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a row's count only grows. The
-- store's one write path (store.AddRequestCounts) adds a flush's counts
-- to the stored row (INSERT ... ON CONFLICT DO UPDATE SET count = count
-- + excluded.count); no path lowers or replaces a count. A CHECK cannot
-- compare a row with its previous value.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: rows older than the 60-minute
-- window are deleted. The same write path prunes, in the same
-- transaction, every row of the instance whose minute_at is before the
-- window at the time of the flush. Between flushes (for example while
-- serve is stopped) older rows remain; readers ignore them. The table
-- therefore holds at most about 61 rows per method per instance.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: no column names a conversation, and
-- no request is ever counted per conversation (SR-5.2). The connector
-- contract's count (ingest.RequestCount) has no conversation field.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a connector_rate_limits row is
-- written only with the instance's health (store.UpdateConnectorHealth,
-- in the same transaction), by the cycle runner through core: inserted
-- at the first rate limit a cycle meets (at once, mid-cycle) and kept at
-- the end of a cycle that met one, deleted at the end of a cycle that
-- met none. An existing row is never replaced, so limited_since stays
-- the start of the current limit.
--
-- # Re-running
--
-- Every object is created IF NOT EXISTS, so running this migration
-- again over its own objects (a database whose user_version was set
-- back below 13) leaves the same schema and rows.

CREATE TABLE IF NOT EXISTS connector_rate_limits (
    instance       TEXT    PRIMARY KEY NOT NULL,
    limited_since  INTEGER NOT NULL,   -- unix seconds
    CHECK (instance <> '')
);

CREATE TABLE IF NOT EXISTS connector_request_counts (
    instance   TEXT    NOT NULL,
    method     TEXT    NOT NULL,
    minute_at  INTEGER NOT NULL,   -- unix seconds, start of a UTC minute
    count      INTEGER NOT NULL,
    PRIMARY KEY (instance, method, minute_at),
    CHECK (instance <> ''),
    CHECK (method <> ''),
    CHECK (minute_at % 60 = 0),
    CHECK (count > 0)
);
