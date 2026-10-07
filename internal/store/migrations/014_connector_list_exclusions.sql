-- 014_connector_list_exclusions.sql — the posters behind an instance's
-- list warning in connector health (SR-5.3, SR-14.2, SR-14.3, SR-2.1).
--
-- One new table. No existing table, index or trigger is changed; every
-- existing row keeps its bytes. (Like 013's rate-limited mark, the
-- posters are a table of their own rather than columns added to
-- connector_health, so this migration stays re-runnable over its own
-- objects and 008's table is untouched.)
--
--   connector_list_exclusions  one row per poster the instance's last
--                              successful conversation listing left out
--                              only because an operator-configured list
--                              does not name it, though its conversation
--                              would otherwise be included. No row: no
--                              warning.
--
-- # Why
--
-- Status warns, in per-instance health, when an operator list leaves
-- out a partner whose conversation would otherwise be included: every
-- caller sees the warning and the number of posters it concerns, and
-- only admin sees their poster IDs (SR-14.2), because naming them would
-- reveal that those conversations exist. Health comes from durable state
-- that serve writes, so the CLI and MCP agree (SR-14.3). Rows are
-- source-neutral: which list, and why a partner would otherwise qualify,
-- is the connector's.
--
--   poster_id  the poster ID (SR-1.2, `<instance>:<native>`), composed by
--              core from the native ID the connector reported.
--
-- # Enforced by the schema
--
--   • (instance, poster_id) is the PRIMARY KEY: a poster is listed once
--     per instance.
--   • instance is never empty, and poster_id is one of the instance's
--     poster IDs: it starts with the instance name and ':' and has a
--     native part after it.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: instance is a valid instance name
-- (SR-1.1) of a configured instance, and poster_id's native part is a
-- well-formed native ID. The store checks both on every write
-- (ident.ParsePosterID). Nothing references a table of instances (there
-- is none), so a foreign key is not possible.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: poster_id references no posters
-- row. Recording the warning creates no poster, conversation or
-- membership record (SR-7.1): a partner whose conversation was never
-- included is usually not a poster recall knows, so a foreign key to
-- posters is deliberately absent.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: an instance's rows are written
-- only with its health (store.UpdateConnectorHealth, in the same
-- transaction), by the cycle runner through core, and only after a cycle
-- whose conversation listing succeeded: the write replaces every row of
-- the instance with the cycle's set (none clears them). A cycle whose
-- listing failed, or that did not list, keeps the rows as they were.
--
-- # Re-running
--
-- Every object is created IF NOT EXISTS, so running this migration
-- again over its own objects (a database whose user_version was set
-- back below 14) leaves the same schema and rows.

CREATE TABLE IF NOT EXISTS connector_list_exclusions (
    instance   TEXT NOT NULL,
    poster_id  TEXT NOT NULL,
    PRIMARY KEY (instance, poster_id),
    CHECK (instance <> ''),
    CHECK (length(poster_id) > length(instance) + 1),
    CHECK (substr(poster_id, 1, length(instance) + 1) = instance || ':')
);
