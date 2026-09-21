-- 006_invocation_log.sql — rejected-invocation persistence (SR-1.1).
--
-- invocation_log records CLI and MCP invocations that recall REJECTED
-- before they ever became a query — parse failures, validation failures,
-- MCP dispatch/schema/handler rejections (SR-2.1). It is separate from
-- query_log by construction: a rejected invocation never minted a
-- request_id and produced no results, so this table carries neither a
-- request_id column nor any reference to query_log or items.
--
-- timestamp is unix seconds, caller-supplied, matching the
-- items.timestamp / query_log.timestamp convention (001, 005): no
-- application here uses sub-second resolution, so a plain INTEGER epoch
-- stays consistent across tables. The store never stamps time.Now() for
-- this table — the write path takes the timestamp verbatim.
--
-- Type latitude: surface, rejection_class, raw_input and error_text are
-- all TEXT — free-form strings and opaque payloads (raw_input is CLI
-- post-binary argv as a JSON array, or MCP verbatim raw arguments).
-- tool_name is TEXT and nullable: NULL for CLI rows, the MCP tool name
-- for MCP rows.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: no foreign keys. A rejected
-- invocation references nothing — it has no request_id and never reached
-- items — so there is no reference to enforce. This mirrors the
-- deliberately-unenforced item_id reference documented in 005's header.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: no uniqueness. Nothing about a
-- rejected invocation is unique (there is no request_id), and duplicate
-- rejections are expected and recorded as distinct rows. No UNIQUE
-- constraint anywhere on this table.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the surface and rejection_class
-- enums are NOT enforced by CHECK or by any DB-level constraint. surface
-- is only ever `cli` or `mcp` (never `rest` or `direct`), and
-- rejection_class is a closed five-value set (SR-2.1); both are stamped
-- as typed constants at the hook sites (SR-2.2) and enforced at the
-- application layer, not the schema. The columns carry only NOT NULL.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: retention/eviction is enforced at
-- the APPLICATION level in the write path, NOT by trigger or schema.
-- SR-1.1 names eviction explicitly among the deliberately-unenforced
-- constraints: the insert method deletes rows beyond a caller-supplied
-- cap oldest-first by ascending id inside the insert transaction (SR-6.2)
-- rather than a DB trigger. There is no index beyond the primary key —
-- eviction and read order both key on id, which the PK already orders.

------------------------------------------------------------------------
-- Invocation log (SR-1.1) — one row per rejected CLI/MCP invocation.
------------------------------------------------------------------------
CREATE TABLE invocation_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp       INTEGER NOT NULL,   -- unix seconds, caller-supplied
    surface         TEXT    NOT NULL,   -- cli | mcp (enum app-enforced)
    rejection_class TEXT    NOT NULL,   -- closed 5-value enum (app-enforced, SR-2.1)
    tool_name       TEXT,               -- nullable; NULL for CLI rows
    raw_input       TEXT    NOT NULL,   -- CLI argv JSON array | MCP verbatim args
    error_text      TEXT    NOT NULL    -- rejection error text
);
