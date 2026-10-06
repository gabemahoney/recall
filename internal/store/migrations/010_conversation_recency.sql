-- 010_conversation_recency.sql — restricted browse cost independent of
-- the visible population (SR-20, SR-12.4, SR-12.5).
--
-- One new index on items, one new table and three triggers on items. No
-- existing table, index or trigger is changed; every existing row keeps
-- its bytes.
--
--   items_by_conversation_recency  items in browse order (timestamp
--                      DESC, id DESC) within each (source, scope).
--   item_conversation_counts  the number of items per (source, scope),
--                      kept by the three triggers below.
--
-- # Why
--
-- A restricted read limits items to a set of conversations with one
-- (source, scope) IN predicate (store.ConversationRestriction). Before
-- this migration a restricted browse page read EVERY visible item
-- through items_by_scope_time, whose order within a conversation
-- (timestamp DESC, then rowid ascending) is not the browse order
-- (timestamp DESC, id DESC), and sorted them all to keep the newest k;
-- the browse total_matching counted every visible index entry. Both
-- grew with the visible population, while the open browse reads k rows
-- of items_by_time and counts the table in one b-tree walk.
--
--   • items_by_conversation_recency matches the browse order exactly
--     within each conversation, so SQLite's ORDER BY ... LIMIT over an
--     IN on (source, scope) stops reading each conversation once its
--     next row can no longer enter the page: a restricted page reads at
--     most k index entries per visible conversation, whatever its size.
--     The index carries id, so the page's IDs are chosen from the index
--     alone (store.ListItems) and only the k chosen rows are read.
--   • item_conversation_counts answers a restricted total_matching
--     without a time or author predicate with one row per visible
--     conversation (store.CountItems), instead of one index entry per
--     visible item.
--
-- The open (unrestricted) statements are unchanged; their plans keep
-- items_by_time and the table count.
--
-- # The counts
--
-- One row per (source, scope) that has at least one item with a
-- non-NULL scope; n is that conversation's item count. The migration
-- fills it from the items present, and the triggers keep it equal to
-- SELECT COUNT(*) FROM items WHERE source = ? AND scope = ? in the same
-- transaction as every insert, delete and source/scope change. A row
-- is deleted when its count reaches zero, so a forgotten conversation
-- leaves no row behind. Items whose scope is NULL belong to no
-- conversation (a restriction never matches them) and are not counted.
--
-- # Enforced by the schema
--
--   • (source, scope) is the PRIMARY KEY: one count per conversation.
--   • n > 0: an emptied conversation's row is deleted, never kept at 0.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: items rows are never written with
-- INSERT OR REPLACE (or any REPLACE conflict resolution). A REPLACE
-- deletes the conflicting row without firing DELETE triggers unless
-- recursive_triggers is on, which would leave its count behind. The
-- store inserts items with a plain INSERT (insertItemTx) and removes
-- them with DELETE (propagate), both of which fire the triggers.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: nothing writes
-- item_conversation_counts except these triggers and this migration's
-- fill.
--
-- # Re-running
--
-- Every object is created IF NOT EXISTS and the fill sets each count to
-- the items present, so running this migration again over its own
-- objects (a database whose user_version was set back below 10) leaves
-- the same schema and the same counts.

------------------------------------------------------------------------
-- Browse order within a conversation
------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS items_by_conversation_recency
    ON items(source, scope, timestamp DESC, id DESC);

------------------------------------------------------------------------
-- Item count per conversation
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS item_conversation_counts (
    source  TEXT    NOT NULL,
    scope   TEXT    NOT NULL,
    n       INTEGER NOT NULL CHECK (n > 0),
    PRIMARY KEY (source, scope)
);

INSERT INTO item_conversation_counts (source, scope, n)
SELECT source, scope, COUNT(*)
FROM items
WHERE scope IS NOT NULL
GROUP BY source, scope
ON CONFLICT (source, scope) DO UPDATE SET n = excluded.n;

CREATE TRIGGER IF NOT EXISTS items_conversation_count_insert
AFTER INSERT ON items
FOR EACH ROW
WHEN NEW.scope IS NOT NULL
BEGIN
    INSERT INTO item_conversation_counts (source, scope, n)
    VALUES (NEW.source, NEW.scope, 1)
    ON CONFLICT (source, scope) DO UPDATE SET n = n + 1;
END;

CREATE TRIGGER IF NOT EXISTS items_conversation_count_delete
AFTER DELETE ON items
FOR EACH ROW
WHEN OLD.scope IS NOT NULL
BEGIN
    DELETE FROM item_conversation_counts
    WHERE source = OLD.source AND scope = OLD.scope AND n = 1;
    UPDATE item_conversation_counts SET n = n - 1
    WHERE source = OLD.source AND scope = OLD.scope;
END;

CREATE TRIGGER IF NOT EXISTS items_conversation_count_update
AFTER UPDATE OF source, scope ON items
FOR EACH ROW
WHEN OLD.source IS NOT NEW.source OR OLD.scope IS NOT NEW.scope
BEGIN
    DELETE FROM item_conversation_counts
    WHERE OLD.scope IS NOT NULL
      AND source = OLD.source AND scope = OLD.scope AND n = 1;
    UPDATE item_conversation_counts SET n = n - 1
    WHERE OLD.scope IS NOT NULL
      AND source = OLD.source AND scope = OLD.scope;
    INSERT INTO item_conversation_counts (source, scope, n)
    SELECT NEW.source, NEW.scope, 1
    WHERE NEW.scope IS NOT NULL
    ON CONFLICT (source, scope) DO UPDATE SET n = n + 1;
END;
