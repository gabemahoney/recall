-- 012_thread_state.sql — per-root thread state of connector conversations
-- (SR-2.2, SR-5.4, SR-2.1).
--
-- One new table and one new index on it. No existing table, index or
-- trigger is changed; every existing row keeps its bytes.
--
--   connector_thread_state  one row per (conversation, thread root)
--                           inside the connector's thread-reply
--                           horizon: the latest reply recall has fetched
--                           in that thread (the root's mark).
--
-- # Why
--
-- A connector that polls threads re-reads the newest part of a
-- conversation every cycle and fetches the replies of a thread only
-- when the source says the thread moved past what recall fetched. That "what recall fetched" must survive a restart, so it is
-- stored per root. The rows are source-neutral: IDs are the native
-- message IDs of one conversation and only the times are compared.
--
-- Rows are keyed by the conversation reference `<instance>:<native-
-- conversation-id>` (SR-1.3), which carries the instance, and the root's
-- native message ID, as 008 keys per-conversation state.
--
--   root_at          the root's time, UTC unix seconds (the repo
--                    convention). Thread state is read by a root-time
--                    range and pruned by it.
--   latest_reply_id  the native message ID of the latest reply fetched,
--                    which may be a reply the connector skips (it is
--                    fetched but never stored), or the latest reply the
--                    source reported for a thread whose replies up to
--                    it no longer exist.
--   latest_reply_ns  that reply's time, UTC unix NANOSECONDS: the mark's
--                    order. Several replies can share one second, so
--                    seconds cannot order marks.
--
-- # Enforced by the schema
--
--   • (conversation_ref, root_id) is the PRIMARY KEY: one mark per root.
--   • conversation_ref references conversations(ref).
--   • root_id and latest_reply_id are never empty.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a mark only moves forward. The
-- store's one write path (store.AdvanceThreadMark and the ingest-page
-- write) upserts a root's row only when the new latest_reply_ns is
-- greater than the stored one; an older or equal mark changes nothing.
-- A CHECK cannot compare a row with its previous value.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a mark never passes a reply that
-- recall has not stored. The connector never writes marks itself: it
-- returns them with a page, and the cycle runner records them, with the
-- page's cursor and in one transaction, only after every message of the
-- page is stored (a page the ingest gate refuses records none). Replies
-- the connector skips are never stored, so a mark may name one; so may
-- it name a reply the source reports but no longer serves.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: rows exist only for roots inside
-- the connector's thread-reply horizon (SR-5.4). The connector asks for
-- marks only for such roots and prunes the rows of roots that have
-- left it (store.PruneThreadMarks). Pruning deletes thread state only,
-- never an item, and a pruned root's later replies are not tracked
-- (the documented horizon gap).
--
-- DELIBERATELY UNENFORCED CONSTRAINT: root_at, root_id and the reply
-- columns describe messages of the conversation the row names; the
-- schema cannot check that against items (a root may be a skipped
-- message, and items has no foreign key to conversations, 008).
--
-- Rows are never deleted except by pruning; a conversation is never
-- deleted (008), so the foreign key never blocks anything.
--
-- # Re-running
--
-- Every object is created IF NOT EXISTS, so running this migration
-- again over its own objects (a database whose user_version was set
-- back below 12) leaves the same schema and rows.

CREATE TABLE IF NOT EXISTS connector_thread_state (
    conversation_ref  TEXT    NOT NULL REFERENCES conversations(ref),
    root_id           TEXT    NOT NULL,   -- native message ID of the root
    root_at           INTEGER NOT NULL,   -- unix seconds
    latest_reply_id   TEXT    NOT NULL,   -- native message ID of the latest reply fetched
    latest_reply_ns   INTEGER NOT NULL,   -- unix nanoseconds: the mark's order
    PRIMARY KEY (conversation_ref, root_id),
    CHECK (root_id <> ''),
    CHECK (latest_reply_id <> '')
);

-- The marks of a conversation's roots in a root-time range, and the
-- roots older than a bound (pruning).
CREATE INDEX IF NOT EXISTS connector_thread_state_by_root_time
    ON connector_thread_state(conversation_ref, root_at);
