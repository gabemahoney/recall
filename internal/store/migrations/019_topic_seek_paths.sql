-- Keep 018 immutable for databases that have already applied it. Rebuild its
-- two indexes with applicability guards: an owner equality proves owner_id
-- non-NULL, and the awaiting key-version range proves vector_key_version
-- non-NULL. Unqualified model/backlog queries prove neither and must retain
-- 015's model-range seeks instead of scanning a whole nonfailed index.
-- The owner guard excludes no stored rows; the Topic guard excludes only
-- unembedded rows, which can never be in the awaiting range. Index columns,
-- disjoint selection ranges and effective-position heap ordering are unchanged.
DROP INDEX IF EXISTS topic_values_nonfailed_by_owner_model;
CREATE INDEX IF NOT EXISTS topic_values_nonfailed_by_owner_model
    ON topic_values(owner_id, vector_model, value_number)
    WHERE failed = 0 AND owner_id IS NOT NULL;

DROP INDEX IF EXISTS topic_values_nonfailed_by_topic_model;
CREATE INDEX IF NOT EXISTS topic_values_nonfailed_by_topic_model
    ON topic_values(topic_id, vector_model, vector_key_version, position)
    WHERE failed = 0 AND vector_key_version IS NOT NULL;

-- Sparse state sets are sought by their actual state predicate, not scanned.
-- Retain 015's owner indexes for owner-only paths. Failed retries keep due-time
-- order; the separate phase index requires the latest-attempt range's non-NULL
-- proof, so it cannot displace the retries' due-time seek and introduce a sort.
-- These partial indexes add no entries for nonfailed and unmarked values.
CREATE INDEX IF NOT EXISTS topic_values_failed_by_state
    ON topic_values(failed, retry_due_ms, owner_id) WHERE failed = 1;
CREATE INDEX IF NOT EXISTS topic_values_failed_by_phase
    ON topic_values(failed, latest_attempt_phase, owner_id)
    WHERE failed = 1 AND latest_attempt_phase IS NOT NULL;
CREATE INDEX IF NOT EXISTS topic_values_removed_by_state
    ON topic_values(removed, owner_id) WHERE removed = 1;
CREATE INDEX IF NOT EXISTS topic_values_collapsed_by_state
    ON topic_values(collapsed, owner_id) WHERE collapsed = 1;

-- No table, row bytes or deliberately unenforced Topic constraint changes.
