-- Disjoint ordinary-work ranges keep the background selector within one
-- visit per stored value, including exclusions. Nonfailed noncurrent-model
-- values use owner/model ranges; failures use 015's owner partial index.
-- Current-model key-change values use the same narrow Topic/model/key-version
-- path as 015, restricted to nonfailed rows so failures are not read twice.
-- Migration 017's owner-number stream remains the backlog/phase-check path.
CREATE INDEX IF NOT EXISTS topic_values_nonfailed_by_owner_model
    ON topic_values(owner_id, vector_model, value_number) WHERE failed = 0;

CREATE INDEX IF NOT EXISTS topic_values_nonfailed_by_topic_model
    ON topic_values(topic_id, vector_model, vector_key_version, position) WHERE failed = 0;
