-- Restrict claims to one kind and status before walking FIFO order. The ID
-- suffix keeps equal-time claims deterministic, including with exclusions.
-- The kind prefix also covers per-kind grouped counts; capped counts can
-- check IDs from this index without reading queue payloads.
CREATE INDEX IF NOT EXISTS pending_work_kind_ready
    ON pending_work(kind, status, enqueued_at, id);
