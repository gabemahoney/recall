-- The background selector visits each owner's stored values once, in value
-- number order, including non-live rows awaiting purge. Unlike foreground
-- reads, this indexed read-only pass may exceed the ordinary read bound.
-- The explicit complete failed-state domain makes the selector opt into this
-- index. Other bounded Topic reads retain their established point/Topic plans.
CREATE INDEX IF NOT EXISTS topic_values_by_owner_number ON topic_values(owner_id, value_number)
    WHERE failed IN (0, 1);
