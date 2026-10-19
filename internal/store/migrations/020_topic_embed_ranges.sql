-- Model/outcome seeks let upgrade priority checks skip the old backlog and
-- let backlog selection stop at an ordered prefix. Both remain owner-scoped.
-- Owner equality proves the non-NULL guard; unqualified model queries cannot
-- use this index and retain their model-range seeks instead of full scans.
CREATE INDEX IF NOT EXISTS topic_values_nonfailed_by_owner_model_outcome
    ON topic_values(owner_id, vector_model, first_outcome_phase, value_number)
    WHERE failed = 0 AND owner_id IS NOT NULL;
