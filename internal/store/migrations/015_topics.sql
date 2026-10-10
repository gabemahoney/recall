-- 015_topics.sql — the Topic store: owners, Topics, keys, values, stages,
-- the Topic vector table, the Topic embedding state, batch spacing and
-- the key-version counter (SR-2.1, SR-2.4, SR-6.3, SR-8.1, SR-8.3,
-- SR-8.4, SR-10.6, SR-10.7, SR-11.1, SR-15.1; Resolutions 25 and 41).
--
-- Nine new objects, their indexes and three seeded records. No existing
-- table, index, trigger or row is changed; every existing row keeps its
-- bytes. No message path reads or writes any object created here.
--
--   topic_owners               one row per owner (a caller identity
--                              such as work:U0EXAMPLE01) that has ever
--                              written a Topic: identity, usage
--                              counters, Topic counter, internal owner
--                              number, write lease, awaiting-purge count.
--   topics                     one row per Topic: owner, owner-local
--                              number, state (live, staged, deleted,
--                              merged), merge target and offset, key
--                              version, position counter, live value
--                              count and bytes.
--   topic_keys                 one row per key of a live or staged
--                              Topic: written form, folded form, place
--                              in key order, byte length.
--   topic_values               one row per stored value: exact bytes,
--                              length, hash, stored Topic and position,
--                              value number, stage marks and embedding
--                              facts.
--   topic_stages               one row per staged write: kind, the
--                              Topics it acts on, state and the deltas
--                              its publish applies.
--   topic_vectors              vec0 virtual table: one vector per
--                              (value, model).
--   topic_embedding_state      the one Topic embedding state record.
--   topic_batch_spacing        the one batch-spacing record.
--   topic_key_version_counter  the one key-version counter.
--
-- Each owner's two FTS5 lexical indexes (SR-2.2) are not created here:
-- the store creates them at run time in the transaction that creates the
-- owner record, named only from the internal owner number.
--
-- # Why
--
-- Topics are a private key/values store each owner keeps in recall.db,
-- apart from message data (SR-2.1). Every Topic transaction is bounded
-- (SR-8.1): it changes at most 1,000 value, lexical-index and vector
-- rows plus bookkeeping rows, and reads every set it needs through an
-- index. So the schema keeps every figure a write needs as a counter on
-- a bookkeeping row (usage, live counts and bytes, the awaiting-purge
-- count), keeps every per-value fact on the value row (stage marks,
-- embedding state, retry facts), and gives every access path an index
-- (listed below). This migration is never edited once merged; a later
-- need takes a new forward migration.
--
-- # The facts and their columns
--
-- topic_owners
--   owner_id          the internal owner number: INTEGER PRIMARY KEY
--                     AUTOINCREMENT, so never reused; never exposed. The
--                     owner's lexical indexes are named from it alone.
--   owner             the owner identity, unique, compared bytewise
--                     (BINARY collation), so the owners keyset sorts
--                     bytewise (SR-1.5).
--   topics_used, values_used, bytes_used
--                     the usage counters: live Topics, live values, and
--                     storage bytes (live values' bytes plus every key
--                     of every live Topic, SR-3.5). Changed only in
--                     visible commits.
--   topic_counter     the last owner-local Topic number handed out (0:
--                     none). The next Topic takes topic_counter + 1.
--   lease_stage_id, lease_expires_ms
--                     the write lease (SR-8.3): its holder, the stage of
--                     the staged write holding it, and its expiry. Both
--                     set (held) or both NULL (free).
--   awaiting_purge    the awaiting-purge count: the number of the
--                     owner's once-live value rows awaiting purge. It
--                     stands for SR-2.1's fact "whether any of its values
--                     that are no longer live still has a vector", read
--                     without scanning: 0 means none. It may over-state
--                     that fact (a row awaiting purge may have no vector),
--                     never under-state it.
--
-- topics
--   topic_id          the internal Topic id: AUTOINCREMENT, never reused.
--   owner_id          the owner.
--   topic_number      the owner-local Topic number, from the owner's
--                     topic_counter, unique per owner, never reused
--                     within it. Cursors carry it (SR-9.3).
--   state             'live', 'staged' (created by an add that has not
--                     published), 'deleted', or 'merged' (merged into
--                     another Topic of the same owner).
--   merged_into, merge_offset
--                     set exactly when state is 'merged': the into-Topic
--                     and that merge's position offset (the into-Topic's
--                     position_counter at the merge's visible commit).
--   key_version       the Topic's key version (SR-10.6), from the
--                     key-version counter.
--   position_counter  the next unused position: every position stored
--                     under the Topic, or reserved for a Topic merged into
--                     it, is below it. New values take positions from it
--                     and advance it; a merge advances the into-Topic's by
--                     the from-Topic's counter (SR-2.5).
--   live_values, live_bytes
--                     the Topic's live value count and the live values'
--                     bytes, changed only in visible commits.
--
-- topic_keys
--   topic_id, owner_id  the key's Topic and owner.
--   written           the written form (SR-3.1).
--   folded            the folded form, unique per owner, compared bytewise
--                     (BINARY collation: on UTF-8 text byte order is
--                     code-point order, SR-5.9).
--   place             the key's place in key order (the place rule below).
--   key_bytes         the written form's UTF-8 byte length.
--
-- topic_values
--   value_number      the internal value number: INTEGER PRIMARY KEY
--                     AUTOINCREMENT, so it comes from one counter (the
--                     table's sqlite_sequence entry, the value-number
--                     counter) and is never reused, even after the
--                     highest row is deleted. Never exposed. The derived
--                     vector key depends on it, so a move re-stores a
--                     value by UPDATE, never by delete and insert.
--   owner_id          the owner.
--   topic_id          the stored Topic.
--   position          the stored position, unique within the stored Topic.
--   bytes             the exact bytes, as a BLOB (kept byte for byte).
--   byte_length       the bytes' length.
--   hash              the 64-bit hash of the bytes, a signed 64-bit integer.
--   staged_by         the stage that staged the value; NULL for a value
--                     written by a visible commit.
--   removed, removed_by
--                     removed (0 or 1), and the remove stage that marked
--                     it when a staged remove did (NULL when a remove's
--                     visible commit marked it).
--   collapsed, collapsed_by
--                     collapsed by a merge (0 or 1), and the merge stage
--                     that marked it when a staged merge did.
--   vector_model, vector_key_version
--                     the model and key version of the value's current
--                     vector, both set or both NULL (no vector recorded).
--   failed            in the failed state (0 or 1).
--   charged_failures  consecutive charged failures (SR-10.7): set to 0 by
--                     every vector written for the value, raised by 1 by
--                     every charged failure; the third puts the value in
--                     the failed state. A refusal leaves it as it is.
--   failed_retries    the failed retries since the value last entered the
--                     failed state: 0 when it enters it (by a refusal or
--                     by a third charged failure), raised by 1 by every
--                     further attempt that leaves it failed, set to 0 when
--                     it leaves it. The next retry is due min(2 ^
--                     failed_retries, 30) minutes after the attempt that
--                     failed (1, 2, 4, 8, 16, then 30), so the row alone
--                     gives the next due time after a restart.
--   retry_due_ms      when the failed value's next retry is due.
--   first_outcome_phase
--                     the phase number of the value's first embedding
--                     outcome (its first vector or first entry to the
--                     failed state); NULL before it. Cleared with the
--                     vector record when the value is not failed
--                     (SR-11.2, SR-11.5).
--   latest_attempt_phase
--                     the phase number of the value's latest embedding
--                     attempt; NULL before its first.
--
-- topic_stages
--   stage_id          AUTOINCREMENT, never reused, so a stale mark or lease
--                     can never point at a later stage.
--   owner_id          the owner.
--   kind              'add', 'remove', 'merge' or 'alias_add'.
--   state             'staging', 'published' or 'abandoned'.
--   topic_id          the Topic it acts on (a merge's into-Topic); NULL
--                     until the staged write has resolved or created it.
--   from_topic_id     a merge's from-Topic; NULL for every other kind.
--   owner_delta_topics, owner_delta_values, owner_delta_bytes
--                     the changes its publish adds to the owner's usage
--                     counters.
--   owner_delta_awaiting_purge
--                     what its publish adds to the owner's awaiting-purge
--                     count: the once-live values it leaves to clean-up.
--   topic_delta_values, topic_delta_bytes
--                     what its publish adds to topic_id's live count and
--                     bytes.
--   from_topic_delta_values, from_topic_delta_bytes
--                     what its publish adds to from_topic_id's live count
--                     and bytes.
--   Staging batches accumulate every delta that publish cannot recompute
--   from bookkeeping rows alone: an add's new values' count and bytes; a
--   remove's marked values' count and bytes and its awaiting-purge raise;
--   a merge's collapsed values' count and bytes (the negated
--   owner_delta_values and owner_delta_bytes) and its awaiting-purge raise
--   (the collapsed count). Publish applies each delta once, in the visible
--   commit that marks the stage published.
--
-- topic_vectors (vec0, sqlite-vec v0.1.6)
--   vector_key        TEXT PRIMARY KEY, derived from the value number and
--                     the model (the contract below).
--   owner             partition key (vec0's partition00): the owner
--                     identity, topic_owners.owner.
--   model_id          partition key (partition01): the model that made
--                     the vector.
--   embedding         float[1024], store.EmbeddingDim, with the same
--                     element type and distance metric (vec0's default,
--                     L2) as the embeddings table (002).
--   No chunk-size option, so a chunk keeps vec0's 1,024 slots (SR-8.4).
--   No metadata or auxiliary column (the value row records the vector's
--   model and key version), so vec0 keeps the table in exactly four
--   shadow tables: topic_vectors_info, topic_vectors_chunks,
--   topic_vectors_rowids and topic_vectors_vector_chunks00 (SR-8.4).
--
-- topic_embedding_state (one row, id = 1)
--   current_model     the current Topic model; NULL: none recorded yet
--                     (Resolution 25).
--   phase             'steady', 'message_upgrade' or 'topic_reembed' (the
--                     Topic re-embed phase).
--   phase_number      the phase number; 0 at seed.
--   upgrade_start_number
--                     the phase number at which the current upgrade
--                     began; NULL until the first upgrade. Backlog members
--                     are the live values whose first_outcome_phase is
--                     below it, during the message upgrade and the phase.
--   model_list        the model list, a JSON array of model ids (text):
--                     the models whose Topic vectors may still exist
--                     besides the current one. Kept inside the record so
--                     the record stays one bookkeeping row (SR-8.1).
--   stale_vector_model
--                     the stale-vector note: NULL (no note) or the
--                     current Topic model, which the note always concerns
--                     (SR-11.2).
--   deletion_pass_progress, stale_pass_progress
--                     the vector-deletion pass's and the stale-vector
--                     pass's progress: the highest value_number the pass
--                     has covered, the passes reading value rows in
--                     value-number order; NULL: no progress.
--
-- topic_batch_spacing (one row, id = 1)
--   last_end_ms       when the latest Topic batch transaction ended
--                     (SR-8.1); NULL: none yet.
--
-- topic_key_version_counter (one row, id = 1)
--   last_value        the last key version handed out (0: none). The next
--                     key version is last_value + 1, so the first is 1.
--
-- # Times
--
-- Every time column (lease_expires_ms, retry_due_ms, last_end_ms) is a
-- wall-clock time in UTC unix MILLISECONDS, comparable across processes.
-- Batch spacing (150 ms) and the lease (30 s) need better than the repo's
-- seconds. The wall clock can step; SR-8.1 and SR-8.3 say how a time in
-- the future is read. No other time is stored.
--
-- # The key-place rule (SR-3.3)
--
-- A Topic's keys are ordered by ascending place, and the key at place 0
-- is the display key. Places are unique within a Topic and may have
-- gaps. Every key-order change is a set statement that can never meet a
-- transient UNIQUE (topic_id, place) failure, though SQLite checks
-- UNIQUE row by row inside an UPDATE:
--   • a Topic's first key takes place 0;
--   • an alias add appends its keys at the Topic's highest place + 1,
--     + 2, and so on, in call order;
--   • removing keys deletes their rows; when the display key is among
--     them, the remaining key with the lowest place is then set to place
--     0 (one row; place 0 is free);
--   • a merge moves the from-Topic's keys to the into-Topic with place +
--     (the into-Topic's highest place + 1), keeping their order after
--     the into-Topic's keys; distinct places stay distinct and none meets
--     an into-Topic place, so the display key stays the into-Topic's.
-- So the display key is found by the indexed predicate place = 0
-- (topic_keys_display), which the list keyset uses.
--
-- # Enforced by the schema
--
--   • Foreign keys (ON for every store connection): every Topic, key,
--     value and stage row references its owner; keys and values their
--     (stored) Topic; a merged Topic its into-Topic; a stage its Topics;
--     values their staging, removing and collapsing stages; the lease its
--     holder stage. No foreign key has an ON DELETE or ON UPDATE action,
--     and no trigger is defined on any table here: a Topic transaction
--     changes only the rows its own statements change, so the row budget
--     and the transaction record (SR-8.1, SR-8.5) see every row. A parent
--     row is therefore deleted only after every row referencing it.
--   • Every foreign key whose parent rows a Topic path deletes (Topics
--     and stages, which clean-up deletes) has an index that an equality
--     on the referencing column alone can use: a full index, or a partial
--     index whose only condition is that the column is set. Owner records
--     are never deleted, so the references to topic_owners carry no index.
--   • topic_owners: owner unique, non-empty text; owner_id never reused;
--     every counter non-negative (default 0); lease holder and expiry
--     both set or both NULL.
--   • topics: (owner_id, topic_number) unique, topic_number positive;
--     state one of the four; merged_into and merge_offset set exactly
--     when state is 'merged', a Topic never merged into itself;
--     key_version positive; position_counter, live_values and live_bytes
--     non-negative; a live Topic's key_version unique among live Topics.
--   • topic_keys: written and folded non-empty text; (owner_id, folded)
--     unique; (topic_id, place) unique, place non-negative; key_bytes
--     positive and equal to the written form's UTF-8 byte length.
--   • topic_values: bytes a non-empty BLOB without a 0x00 byte;
--     byte_length equal to its length; hash an integer; (topic_id,
--     position) unique, position non-negative; removed, collapsed and
--     failed 0 or 1; removed_by and collapsed_by set only on a removed
--     or collapsed row; vector_model and vector_key_version both set or
--     both NULL, the model non-empty text, the version positive;
--     charged_failures and failed_retries non-negative (default 0); a
--     failed value has a retry due time; phase numbers non-negative.
--   • topic_stages: kind and state from their sets; from_topic_id only
--     on a merge, never equal to topic_id; owner_delta_awaiting_purge
--     non-negative.
--   • topic_embedding_state, topic_batch_spacing,
--     topic_key_version_counter: exactly one row each (id = 1).
--     current_model NULL or non-empty text; phase one of the three, and
--     outside 'steady' a current model and a start number are set;
--     phase_number non-negative and never below upgrade_start_number;
--     model_list a JSON array; the note NULL or equal to current_model
--     (so never set while no model is current);
--     pass progress non-negative; last_end_ms and last_value
--     non-negative.
--
-- # Indexes and the access paths they serve
--
-- A partial index serves a query only when the query's WHERE clause
-- repeats the index's condition, so each condition below must appear in
-- the query. "Cross-owner" paths read without an owner prefix (SR-2.3:
-- worker selection, clean-up, the sweep, the passes, the phase-end check,
-- admin's owners and totals); every owner-scoped path leads with the
-- owner, directly or through the owner's Topics. An owner-scoped
-- statement that reaches value rows through the owner's Topics joins
-- them with CROSS JOIN, Topics first (FROM topics CROSS JOIN
-- topic_values): without statistics SQLite would otherwise drive it from
-- the cross-owner topic_values_by_model and read other owners' entries.
-- A path through an outstanding merge reaches the from-Topic's rows by
-- topics_by_merged_into, then by stored Topic.
--
-- topic_owners
--   UNIQUE (owner)              the owner record by identity.
--   PRIMARY KEY (owner_id)      the owner record by owner number.
--   topic_owners_with_topics    (owner) WHERE topics_used > 0: the owners
--                               keyset, owners with at least one live
--                               Topic by identity, after a given identity.
--   topic_owners_by_lease_expiry
--                               (lease_expires_ms) WHERE lease_expires_ms
--                               IS NOT NULL: the expired-lease sweep
--                               (expiry passed, or more than two lease
--                               periods ahead).
--   topic_owners_by_lease_stage (lease_stage_id) WHERE lease_stage_id IS
--                               NOT NULL: the lease holder's foreign key.
--
-- topics
--   UNIQUE (owner_id, topic_number)
--                               the Topic by owner and owner-local number
--                               (the get keyset); an owner's Topics (its
--                               status figures and semantic candidates,
--                               through topic_values_by_topic_model).
--   topics_by_merged_into       (merged_into) WHERE merged_into IS NOT
--                               NULL: the into-Topic's foreign key; merges
--                               awaiting their move into a given Topic;
--                               merged-away Topics with rows left (clean-
--                               up). A merge out of a Topic is the Topic's
--                               own row (state 'merged').
--   topics_deleted              (owner_id) WHERE state = 'deleted':
--                               deleted Topics with rows left (clean-up).
--   topics_live_by_key_version  UNIQUE (key_version) WHERE state = 'live':
--                               live Topics in the order their keys
--                               changed (the worker's awaiting-re-embedding
--                               tier; admin's awaiting total).
--
-- topic_keys
--   UNIQUE (owner_id, folded)   folded-key lookups.
--   UNIQUE (topic_id, place)    a Topic's keys in key order (get and list
--                               aliases, the embedding text, key
--                               documents, alias remove); the key's Topic
--                               foreign key.
--   topic_keys_display          (owner_id, folded, topic_id) WHERE place =
--                               0: the list keyset, an owner's Topics by
--                               folded display key after a given one.
--
-- topic_values
--   PRIMARY KEY (value_number)  the vector-deletion and stale-vector
--                               passes, in value-number order from their
--                               progress.
--   UNIQUE (topic_id, position) the get keyset (positions within a stored
--                               Topic, and within a Topic merged into it
--                               whose move is outstanding); values by
--                               stored Topic (clean-up, moves); the stored
--                               Topic's foreign key.
--   topic_values_by_hash        (topic_id, hash): by-bytes lookups.
--   topic_values_by_length      (topic_id, byte_length): the largest live
--                               value, read from the largest down.
--   topic_values_by_topic_model (topic_id, vector_model,
--                               vector_key_version, position): a Topic's
--                               values by recorded model, then by the key
--                               version of their vector. The (topic_id,
--                               vector_model) prefix serves a Topic's
--                               values with or without a current-model
--                               vector (semantic candidates and the
--                               not-yet-searchable count, within one Topic
--                               and, through the owner's Topics, across
--                               them) and an owner's pending figure. The
--                               (topic_id, vector_model,
--                               vector_key_version) range serves values
--                               awaiting re-embedding (vector_key_version
--                               below the Topic's key_version): the
--                               worker's awaiting tier, which reads the
--                               live Topics through
--                               topics_live_by_key_version and, per Topic,
--                               only its awaiting values, sorting them by
--                               position in a temporary B-tree (the right
--                               part of the ORDER BY); an owner's
--                               awaiting-re-embedding figure and admin's
--                               awaiting total, counted from the same
--                               range. SQLite 3.47 prints the per-Topic
--                               sort as USE TEMP B-TREE FOR LAST TERM OF
--                               ORDER BY. The awaiting-tier query, and any
--                               query on this index that also filters
--                               removed, collapsed or staged_by and orders
--                               by position, writes the position sort term
--                               as +v.position (unary plus), so SQLite
--                               keeps this index's plan instead of the
--                               (topic_id, position) autoindex.
--   topic_values_by_model       (vector_model, first_outcome_phase):
--                               cross-owner values by recorded model and
--                               first outcome. vector_model IS NULL AND
--                               first_outcome_phase IS NULL: pending values
--                               oldest first (value-number order within
--                               the two equalities) and admin's pending
--                               total. A model other than the current one,
--                               with first_outcome_phase below the
--                               upgrade's start number: backlog members
--                               without a new-model vector (backlog
--                               batches, the phase-end check, the phase's
--                               awaiting figure); a given other model:
--                               values left on an abandoned model. Pending
--                               values on a listed (abandoned upgrade's)
--                               model are selected per (vector_model,
--                               first_outcome_phase) group, each in
--                               value-number order within its two
--                               equalities, and the groups are merged in
--                               code: no index serves strict value-number
--                               order across one model's groups. The
--                               current model with first_outcome_phase
--                               below the start number: the phase's
--                               re-embedded figure.
--   topic_values_by_staging_stage   (staged_by) WHERE staged_by IS NOT
--                               NULL: values of a stage (abandoned stages,
--                               published adds' marks); foreign key.
--   topic_values_by_removing_stage  (removed_by) WHERE removed_by IS NOT
--                               NULL: a remove stage's marks; foreign key.
--   topic_values_by_collapsing_stage (collapsed_by) WHERE collapsed_by IS
--                               NOT NULL: a merge stage's marks; foreign
--                               key.
--   topic_values_removed        (owner_id) WHERE removed = 1: removed-
--                               marked values (clean-up), by owner.
--   topic_values_collapsed      (owner_id) WHERE collapsed = 1: collapsed-
--                               marked values (clean-up), by owner.
--   topic_values_failed_by_due  (retry_due_ms) WHERE failed = 1: failed
--                               values by retry due time (worker
--                               selection, and a backlog batch's failed
--                               members).
--   topic_values_failed_by_owner (owner_id) WHERE failed = 1: an owner's
--                               failed figure (owner_id equality). With no
--                               owner prefix SQLite also plans the
--                               cross-owner failed reads on this index,
--                               scanning it whole: failed values' latest
--                               attempts (the phase-end check) and admin's
--                               failed total. Both partial indexes hold
--                               exactly the failed rows.
--
-- topic_stages
--   topic_stages_by_owner_state (owner_id, state): an owner's stages by
--                               state.
--   topic_stages_finished       (state) WHERE state <> 'staging':
--                               finished stages (clean-up).
--   topic_stages_by_topic       (topic_id) WHERE topic_id IS NOT NULL:
--                               foreign key.
--   topic_stages_by_from_topic  (from_topic_id) WHERE from_topic_id IS
--                               NOT NULL: foreign key.
--
-- Every value insert updates the value table's five full indexes; every
-- other index is partial over a sparse state or sits on a bookkeeping
-- table. No index repeats a UNIQUE constraint's automatic index.
--
-- # DELIBERATELY UNENFORCED CONSTRAINTS (application-enforced)
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a value's bytes are unique among
-- the live values of the Topic it belongs to (SR-2.1, SR-8.2). Liveness
-- depends on stage records and marks, so no UNIQUE can express it; the
-- one-write-at-a-time rule keeps it, every by-bytes lookup going through
-- topic_values_by_hash and comparing bytes on a match.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: liveness (SR-2.5) is derived, never
-- stored. A value is live exactly when no unpublished or abandoned stage
-- staged it (staged_by NULL, or a published stage), it is not removed
-- (removed = 0, or removed_by names a stage that is not published), it is
-- not collapsed (likewise with collapsed_by), and its stored Topic is
-- live or is merged into a live Topic. A Topic is live when its state is
-- 'live'.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: positions stay unique within the
-- Topic a value belongs to (SR-2.5): its stored Topic, or the into-Topic
-- when the stored Topic is merged, at stored position + merge_offset.
-- UNIQUE (topic_id, position) covers stored positions only; the store
-- keeps the rest by taking every new position from position_counter and
-- by advancing the into-Topic's counter by the from-Topic's at a merge.
-- position_counter only increases, and every position is below it.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the usage counters (topics_used,
-- values_used, bytes_used) and every Topic's live_values and live_bytes
-- equal the totals recomputed from live Topics, values and keys (SR-8.2,
-- SR-3.5). Visible commits change them; nothing else does.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a merge target is a Topic of the
-- same owner, and no value is ever more than one merge away from its
-- stored Topic (SR-5.8): a merge completes every earlier move into or
-- out of either of its Topics before its visible commit, so merged_into
-- never names a merged Topic.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a key's, a value's and a stage's
-- owner_id equals the owner_id of every Topic it references, and a
-- stage's Topics and its lease belong to its owner (SR-1.3, SR-2.3).
-- The store writes them from the one owner record each call resolves.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the current Topic model is never
-- on the model list (SR-11.1). Every write that makes a model current
-- takes it off the list in the same statement.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: a value row records a vector
-- (vector_model, vector_key_version) only while that vector exists in
-- topic_vectors (SR-11.5, SR-10.6): the record is written in the
-- vector's transaction and cleared in the transaction that deletes it.
-- A vector may exist that its row does not record (a stale vector, or
-- one of a listed model, SR-11.2), never the reverse.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the awaiting-purge count is never
-- below the owner's values that are no longer live and still have a
-- vector (Decision 15, SR-6.3, SR-8.4). Every visible commit or publish
-- raises it by exactly the once-live values it leaves to clean-up, and
-- every transaction that deletes such rows lowers it by exactly those
-- rows; rows of unpublished or abandoned stages never count.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: hash is one fixed 64-bit function
-- of the bytes alone, the same in every process and release, so stored
-- hashes stay valid (SR-2.1, SR-8.1). Two values may share a hash; every
-- lookup compares the bytes on a match.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: vector_key is derived from the
-- value number and the model by one function, so every pass names a
-- value's vector of a given model without reading topic_vectors, and
-- distinct (value, model) pairs never share a key. Vectors are deleted
-- only by that key, one point delete each (DELETE ... WHERE vector_key
-- = ?), never by a key set or a partition filter, which vec0 answers by
-- reading the whole table (SR-8.1). A vector's owner and model_id
-- partition keys are its value's owner identity and its model.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: each owner's two lexical indexes
-- exist from the creation of its owner record, are created in that
-- transaction, are named only from owner_id, and are never dropped while
-- the record exists (SR-2.2). Owner records are never deleted (SR-1.3).
--
-- DELIBERATELY UNENFORCED CONSTRAINT: only the Topic paths of SR-2.4
-- write these tables: the Topic write operations, the Topic embed
-- worker, serve's Topic embedding bookkeeping and passes, the expired-
-- lease sweep and clean-up, and the flip transaction's one write of
-- topic_embedding_state (SR-11.3). No message path reads or writes them.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the key-place rule above (SR-3.3):
-- every Topic with keys has exactly one key at place 0, its display key;
-- keys are ordered by place; key rows exist only for live and staged
-- Topics (a delete deletes its keys, a merge moves the from-Topic's, an
-- abandoned add's Topic loses its key row).
--
-- DELIBERATELY UNENFORCED CONSTRAINT: written and folded come from the
-- key pipeline (internal/topickey, SR-3.1, SR-3.2): written is trimmed
-- and valid, folded is its NFC full case fold. Values are valid UTF-8
-- (SR-3.4). SQL can check neither.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: counters only move forward and hand
-- out unique numbers: topic_key_version_counter.last_value only
-- increases, and every key version is drawn from it (SR-10.6), so no two
-- key sets ever share one; topic_counter only increases, and every
-- topic_number is at most its owner's topic_counter (SR-2.1). The schema
-- defines no trigger to compare a row with its previous value.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the lease (SR-8.3). A held lease's
-- holder is a stage of the owner in state 'staging'; it expires one lease
-- period after the holder last renewed it, and an expiry more than two
-- lease periods after the current time counts as expired. A write that
-- finds an expired lease records the stage abandoned, records a Topic the
-- abandoned add created (state 'staged') deleted, deletes its key row and
-- clears the lease.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: stage marks name stages of the
-- right kind and owner: staged_by an add, removed_by a remove,
-- collapsed_by a merge (SR-8.3). A stage's deltas are applied exactly
-- once, by the publish that marks it published; an abandoned stage's are
-- never applied.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: the embedding facts follow SR-10.7
-- and SR-11: charged_failures and failed_retries as defined above;
-- retry_due_ms is the failing attempt's time plus min(2 ^ failed_retries,
-- 30) minutes; first_outcome_phase is set once, in the transaction of the
-- value's first vector or first entry to the failed state, and cleared
-- only with the vector record of a value that is not failed; an
-- attempt's latest_attempt_phase is the phase number at the attempt, and
-- no phase number on a value row exceeds the state record's.
--
-- DELIBERATELY UNENFORCED CONSTRAINT: pass progress belongs to the note
-- or list it was made for: every write that sets or clears the note, or
-- adds a model to the list, sets the matching progress to NULL
-- (SR-11.2). Every change to the phase, the phase number, the models or
-- the note is one write of the state record (SR-11.1).
--
-- # Re-running
--
-- Every object is created IF NOT EXISTS (topic_vectors included), and
-- each seed is an INSERT ... ON CONFLICT DO NOTHING, so running this
-- migration again over its own objects (a database whose user_version
-- was set back below 15) leaves the same schema and every row as it was,
-- including state and spacing records changed since the first run.

------------------------------------------------------------------------
-- Owners (SR-2.1, SR-2.2, SR-8.3)
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_owners (
    owner_id          INTEGER PRIMARY KEY AUTOINCREMENT,  -- internal owner number, never exposed
    owner             TEXT    NOT NULL UNIQUE,            -- owner identity, bytewise
    topics_used       INTEGER NOT NULL DEFAULT 0 CHECK (topics_used >= 0),
    values_used       INTEGER NOT NULL DEFAULT 0 CHECK (values_used >= 0),
    bytes_used        INTEGER NOT NULL DEFAULT 0 CHECK (bytes_used >= 0),
    topic_counter     INTEGER NOT NULL DEFAULT 0 CHECK (topic_counter >= 0),
    lease_stage_id    INTEGER REFERENCES topic_stages(stage_id),  -- lease holder
    lease_expires_ms  INTEGER,                                    -- unix ms
    awaiting_purge    INTEGER NOT NULL DEFAULT 0 CHECK (awaiting_purge >= 0),
    CHECK (typeof(owner) = 'text' AND owner <> ''),
    CHECK ((lease_stage_id IS NULL) = (lease_expires_ms IS NULL))
);

-- The owners keyset: owners with a live Topic, by identity.
CREATE INDEX IF NOT EXISTS topic_owners_with_topics
    ON topic_owners(owner) WHERE topics_used > 0;

-- The expired-lease sweep.
CREATE INDEX IF NOT EXISTS topic_owners_by_lease_expiry
    ON topic_owners(lease_expires_ms) WHERE lease_expires_ms IS NOT NULL;

-- The lease holder's foreign key.
CREATE INDEX IF NOT EXISTS topic_owners_by_lease_stage
    ON topic_owners(lease_stage_id) WHERE lease_stage_id IS NOT NULL;

------------------------------------------------------------------------
-- Topics (SR-2.1, SR-2.5, SR-10.6)
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topics (
    topic_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    owner_id          INTEGER NOT NULL REFERENCES topic_owners(owner_id),
    topic_number      INTEGER NOT NULL CHECK (topic_number > 0),  -- owner-local
    state             TEXT    NOT NULL CHECK (state IN ('live', 'staged', 'deleted', 'merged')),
    merged_into       INTEGER REFERENCES topics(topic_id),
    merge_offset      INTEGER CHECK (merge_offset >= 0),
    key_version       INTEGER NOT NULL CHECK (key_version > 0),
    position_counter  INTEGER NOT NULL DEFAULT 0 CHECK (position_counter >= 0),
    live_values       INTEGER NOT NULL DEFAULT 0 CHECK (live_values >= 0),
    live_bytes        INTEGER NOT NULL DEFAULT 0 CHECK (live_bytes >= 0),
    UNIQUE (owner_id, topic_number),
    CHECK ((state = 'merged') = (merged_into IS NOT NULL)),
    CHECK ((state = 'merged') = (merge_offset IS NOT NULL)),
    CHECK (merged_into IS NULL OR merged_into <> topic_id)
);

-- The into-Topic's foreign key; merges awaiting their move into a Topic;
-- merged-away Topics with rows left.
CREATE INDEX IF NOT EXISTS topics_by_merged_into
    ON topics(merged_into) WHERE merged_into IS NOT NULL;

-- Deleted Topics with rows left.
CREATE INDEX IF NOT EXISTS topics_deleted
    ON topics(owner_id) WHERE state = 'deleted';

-- Live Topics in the order their keys changed.
CREATE UNIQUE INDEX IF NOT EXISTS topics_live_by_key_version
    ON topics(key_version) WHERE state = 'live';

------------------------------------------------------------------------
-- Keys (SR-2.1, SR-3.1, SR-3.3)
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_keys (
    key_id     INTEGER PRIMARY KEY,
    topic_id   INTEGER NOT NULL REFERENCES topics(topic_id),
    owner_id   INTEGER NOT NULL REFERENCES topic_owners(owner_id),
    written    TEXT    NOT NULL,                       -- written form
    folded     TEXT    NOT NULL,                       -- folded form, bytewise
    place      INTEGER NOT NULL CHECK (place >= 0),    -- 0: the display key
    key_bytes  INTEGER NOT NULL,
    UNIQUE (owner_id, folded),
    UNIQUE (topic_id, place),
    CHECK (typeof(written) = 'text' AND written <> ''),
    CHECK (typeof(folded) = 'text' AND folded <> ''),
    CHECK (key_bytes > 0 AND key_bytes = length(CAST(written AS BLOB)))
);

-- The list keyset: an owner's display keys by folded form.
CREATE INDEX IF NOT EXISTS topic_keys_display
    ON topic_keys(owner_id, folded, topic_id) WHERE place = 0;

------------------------------------------------------------------------
-- Values (SR-2.1, SR-2.5, SR-10.2, SR-10.6, SR-10.7, SR-11)
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_values (
    value_number          INTEGER PRIMARY KEY AUTOINCREMENT,  -- never reused, never exposed
    owner_id              INTEGER NOT NULL REFERENCES topic_owners(owner_id),
    topic_id              INTEGER NOT NULL REFERENCES topics(topic_id),  -- stored Topic
    position              INTEGER NOT NULL CHECK (position >= 0),      -- stored position
    bytes                 BLOB    NOT NULL,
    byte_length           INTEGER NOT NULL,
    hash                  INTEGER NOT NULL,                             -- 64-bit hash of bytes
    staged_by             INTEGER REFERENCES topic_stages(stage_id),
    removed               INTEGER NOT NULL DEFAULT 0 CHECK (removed IN (0, 1)),
    removed_by            INTEGER REFERENCES topic_stages(stage_id),
    collapsed             INTEGER NOT NULL DEFAULT 0 CHECK (collapsed IN (0, 1)),
    collapsed_by          INTEGER REFERENCES topic_stages(stage_id),
    vector_model          TEXT,
    vector_key_version    INTEGER,
    failed                INTEGER NOT NULL DEFAULT 0 CHECK (failed IN (0, 1)),
    charged_failures      INTEGER NOT NULL DEFAULT 0 CHECK (charged_failures >= 0),
    failed_retries        INTEGER NOT NULL DEFAULT 0 CHECK (failed_retries >= 0),
    retry_due_ms          INTEGER,                                      -- unix ms
    first_outcome_phase   INTEGER CHECK (first_outcome_phase >= 0),
    latest_attempt_phase  INTEGER CHECK (latest_attempt_phase >= 0),
    UNIQUE (topic_id, position),
    CHECK (typeof(bytes) = 'blob' AND instr(bytes, x'00') = 0),
    CHECK (byte_length > 0 AND byte_length = length(bytes)),
    CHECK (typeof(hash) = 'integer'),
    CHECK (removed_by IS NULL OR removed = 1),
    CHECK (collapsed_by IS NULL OR collapsed = 1),
    CHECK ((vector_model IS NULL) = (vector_key_version IS NULL)),
    CHECK (vector_model IS NULL OR (typeof(vector_model) = 'text' AND vector_model <> '')),
    CHECK (vector_key_version IS NULL OR vector_key_version > 0),
    CHECK (failed = 0 OR retry_due_ms IS NOT NULL)
);

-- By-bytes lookups.
CREATE INDEX IF NOT EXISTS topic_values_by_hash
    ON topic_values(topic_id, hash);

-- The largest live value, read from the largest down.
CREATE INDEX IF NOT EXISTS topic_values_by_length
    ON topic_values(topic_id, byte_length);

-- A Topic's values by recorded model, then by vector key version.
CREATE INDEX IF NOT EXISTS topic_values_by_topic_model
    ON topic_values(topic_id, vector_model, vector_key_version, position);

-- Values by recorded model and first-outcome phase, across owners.
CREATE INDEX IF NOT EXISTS topic_values_by_model
    ON topic_values(vector_model, first_outcome_phase);

-- Stage marks: values by staging, removing and collapsing stage (foreign keys).
CREATE INDEX IF NOT EXISTS topic_values_by_staging_stage
    ON topic_values(staged_by) WHERE staged_by IS NOT NULL;
CREATE INDEX IF NOT EXISTS topic_values_by_removing_stage
    ON topic_values(removed_by) WHERE removed_by IS NOT NULL;
CREATE INDEX IF NOT EXISTS topic_values_by_collapsing_stage
    ON topic_values(collapsed_by) WHERE collapsed_by IS NOT NULL;

-- Removed- and collapsed-marked values (clean-up).
CREATE INDEX IF NOT EXISTS topic_values_removed
    ON topic_values(owner_id) WHERE removed = 1;
CREATE INDEX IF NOT EXISTS topic_values_collapsed
    ON topic_values(owner_id) WHERE collapsed = 1;

-- Failed values: by retry due time across owners, and by owner.
CREATE INDEX IF NOT EXISTS topic_values_failed_by_due
    ON topic_values(retry_due_ms) WHERE failed = 1;
CREATE INDEX IF NOT EXISTS topic_values_failed_by_owner
    ON topic_values(owner_id) WHERE failed = 1;

------------------------------------------------------------------------
-- Stages (SR-8.3)
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_stages (
    stage_id                    INTEGER PRIMARY KEY AUTOINCREMENT,  -- never reused
    owner_id                    INTEGER NOT NULL REFERENCES topic_owners(owner_id),
    kind                        TEXT    NOT NULL CHECK (kind IN ('add', 'remove', 'merge', 'alias_add')),
    state                       TEXT    NOT NULL DEFAULT 'staging'
                                        CHECK (state IN ('staging', 'published', 'abandoned')),
    topic_id                    INTEGER REFERENCES topics(topic_id),  -- acted-on (a merge's into)
    from_topic_id               INTEGER REFERENCES topics(topic_id),  -- a merge's from
    owner_delta_topics          INTEGER NOT NULL DEFAULT 0,
    owner_delta_values          INTEGER NOT NULL DEFAULT 0,
    owner_delta_bytes           INTEGER NOT NULL DEFAULT 0,
    owner_delta_awaiting_purge  INTEGER NOT NULL DEFAULT 0 CHECK (owner_delta_awaiting_purge >= 0),
    topic_delta_values          INTEGER NOT NULL DEFAULT 0,
    topic_delta_bytes           INTEGER NOT NULL DEFAULT 0,
    from_topic_delta_values     INTEGER NOT NULL DEFAULT 0,
    from_topic_delta_bytes      INTEGER NOT NULL DEFAULT 0,
    CHECK (from_topic_id IS NULL OR kind = 'merge'),
    CHECK (from_topic_id IS NULL OR topic_id IS NULL OR from_topic_id <> topic_id)
);

-- An owner's stages by state.
CREATE INDEX IF NOT EXISTS topic_stages_by_owner_state
    ON topic_stages(owner_id, state);

-- Finished stages (clean-up).
CREATE INDEX IF NOT EXISTS topic_stages_finished
    ON topic_stages(state) WHERE state <> 'staging';

-- The stage's Topics (foreign keys).
CREATE INDEX IF NOT EXISTS topic_stages_by_topic
    ON topic_stages(topic_id) WHERE topic_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS topic_stages_by_from_topic
    ON topic_stages(from_topic_id) WHERE from_topic_id IS NOT NULL;

------------------------------------------------------------------------
-- Topic vectors (SR-2.1, SR-6.3, SR-8.1, SR-8.4; Resolution 41)
------------------------------------------------------------------------
CREATE VIRTUAL TABLE IF NOT EXISTS topic_vectors USING vec0(
    vector_key TEXT PRIMARY KEY,
    owner TEXT PARTITION KEY,
    model_id TEXT PARTITION KEY,
    embedding float[1024]
);

------------------------------------------------------------------------
-- Topic embedding state (SR-11; Resolution 25) — one record.
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_embedding_state (
    id                      INTEGER PRIMARY KEY CHECK (id = 1),
    current_model           TEXT,
    phase                   TEXT    NOT NULL
                                    CHECK (phase IN ('steady', 'message_upgrade', 'topic_reembed')),
    phase_number            INTEGER NOT NULL CHECK (phase_number >= 0),
    upgrade_start_number    INTEGER CHECK (upgrade_start_number >= 0),
    model_list              TEXT    NOT NULL,                  -- JSON array of model ids
    stale_vector_model      TEXT,                              -- the stale-vector note
    deletion_pass_progress  INTEGER CHECK (deletion_pass_progress >= 0),
    stale_pass_progress     INTEGER CHECK (stale_pass_progress >= 0),
    CHECK (current_model IS NULL OR (typeof(current_model) = 'text' AND current_model <> '')),
    CHECK (phase = 'steady' OR (current_model IS NOT NULL AND upgrade_start_number IS NOT NULL)),
    CHECK (upgrade_start_number IS NULL OR upgrade_start_number <= phase_number),
    CHECK (json_valid(model_list) AND json_type(model_list) = 'array'),
    CHECK (stale_vector_model IS NULL OR stale_vector_model IS current_model)
);

INSERT INTO topic_embedding_state
    (id, current_model, phase, phase_number, upgrade_start_number, model_list,
     stale_vector_model, deletion_pass_progress, stale_pass_progress)
VALUES (1, NULL, 'steady', 0, NULL, '[]', NULL, NULL, NULL)
ON CONFLICT (id) DO NOTHING;

------------------------------------------------------------------------
-- Batch spacing (SR-8.1) — one record.
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_batch_spacing (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    last_end_ms  INTEGER CHECK (last_end_ms >= 0)  -- unix ms; NULL: none yet
);

INSERT INTO topic_batch_spacing (id, last_end_ms)
VALUES (1, NULL)
ON CONFLICT (id) DO NOTHING;

------------------------------------------------------------------------
-- Key-version counter (SR-10.6) — one record.
------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS topic_key_version_counter (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    last_value  INTEGER NOT NULL CHECK (last_value >= 0)  -- last version handed out; 0 = none
);

INSERT INTO topic_key_version_counter (id, last_value)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;
