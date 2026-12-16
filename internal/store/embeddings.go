package store

// Embedding write/read primitives. This file owns:
//
//   • WriteEmbedding — replace-not-duplicate upsert into the vec0
//     table. Rejects any write whose model ID is not the DB's
//     recorded active model ID; if no active ID is recorded, the
//     write is refused rather than silently bootstrapping.
//     The active model ID is set ONLY by startup's
//     first-run initialization and the upgrade flip; no worker or
//     write path may set it implicitly. While a model upgrade is in
//     progress every write is refused (ErrUpgradeInProgress).
//     A vector is written only while its entry still holds the text
//     it was embedded from; otherwise the write is skipped. An entry in
//     a running purge's unfinished set defers the write instead.
//
//   • DeleteEmbedding / HasEmbedding — pure vec0 operations. They do
//     NOT touch canonical rows (separation): an embedding is
//     data ABOUT an item, never state OF it.
//
//   • Get/SetActiveModelID — the singleton service_metadata row that
//     gates every read and write.
//
//   • KNNSearch — the SINGLE construction site for message vec0 KNN SQL
//     (grep-audit target). Structural, not conventional, active-model
//     enforcement: the query builder ALWAYS adds `model_id = <active>`
//     and ALWAYS applies a kind constraint (required for every KNN read).
//     Message scoring paths route through here; Topic KNN is constructed
//     separately in topic_knn.go, under its owner and Topic model partitions.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"

	"github.com/gabemahoney/recall/internal/availability"
)

// EmbeddingDim is the vector length that recall's embedding
// model produces. The 002_embeddings migration hardcodes the same
// number in its `embedding float[1024]` column declaration; keep in
// lockstep — a mismatch would surface as vec0 "wrong dimension" at
// first write. A future model with a different dimension is a
// startup refusal, not a runtime rebuild.
const EmbeddingDim = 1024

// EmbeddingKind discriminates the two things that get embedded: raw
// items and chunk aggregates. The vec0 schema carries the kind column
// so both families coexist without a rebuild.
type EmbeddingKind string

const (
	EmbeddingKindItem  EmbeddingKind = "item"
	EmbeddingKindChunk EmbeddingKind = "chunk"
)

// activeModelKey is the service_metadata row that stores the single
// active embedding model ID. Not exported: the store API is the only
// caller that should ever address this row.
const activeModelKey = "active_embedding_model_id"

// ErrModelInactive is returned by WriteEmbedding when its ModelID is
// not the DB's recorded active model ID. Startup routing is
// responsible for keeping the DB's active ID in sync with the operator-
// declared config model; a worker whose probed embedder identity has
// drifted from the DB's active ID hits this sentinel and its write is
// rejected — the corrective action is an operator-driven model upgrade
// via a serve restart with an updated model_config.yaml.
var ErrModelInactive = errors.New("store: embedding model ID is not the active model")

// ErrActiveModelUnset is returned when a write or read is attempted
// against a DB that has no active model ID recorded. Fresh DBs start
// here; startup's first-run initialization
// writes the config's model as the initial active ID before any
// worker runs, so an unset ID reaching this path is a startup-order
// bug (workers running before startup routing).
var ErrActiveModelUnset = errors.New("store: active embedding model ID is unset")

// ErrUpgradeInProgress is returned by WriteEmbedding and WriteChunk while
// the upgrade_state row marks a model upgrade in progress. Until
// the flip the active model is the old one, and the flip's superseded
// deletion removes every vector under it: an item's comes back only from
// the re-embed, and a chunk created during the window lies past the
// snapshot the re-embed covers, so it would be left with no vector under
// the new model. So no ordinary vector write lands during the window; the
// upgrade engine's own writes go through WriteUpgradeEmbeddings, which
// this does not gate. It is not a failure of the write's content: the
// embed and chunk workers return the row to their queue and write it
// after the flip (or a cancel), under the active model of that moment.
var ErrUpgradeInProgress = errors.New("store: a model upgrade is in progress; ordinary vector writes wait for it to finish")

// Embedding is one row of the embeddings vec0 table. Scope may be
// empty when the item has no scope — vec0 partition-key equality
// treats "" as a first-class partition value.
//
// Text is the text Vector was embedded from: the item's text, or the
// chunk's stored chunk_text, as read before the embed. It is required:
// WriteEmbedding writes the row only while the entry still holds
// exactly this text, and skips it otherwise.
type Embedding struct {
	ID      int64
	Kind    EmbeddingKind
	Source  string
	Scope   string
	ModelID string
	Text    string
	Vector  []float32
}

// entryTextQuery reads, per kind, the text an entry's vector is
// embedded from: an item's text, a chunk's stored chunk_text. They
// are the columns the embed worker, the chunk worker and
// internal/upgrade's enumerator and coverage check read the text from.
var entryTextQuery = map[EmbeddingKind]string{
	EmbeddingKindItem:  `SELECT text FROM items WHERE id = ?`,
	EmbeddingKindChunk: `SELECT chunk_text FROM chunks WHERE id = ?`,
}

// entryHoldsText reports whether the entry (kind, id) still exists and
// holds exactly text, read inside tx, the vector write's own
// transaction: the write-time check of WriteEmbedding and
// WriteUpgradeEmbeddings. An entry deleted since its text was
// read has no row; one edited since holds another text. Either way the
// caller skips its vector. Store transactions begin IMMEDIATE, so the
// check and the write that follows it are serialized against
// PropagateEdit and PropagateDelete: each one either committed before
// the check read the row, or commits after the write and deletes the
// vector itself.
//
// The text is read into Go and compared there, as the caller read the
// text it embedded, so the comparison does not depend on the column's
// collation or storage class.
func entryHoldsText(ctx context.Context, tx *sql.Tx, kind EmbeddingKind, id int64, text string) (bool, error) {
	var current string
	err := tx.QueryRowContext(ctx, entryTextQuery[kind], id).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil // deleted since its text was read
	}
	if err != nil {
		return false, err
	}
	return current == text, nil // false: edited since its text was read
}

// GetActiveModelID returns the recorded active embedding model ID and
// a bool indicating whether it is set. A fresh DB returns ("", false,
// nil). The seed row is inserted with a NULL value by 002_embeddings,
// so the row itself is always present.
func (s *Store) GetActiveModelID(ctx context.Context) (string, bool, error) {
	var v sql.NullString
	err := s.db.QueryRowContext(ctx,
		`SELECT value FROM service_metadata WHERE key = ?`, activeModelKey,
	).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("store.GetActiveModelID: %w", err)
	}
	if !v.Valid || v.String == "" {
		return "", false, nil
	}
	return v.String, true, nil
}

// SetActiveModelID records id as the active embedding model ID. An
// empty id clears the record. The store never sets this row
// implicitly during a WriteEmbedding; the
// only production caller is startup routing's first-run
// initialization (startup.DecideStartup), so the lifecycle decision
// stays grep-visible. The upgrade flip (upgrade.Flip) does not call
// it: it writes the row directly, in the same transaction that clears
// the upgrade_state row.
//
// The write is idempotent on repeat and safe from a concurrent
// WriteEmbedding because SQLite serializes writers (BusyTimeout).
func (s *Store) SetActiveModelID(ctx context.Context, id string) error {
	var value any
	if id == "" {
		value = nil
	} else {
		value = id
	}
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO service_metadata(key, value) VALUES(?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		activeModelKey, value,
	); err != nil {
		return fmt.Errorf("store.SetActiveModelID: %w", err)
	}
	return nil
}

// WriteEmbedding upserts one embedding row and reports whether it
// skipped the write because the entry no longer holds the text the
// vector was embedded from (see below). Idempotent on the vec0
// primary key: a rewrite REPLACES rather than duplicating. Rejects
// any ModelID that is not the current active model ID;
// startup routing keeps the DB's active ID authoritative. Refuses
// every write while a model upgrade is in progress
// (ErrUpgradeInProgress), or while the canonical entry belongs to a running
// purge's unfinished set (ErrConversationPurging).
//
// Separation is preserved: no row in items/chunks/annotations
// is written here. The entry's text and conversation are read for the
// guards below. An embedding is data ABOUT an item, not state OF it.
//
// vec0 UPDATE cannot change partition-key columns, so the
// replace-not-duplicate contract is implemented as DELETE + INSERT
// inside one transaction. That also correctly handles the case where
// the same (kind, id) is re-embedded with a moved scope (e.g. a Slack
// message re-parented to a new thread by an edit) — a plain UPDATE
// would have failed the partition-key rewrite.
//
// # Only current entries are written
//
// The embed worker reads an item's text, embeds it, and only then
// calls this, so an edit (PropagateEdit) or a delete (PropagateDelete)
// can land in between. Inside the transaction, after the upgrade and
// active-model checks, the row is written only if the entry still
// exists and holds exactly e.Text (entryHoldsText); otherwise nothing
// is written and skipped is true, with no error. Without the check the
// write would add an orphan vector for a deleted item under the active
// model, which orphan cleanup never removes, or a vector of the old
// text for an edited one.
//
// Skipping leaves the entry as the edit or delete left it, which is
// also how it would be had the edit or delete landed just after this
// write: a deleted entry has no vector and needs none, and an edited
// item has no vector and a re-embed of its current text enqueued by
// the edit's own transaction. A caller therefore has nothing left to do
// for a skipped write.
//
// The upgrade and active-model checks come first, so a write they
// refuse returns their error whatever the entry holds: the caller
// retries it under the model of that moment, and reads the entry again
// then.
func (s *Store) WriteEmbedding(ctx context.Context, e Embedding) (skipped bool, err error) {
	if e.Kind != EmbeddingKindItem && e.Kind != EmbeddingKindChunk {
		return false, fmt.Errorf("store.WriteEmbedding: invalid kind %q", e.Kind)
	}
	if e.ID <= 0 {
		return false, fmt.Errorf("store.WriteEmbedding: non-positive id %d", e.ID)
	}
	if e.ModelID == "" {
		return false, fmt.Errorf("store.WriteEmbedding: empty model ID")
	}
	if e.Source == "" {
		return false, fmt.Errorf("store.WriteEmbedding: empty source")
	}
	if len(e.Vector) != EmbeddingDim {
		return false, fmt.Errorf("store.WriteEmbedding: vector has %d dims, want %d", len(e.Vector), EmbeddingDim)
	}

	blob, err := sqlitevec.SerializeFloat32(e.Vector)
	if err != nil {
		return false, fmt.Errorf("store.WriteEmbedding: serialize vector: %w", err)
	}
	// row_key now embeds model_id (upgrade coexistence) — the
	// DELETE + INSERT below therefore only touches THIS entry's row
	// under THIS model. An old-model row for the same (kind, id) — if
	// one exists during an in-progress upgrade — lives at a different
	// row_key and is left untouched by this write.
	rowKey := embeddingRowKey(e.Kind, e.ID, e.ModelID)

	// Write-side atomicity: the active-model ID read must
	// share the write's transaction so a concurrent SetActiveModelID
	// cannot slip between guard and insert. The store DSN opens
	// writers with `_txlock=immediate`, so BeginTx acquires the
	// SQLite write lock up front — the SELECT below sees the
	// serialized value that no other writer can mutate until we
	// commit or roll back. The upgrade gate is read the same way, so
	// neither an upgrade's entry nor its flip can slip in either, and so
	// is the entry's text (entryHoldsText), so no edit or delete can. The
	// running-purge guard shares that transaction too, so fixing a purge
	// cannot slip between its membership check and the vector write.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("store.WriteEmbedding: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var activeNS sql.NullString
	if err := tx.QueryRowContext(ctx,
		`SELECT value FROM service_metadata WHERE key = ?`, activeModelKey,
	).Scan(&activeNS); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrActiveModelUnset
		}
		return false, fmt.Errorf("store.WriteEmbedding: read active model: %w", err)
	}
	if !activeNS.Valid || activeNS.String == "" {
		return false, ErrActiveModelUnset
	}
	if err := refuseDuringUpgrade(ctx, tx, "store.WriteEmbedding"); err != nil {
		return false, err
	}
	if activeNS.String != e.ModelID {
		return false, ErrModelInactive
	}

	holds, err := entryHoldsText(ctx, tx, e.Kind, e.ID, e.Text)
	if err != nil {
		return false, fmt.Errorf("store.WriteEmbedding: read %s %d text: %w", e.Kind, e.ID, err)
	}
	if !holds {
		return true, nil // deleted or edited since its text was read
	}
	if err := refuseEmbeddingDuringPurge(ctx, tx, e.Kind, e.ID); err != nil {
		return false, err
	}

	if _, err := tx.ExecContext(ctx,
		`DELETE FROM embeddings WHERE row_key = ?`, rowKey,
	); err != nil {
		return false, fmt.Errorf("store.WriteEmbedding: delete prior: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO embeddings(row_key, source, scope, kind, model_id, embedding)
		VALUES(?, ?, ?, ?, ?, ?)`,
		rowKey, e.Source, e.Scope, string(e.Kind), e.ModelID, blob,
	); err != nil {
		return false, fmt.Errorf("store.WriteEmbedding: insert: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("store.WriteEmbedding: commit: %w", err)
	}
	return false, nil
}

// refuseDuringUpgrade returns ErrUpgradeInProgress while the
// upgrade_state row marks an upgrade in progress, read inside tx, the
// write's own transaction. The upgrade's entry writes the row
// under the same write lock, so a write either commits before it, inside
// the snapshot the entry takes once the row is up, or sees it and is
// refused. op names the caller in a read error.
func refuseDuringUpgrade(ctx context.Context, tx *sql.Tx, op string) error {
	inProgress, err := availability.UpgradeInProgressTx(ctx, tx)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	if inProgress {
		return ErrUpgradeInProgress
	}
	return nil
}

// DeleteEmbedding removes EVERY embedding row for (kind, id),
// regardless of the model_id the row was written under. A missing row
// is not an error: the delete-propagation queue calls this
// speculatively and prefers an idempotent no-op over a ErrNotFound
// branch. Only the vec0 table is touched.
//
// # Why "every model"
//
// After the row_key refactor (kind:id:model_id), an entry can have
// coexisting rows under multiple model_ids during an upgrade window.
// A forget/edit that would leave one model's vector behind is a
// correctness bug: the deleted item must be provably absent from
// every model's KNN, not just the currently-active model's. This
// helper enumerates the row_keys for the entry via a Go-side
// prefix-match over the kind partition and issues one DELETE per key.
// The vec0 partition-key filter on `kind` bounds the scan to the
// relevant partition; the deletion is cold-path and does not compete
// with the query hot loop.
func (s *Store) DeleteEmbedding(ctx context.Context, kind EmbeddingKind, id int64) error {
	if kind != EmbeddingKindItem && kind != EmbeddingKindChunk {
		return fmt.Errorf("store.DeleteEmbedding: invalid kind %q", kind)
	}
	if err := deleteAllEmbeddingRowsForEntry(ctx, s.db, kind, id); err != nil {
		return fmt.Errorf("store.DeleteEmbedding: %w", err)
	}
	return nil
}

// deleteAllEmbeddingRowsForEntry deletes every embedding row for
// (kind, id) across all model_ids currently present. Callable inside
// or outside a transaction — the executor interface satisfies both
// *sql.DB and *sql.Tx.
//
// The lookup is a two-step: enumerate row_keys in the kind partition
// whose prefix matches "<kind>:<id>:" (Go-side filter — vec0 does not
// support LIKE on the primary-key column across all builds), then
// DELETE each by primary key (fast). PropagateEdit / PropagateDelete
// pass their own transaction so the vector delete is committed with
// the canonical row changes atomically.
func deleteAllEmbeddingRowsForEntry(ctx context.Context, exec sqlExecutor, kind EmbeddingKind, id int64) error {
	prefix := embeddingRowKeyPrefix(kind, id)
	rows, err := exec.QueryContext(ctx,
		`SELECT row_key FROM embeddings WHERE kind = ?`, string(kind))
	if err != nil {
		return fmt.Errorf("enumerate row_keys: %w", err)
	}
	var keys []string
	for rows.Next() {
		var rk string
		if err := rows.Scan(&rk); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan row_key: %w", err)
		}
		if strings.HasPrefix(rk, prefix) {
			keys = append(keys, rk)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate row_keys: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("close row_keys: %w", err)
	}
	for _, rk := range keys {
		if _, err := exec.ExecContext(ctx,
			`DELETE FROM embeddings WHERE row_key = ?`, rk,
		); err != nil {
			return fmt.Errorf("delete row_key %q: %w", rk, err)
		}
	}
	return nil
}

// sqlExecutor is the narrow shape both *sql.DB and *sql.Tx satisfy so
// deleteAllEmbeddingRowsForEntry can be called from either a bare
// store method (uses s.db directly) or inside a PropagateEdit /
// PropagateDelete transaction. Kept unexported — this is a
// package-local helper concern.
type sqlExecutor interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// HasEmbedding reports whether an embedding row exists for (kind,
// id). It intentionally does NOT constrain on the active model ID —
// The propagation flow uses this to detect stale rows written
// under a since-deactivated model. Read paths that need the
// active-model guarantee use KNNSearch (which enforces it
// structurally).
func (s *Store) HasEmbedding(ctx context.Context, kind EmbeddingKind, id int64) (bool, error) {
	if kind != EmbeddingKindItem && kind != EmbeddingKindChunk {
		return false, fmt.Errorf("store.HasEmbedding: invalid kind %q", kind)
	}
	// After the row_key refactor (kind:id:model_id), any-model
	// presence needs an enumerate-and-prefix-match rather than an
	// exact row_key lookup — model_id is unknown at this call site
	// by design (propagation uses HasEmbedding to detect stale-model rows
	// before an active-model write path). We scan the kind partition
	// and short-circuit at the first prefix hit.
	prefix := embeddingRowKeyPrefix(kind, id)
	rows, err := s.db.QueryContext(ctx,
		`SELECT row_key FROM embeddings WHERE kind = ?`, string(kind))
	if err != nil {
		return false, fmt.Errorf("store.HasEmbedding: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var rk string
		if err := rows.Scan(&rk); err != nil {
			return false, fmt.Errorf("store.HasEmbedding: scan: %w", err)
		}
		if strings.HasPrefix(rk, prefix) {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("store.HasEmbedding: rows: %w", err)
	}
	return false, nil
}

// vec0MaxK is the largest k one vec0 KNN statement accepts:
// SQLITE_VEC_VEC0_K_MAX in sqlite-vec v0.1.6 (sqlite-vec.c:6884), the
// version go.mod pins. vec0 rejects a larger k with "k value in knn
// query too large". KNNSearch never binds more than this to `k = ?`;
// keep it in lockstep with the pinned sqlite-vec.
const vec0MaxK = 4096

// KNNHit is one result of a vec0 KNN. Distance is vec0's L2 output —
// lower-is-better. Score normalisation (higher-is-better, fusion
// with lexical) is downstream in RRF; this layer emits the raw
// distance so no signal is lost.
type KNNHit struct {
	Kind     EmbeddingKind
	ID       int64
	Distance float64
}

// KNNQuery scopes a KNN read.
//
//   - Vector is the query embedding (must be EmbeddingDim floats).
//   - Kind picks the row family. It is REQUIRED — an empty value is
//     rejected. That enforces the contract that the single
//     KNN SQL always applies a kind constraint, and it stops a
//     caller from accidentally scoring item and chunk vectors in
//     the same result set (their distances live in different spaces
//     for future chunk-embedding strategies).
//   - Source / Scope are optional partition-key filters. They are
//     added when non-empty. Leave them empty to search across a
//     partition axis.
//   - CandidateIDs is the filter-first pushdown: when non-empty
//     the KNN is constrained to row_key IN (candidate row-keys), so
//     the vec0 result set is the top-K of the caller-supplied
//     population rather than the top-K of the world post-filtered.
//     Callers pass item or chunk IDs (not row_keys); the constructor
//     materialises the row key per Kind under the active model so the
//     encoding stays inside this file. Candidates may include IDs that
//     have no embedding under the active model yet (ingest lag, a model
//     upgrade in progress): they are dropped from the IN-set inside the
//     KNN statement, so the result is the top-K of the embedded
//     candidates, and an all-unembedded set yields no hits and no
//     error. A nil or empty slice is an empty population: KNNSearch
//     returns no hits without touching vec0 (an empty
//     candidate set never means an unconstrained search). A nil and an
//     empty slice behave the same, because a filtered population that
//     collects zero IDs may yield either.
//   - Unconstrained is the explicit, distinct intent to rank every
//     embedding of Kind with no candidate-set constraint. It is the
//     ONLY way to get an unconstrained KNN, and it requires an empty
//     CandidateIDs (setting both is an error). No query path sets it;
//     store tests that mean an unconstrained KNN do.
//   - K is the number of nearest neighbours to request. Must be > 0.
//     With CandidateIDs any K is served, including one past vec0MaxK
//     (KNNSearch pages it); an Unconstrained KNN needs K <= vec0MaxK.
type KNNQuery struct {
	Vector        []float32
	Kind          EmbeddingKind
	Source        string
	Scope         string
	CandidateIDs  []int64
	Unconstrained bool
	K             int
}

// KNNSearch is the SINGLE construction site for message vec0 KNN SQL.
// The grep audit for "embedding MATCH" permits this file and
// topic_knn.go only. Message retrieval paths route here; Topic retrieval
// uses its own owner and current-model partitions in topic_knn.go.
//
// The constructed query ALWAYS applies, in order:
//
//   - `embedding MATCH ?` — the vec0 KNN primitive
//   - `k = ?`             — vec0 result cap, never above vec0MaxK
//     (see Paging below)
//   - `model_id = ?`      — the DB's active model ID (structural, not conventional)
//   - `kind = ?`          — required; item vs chunk
//   - `source = ?`        — optional partition filter
//   - `scope = ?`         — optional partition filter
//   - `row_key IN (SELECT value FROM json_each(?) WHERE value IN
//     (SELECT id FROM embeddings_rowids))` — filter-first
//     pushdown, which vec0 applies before the top-k; added when
//     q.CandidateIDs is non-empty. The IN-set is composed of row keys
//     built from q.Kind + q.CandidateIDs (see embeddingRowKey) and
//     bound as one JSON array, so the vec0 layer never sees raw item
//     IDs — the encoding stays inside this file. Keys with
//     no vec0 row are dropped from the set in the same statement (see
//     the comment at the predicate for why, and for the vec0 shadow-
//     table dependency this introduces).
//
// A candidate set that is non-empty but contains no embedded key
// returns an empty slice and no error: the IN constraint stays on the
// query over an empty set, so vec0 ranks an empty population. It never
// widens to an unconstrained KNN. A nil or empty candidate set without
// q.Unconstrained returns an empty slice and no error before any read
// (no active-model read, no vec0 statement): there is no call shape in
// which an empty candidate set reaches vec0 unconstrained. Only
// q.Unconstrained, with no candidates, issues the KNN without the IN
// predicate.
//
// # Paging
//
// vec0 refuses a k above vec0MaxK, but K has no upper bound of its own:
// QueryPage asks each leg for at least max_total+1 hits (saturating at
// math.MaxInt; the item legs go deeper when chunk constituents fold), and
// max_total is unbounded. A candidate-set KNN therefore returns its exact
// top-K for any K. K past the set size is first cut to the set size, since the
// set can yield no more hits than it has candidates, so the result is
// unchanged and a huge K sizes no huge slice. A K still above vec0MaxK
// runs as a sequence of statements over the same predicates, each capped
// at vec0MaxK. Every statement after the first drops the candidates
// already returned from the IN-set, so each resumes where the last one
// stopped. The statements share one read-only transaction, so they all
// read the same snapshot and an embedding written mid-call cannot slip
// into a later page ahead of a hit already returned. In statement order
// the hits are the exact top-K in distance order, with no repeats. A
// statement that returns fewer rows than its k has exhausted the
// population, and paging stops there.
//
// An Unconstrained KNN has no IN-set to page over, so a K above
// vec0MaxK is an error naming the limit. KNNSearch never truncates it to
// vec0MaxK, because the caller would take that short result for the
// exact top-K.
//
// If no active model ID is recorded, KNNSearch returns
// ErrActiveModelUnset (except on the empty-candidate return above, which
// reads nothing). If K <= 0 or Kind is empty or Vector has the wrong
// dimension, or Unconstrained is set alongside CandidateIDs, it errors
// rather than issuing a silent no-op.
func (s *Store) KNNSearch(ctx context.Context, q KNNQuery) ([]KNNHit, error) {
	if q.K <= 0 {
		return nil, fmt.Errorf("store.KNNSearch: k must be > 0, got %d", q.K)
	}
	if q.Kind != EmbeddingKindItem && q.Kind != EmbeddingKindChunk {
		return nil, fmt.Errorf("store.KNNSearch: kind must be item or chunk, got %q", q.Kind)
	}
	if len(q.Vector) != EmbeddingDim {
		return nil, fmt.Errorf("store.KNNSearch: vector has %d dims, want %d", len(q.Vector), EmbeddingDim)
	}
	if q.Unconstrained && len(q.CandidateIDs) > 0 {
		return nil, fmt.Errorf("store.KNNSearch: Unconstrained and CandidateIDs are mutually exclusive")
	}
	// An empty candidate set is an empty population, never "no
	// constraint": no hits, and nothing is read.
	if !q.Unconstrained && len(q.CandidateIDs) == 0 {
		return []KNNHit{}, nil
	}
	// k is the most hits this call can return (see Paging above).
	k := q.K
	if q.Unconstrained {
		if k > vec0MaxK {
			return nil, fmt.Errorf("store.KNNSearch: k %d exceeds vec0's per-query limit of %d, and a KNN without a candidate set cannot be paged past it; pass CandidateIDs or request k <= %d", k, vec0MaxK, vec0MaxK)
		}
	} else {
		k = min(k, len(q.CandidateIDs))
	}

	active, ok, err := s.GetActiveModelID(ctx)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrActiveModelUnset
	}

	blob, err := sqlitevec.SerializeFloat32(q.Vector)
	if err != nil {
		return nil, fmt.Errorf("store.KNNSearch: serialize vector: %w", err)
	}

	// The two invariant constraints — model_id and kind — are baked
	// into the base predicate list, never conditional. Partition
	// filters append only when non-empty; a missing source/scope
	// legitimately means "across all values of that partition axis".
	// The `k = ?` value and the candidate IN-set change from one paged
	// statement to the next, so the loop below binds them per statement
	// at args[kArg] and args[keysArg].
	conds := []string{
		"embedding MATCH ?",
		"k = ?",
		"model_id = ?",
		"kind = ?",
	}
	const kArg = 1
	args := []any{blob, nil, active, string(q.Kind)}
	if q.Source != "" {
		conds = append(conds, "source = ?")
		args = append(args, q.Source)
	}
	if q.Scope != "" {
		conds = append(conds, "scope = ?")
		args = append(args, q.Scope)
	}
	keysArg := -1
	if len(q.CandidateIDs) > 0 {
		// Filter pushdown: constrain vec0 to the caller-supplied
		// candidate row-key set. Building the keys inside the single
		// KNN constructor keeps the row_key encoding (see
		// embeddingRowKey) grep-audited to this file; core never
		// constructs raw row_keys.
		//
		// The set binds as ONE JSON-array parameter unnested by
		// json_each, not one placeholder per key, so an arbitrarily
		// large candidate population stays within SQLite's
		// bind-variable limit. The subquery form also keeps the
		// predicate an IN for any set size: SQLite rewrites a
		// one-element literal `IN (?)` to `= ?`, which vec0 applies
		// AFTER the top-k rather than as a KNN pre-filter, so a lone
		// candidate outside the unfiltered top-k would be silently
		// lost. vec0 uses the IN set only for membership, so a
		// duplicate key adds no row. candidateKeysJSON builds it.
		//
		// Unembedded candidates are dropped from the IN-set here, because
		// sqlite-vec v0.1.6 blanks the whole KNN otherwise. With a TEXT
		// primary key, vec0 resolves every IN-set key to its internal
		// rowid via `SELECT rowid FROM embeddings_rowids WHERE id = ?`.
		// When one key has no row, that lookup fails, and vec0 abandons
		// the query but still reports success (the failure code lands in
		// a shadowed local in vec0Filter_knn). The result is an empty
		// cursor and no error. Ingest lag (items not embedded yet) or a
		// model upgrade (every key under the new model missing until
		// re-embedded) would therefore blank semantic and hybrid results
		// for every caller that passes its whole filtered population.
		//
		// The filter reads embeddings_rowids.id, the exact table vec0
		// looks keys up in, so it cannot disagree with vec0 about which
		// keys exist. Recall keeps no bookkeeping of its own that could
		// stand in: pending_work is a queue, not a record of live vec0
		// rows, and query isolation keeps the query path off it. The filter runs in
		// the same statement as the KNN, so it sees the same snapshot as
		// vec0's own lookup and a concurrent DeleteEmbedding cannot slip
		// between them.
		//
		// This depends on vec0's shadow-table layout: a TEXT primary key
		// is mapped through `<table>_rowids(id TEXT UNIQUE)`. If a future
		// sqlite-vec renames that table or column, this query fails with
		// "no such table" or "no such column" rather than going silent.
		// The column is qualified as `r.id` on purpose. json_each also
		// exposes an `id` column, so a bare `id` would silently bind to
		// json_each.id after a rename. That would empty the IN-set and
		// blank the KNN with no error, which is this same bug again.
		//
		// If no candidate survives, the IN constraint still applies over
		// an empty set, so the KNN returns no rows. There is deliberately
		// no Go-side branch that drops the predicate when the filtered set
		// is empty, and that is what keeps this from widening to an
		// unconstrained KNN.
		conds = append(conds, "row_key IN (SELECT value FROM json_each(?) WHERE value IN (SELECT r.id FROM embeddings_rowids AS r))")
		keysArg = len(args)
		args = append(args, nil)
	}

	query := `SELECT row_key, distance
	          FROM embeddings
	          WHERE ` + strings.Join(conds, " AND ") + `
	          ORDER BY distance`

	// Paging (see the doc comment). remaining is the part of the
	// candidate set no earlier statement returned. Without a candidate
	// set k <= vec0MaxK, so the loop runs exactly one statement.
	//
	// A K that pages runs its statements in one read-only transaction,
	// the read_snapshot.go idiom: under WAL it holds one read snapshot
	// without taking the write lock, so a concurrent embed-worker write
	// neither blocks on it nor changes a later page. A single statement
	// is already one snapshot, so it skips the transaction.
	var db queryer = s.db
	if k > vec0MaxK {
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return nil, fmt.Errorf("store.KNNSearch: begin read tx: %w", err)
		}
		// Nothing is written, so Rollback ends the transaction on every
		// path.
		defer func() { _ = tx.Rollback() }()
		db = tx
	}
	remaining := q.CandidateIDs
	hits := make([]KNNHit, 0, k)
	for {
		pageK := min(k-len(hits), vec0MaxK)
		args[kArg] = pageK
		if keysArg >= 0 {
			keysJSON, err := candidateKeysJSON(q.Kind, remaining, active)
			if err != nil {
				return nil, fmt.Errorf("store.KNNSearch: encode candidate keys: %w", err)
			}
			args[keysArg] = keysJSON
		}
		before := len(hits)
		hits, err = appendKNNRows(ctx, db, query, args, hits)
		if err != nil {
			return nil, err
		}
		page := hits[before:]
		if len(hits) >= k || len(page) < pageK {
			return hits, nil
		}
		// Every hit carries q.Kind (the `kind = ?` constraint), so its
		// ID alone names the candidate it came from.
		returned := make(map[int64]struct{}, len(page))
		for _, h := range page {
			returned[h.ID] = struct{}{}
		}
		kept := make([]int64, 0, len(remaining))
		for _, id := range remaining {
			if _, done := returned[id]; !done {
				kept = append(kept, id)
			}
		}
		remaining = kept
	}
}

// candidateKeysJSON encodes the KNNSearch candidate IN-set: the row
// keys of ids under modelID, as one JSON array for json_each.
func candidateKeysJSON(kind EmbeddingKind, ids []int64, modelID string) (string, error) {
	keys := make([]string, len(ids))
	for i, id := range ids {
		// row_key encodes model_id (coexistence). KNNSearch builds
		// the candidate keys under the currently-active model — its
		// model_id filter already scopes to `active`, so old-model
		// rows can never leak in regardless of the caller's
		// CandidateIDs.
		keys[i] = embeddingRowKey(kind, id, modelID)
	}
	keysJSON, err := json.Marshal(keys)
	if err != nil {
		return "", err
	}
	return string(keysJSON), nil
}

// appendKNNRows runs one vec0 KNN statement built by KNNSearch on db and
// appends its rows to hits in the statement's distance order.
func appendKNNRows(ctx context.Context, db queryer, query string, args []any, hits []KNNHit) ([]KNNHit, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store.KNNSearch: query: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			rowKey string
			dist   float64
		)
		if err := rows.Scan(&rowKey, &dist); err != nil {
			return nil, fmt.Errorf("store.KNNSearch: scan: %w", err)
		}
		kind, id, _, err := parseEmbeddingRowKey(rowKey)
		if err != nil {
			return nil, fmt.Errorf("store.KNNSearch: %w", err)
		}
		hits = append(hits, KNNHit{Kind: kind, ID: id, Distance: dist})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.KNNSearch: rows: %w", err)
	}
	return hits, nil
}

// embeddingRowKey encodes (kind, id, modelID) into the single-column
// vec0 primary key. vec0 permits exactly one primary-key column, so a
// natural (kind, id, model_id) composite must be flattened.
//
// # Why model_id is in the key (upgrade coexistence)
//
// The model-upgrade acceptance asserts that
// during an upgrade, old-model and new-model vector rows for the same
// canonical (kind, id) entry COEXIST until the deferred deletion pass
// runs — the KNN model-ID filter (see KNNSearch) keeps the
// old-model rows unreachable, so the mixed state is safe. The row_key
// primary key is what makes coexistence possible: two different
// model_ids produce two different row_keys and neither displaces the
// other.
//
// # Delimiter
//
// The three components are joined with ':'. Neither kind constant
// ("item"/"chunk") contains a colon and the id is a decimal integer;
// model_ids observed to date (fake tier and TEI-served IDs) are
// colon-free tokens. parseEmbeddingRowKey uses LastIndexByte to
// tolerate a colon appearing inside a future model_id — the id is
// bounded by the first two colons and the tail is the model_id.
//
// The old two-component encoding ("<kind>:<id>") is gone; every write
// path threads the model_id through this constructor, and KNNSearch
// builds candidate keys with the same active model ID it binds for
// the model_id constraint.
func embeddingRowKey(kind EmbeddingKind, id int64, modelID string) string {
	return string(kind) + ":" + strconv.FormatInt(id, 10) + ":" + modelID
}

// embeddingRowKeyPrefix returns the "<kind>:<id>:" prefix that every
// row_key for the entry begins with, regardless of model_id. Used by
// the entry-scoped delete helper below and by any Go-side row_key
// filter that needs to accept multi-model rows for a given entry.
func embeddingRowKeyPrefix(kind EmbeddingKind, id int64) string {
	return string(kind) + ":" + strconv.FormatInt(id, 10) + ":"
}

// parseEmbeddingRowKey reverses embeddingRowKey. Returns an error on
// a malformed key so a corrupt vec0 row surfaces rather than being
// silently attributed to an item that does not exist.
//
// The model_id tail is captured verbatim so a caller (KNNSearch's
// result decoder, orphan-cleanup) can compare it to the currently-
// active ID without a second parse.
func parseEmbeddingRowKey(rowKey string) (EmbeddingKind, int64, string, error) {
	// First colon separates kind from the rest.
	i := strings.IndexByte(rowKey, ':')
	if i <= 0 {
		return "", 0, "", fmt.Errorf("malformed embedding row_key %q", rowKey)
	}
	kind := EmbeddingKind(rowKey[:i])
	if kind != EmbeddingKindItem && kind != EmbeddingKindChunk {
		return "", 0, "", fmt.Errorf("malformed embedding row_key %q: unknown kind", rowKey)
	}
	rest := rowKey[i+1:]
	// Second colon separates id from model_id. A future model_id
	// containing colons is tolerated because the id is bounded by the
	// FIRST colon in `rest`.
	j := strings.IndexByte(rest, ':')
	if j <= 0 || j == len(rest)-1 {
		return "", 0, "", fmt.Errorf("malformed embedding row_key %q: missing model_id", rowKey)
	}
	id, err := strconv.ParseInt(rest[:j], 10, 64)
	if err != nil {
		return "", 0, "", fmt.Errorf("malformed embedding row_key %q: %w", rowKey, err)
	}
	modelID := rest[j+1:]
	if modelID == "" {
		return "", 0, "", fmt.Errorf("malformed embedding row_key %q: empty model_id", rowKey)
	}
	return kind, id, modelID, nil
}
