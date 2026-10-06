package store

// Annotation write API (SR-1.6). E1 laid down the annotations table and
// the read-side attach (see items.go: attachAnnotations); this file is
// the sole production write path. The API surface is deliberately
// insert-flavored only — there is no delete/update/mutate method by
// design. SR-1.6's "annotations accumulate; no runtime operation
// removes them except the item-delete cascade" is enforced structurally
// (no symbol to call) rather than by a runtime check.
//
// # Idempotent set semantics
//
// Re-attaching an identical tag or an exact (key,value) pair is a
// success no-op — the caller sees no error and no duplicate row lands.
// The original attached_at is preserved (updating it would be a mutation
// disguised as an insert). Attaching the same key with a DIFFERENT value
// accumulates an additional row (multi-valued keys) — that is not a
// duplicate: overwriting the older value would be deletion-in-disguise
// and violate SR-1.6.
//
// # Atomicity
//
// The tags and entries are inserted inside ONE transaction; a mid-write
// failure leaves no partial annotation set. attached_at is taken once
// per call from the store's injectable clock (see Store.now) so every
// row landed by one call shares the same timestamp.
//
// # FK backstop
//
// The schema declares annotations.item_id REFERENCES items(id); the
// FK enforcement already rejects a bad insert. The pre-flight probe
// here is a cosmetic wrapper that surfaces ErrNotFound instead of a
// raw driver constraint error, so callers get a typed sentinel to
// switch on.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// AnnotationEntry is one (key, value) pair to attach to an item as a
// kv-kind annotation. Value may be the empty string — a legitimate
// "key-exists marker" per SR-1.6 (the CLI --set K= form and E10's
// structured surfaces both rely on this).
type AnnotationEntry struct {
	Key   string
	Value string
}

// AttachOutcome reports, per input in order, whether that specific
// input landed as a NEW row or was already present and treated as an
// idempotent no-op.
type AttachOutcome struct {
	// Existed is true when the input matched a row already attached to
	// the item (idempotent no-op). Otherwise a new row was inserted.
	Existed bool
}

// AttachAnnotationsResult carries the outcome slices in the same order
// as the AttachAnnotations input slices. Callers that surface a
// summary to users (the core Annotate result type, E10 bindings)
// aggregate over these.
type AttachAnnotationsResult struct {
	TagOutcomes   []AttachOutcome
	EntryOutcomes []AttachOutcome
}

// AttachAnnotations attaches the given bare tags and key/value entries
// to the item identified by itemID in one transaction. See the package
// header on this file for the idempotency + atomicity contract.
//
// A missing itemID returns ErrNotFound; callers translate that into the
// operation's typed not-found error at the layer above. Input validation
// (empty/whitespace tag, empty key) is the caller's responsibility —
// the store trusts its input shape and only enforces FK plus the
// annotations.kind CHECK. This split keeps the store single-purpose:
// core.Annotate (through AttachAnnotationsWithin) is the one production
// surface that ever calls it, and
// the validation lives with the user-facing error messages.
//
// Ordering: tags are processed before entries; within each slice,
// duplicates present in the same call collapse to one insert (the
// second occurrence is reported Existed=true). This makes the in-call
// behavior match the cross-call behavior — attaching [T,T] once has
// the same on-disk result as attaching T twice.
func (s *Store) AttachAnnotations(ctx context.Context, itemID int64, tags []string, entries []AnnotationEntry) (AttachAnnotationsResult, error) {
	return s.AttachAnnotationsWithin(ctx, itemID, tags, entries, Unrestricted())
}

// AttachAnnotationsWithin is AttachAnnotations under a conversation
// restriction (SR-12.4 item 9, the caller annotate). The restriction is
// applied by the existence probe, inside the write transaction and ahead
// of every write, so an item outside a restricted set returns ErrNotFound
// exactly as a nonexistent item does and no row is written. Because the
// probe shares the transaction with the inserts, the visibility check and
// the write see one snapshot (the same TOCTOU discipline as the existence
// check itself). Unrestricted issues the same SQL, and returns the same
// error texts, as AttachAnnotations always has.
func (s *Store) AttachAnnotationsWithin(ctx context.Context, itemID int64, tags []string, entries []AnnotationEntry, r ConversationRestriction) (AttachAnnotationsResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return AttachAnnotationsResult{}, fmt.Errorf("store.AttachAnnotations: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// FK backstop: pre-check the parent row so the caller gets
	// ErrNotFound rather than a raw driver constraint error. The FK on
	// annotations.item_id would still reject a bad insert on its own.
	// Under a restriction the same probe is the visibility check: an
	// invisible item is indistinguishable from a missing one.
	probeQ := `SELECT 1 FROM items WHERE id = ?`
	probeArgs := []any{itemID}
	if pred, pargs := r.sqlPredicate("source", "scope"); pred != "" {
		probeQ += " AND " + pred
		probeArgs = append(probeArgs, pargs...)
	}
	var probe int
	err = tx.QueryRowContext(ctx, probeQ, probeArgs...).Scan(&probe)
	if errors.Is(err, sql.ErrNoRows) {
		return AttachAnnotationsResult{}, ErrNotFound
	}
	if err != nil {
		return AttachAnnotationsResult{}, fmt.Errorf("store.AttachAnnotations: probe item: %w", err)
	}

	attachedAt := s.now().Unix()

	out := AttachAnnotationsResult{
		TagOutcomes:   make([]AttachOutcome, len(tags)),
		EntryOutcomes: make([]AttachOutcome, len(entries)),
	}

	// Within-call dedup mirrors cross-call idempotency: two identical
	// inputs in one AttachAnnotations call collapse to a single insert;
	// the later duplicate is reported Existed=true.
	seenTag := make(map[string]bool, len(tags))
	for i, tag := range tags {
		if seenTag[tag] {
			out.TagOutcomes[i] = AttachOutcome{Existed: true}
			continue
		}
		exists, err := tagExistsTx(ctx, tx, itemID, tag)
		if err != nil {
			return AttachAnnotationsResult{}, err
		}
		if exists {
			out.TagOutcomes[i] = AttachOutcome{Existed: true}
			seenTag[tag] = true
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO annotations (item_id, kind, key, value, attached_at)
			 VALUES (?, 'tag', ?, NULL, ?)`,
			itemID, tag, attachedAt,
		); err != nil {
			return AttachAnnotationsResult{}, fmt.Errorf("store.AttachAnnotations: insert tag: %w", err)
		}
		seenTag[tag] = true
	}

	type kvKey struct{ k, v string }
	seenKV := make(map[kvKey]bool, len(entries))
	for i, e := range entries {
		k := kvKey{e.Key, e.Value}
		if seenKV[k] {
			out.EntryOutcomes[i] = AttachOutcome{Existed: true}
			continue
		}
		exists, err := entryExistsTx(ctx, tx, itemID, e.Key, e.Value)
		if err != nil {
			return AttachAnnotationsResult{}, err
		}
		if exists {
			out.EntryOutcomes[i] = AttachOutcome{Existed: true}
			seenKV[k] = true
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO annotations (item_id, kind, key, value, attached_at)
			 VALUES (?, 'kv', ?, ?, ?)`,
			itemID, e.Key, e.Value, attachedAt,
		); err != nil {
			return AttachAnnotationsResult{}, fmt.Errorf("store.AttachAnnotations: insert entry: %w", err)
		}
		seenKV[k] = true
	}

	if err := tx.Commit(); err != nil {
		return AttachAnnotationsResult{}, fmt.Errorf("store.AttachAnnotations: commit: %w", err)
	}
	return out, nil
}

// tagExistsTx probes for an existing tag-kind row matching (item, key).
// The schema stores value as NULL for tags, so key alone is sufficient.
func tagExistsTx(ctx context.Context, tx *sql.Tx, itemID int64, key string) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM annotations
		 WHERE item_id = ? AND kind = 'tag' AND key = ?
		 LIMIT 1`,
		itemID, key,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store.AttachAnnotations: probe tag: %w", err)
	}
	return true, nil
}

// entryExistsTx probes for an existing kv-kind row matching (item, key,
// value). Uses plain "=" comparison on value; kv rows always carry a
// non-NULL value (empty string is allowed) so IS-NULL handling is
// unnecessary here.
func entryExistsTx(ctx context.Context, tx *sql.Tx, itemID int64, key, value string) (bool, error) {
	var one int
	err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM annotations
		 WHERE item_id = ? AND kind = 'kv' AND key = ? AND value = ?
		 LIMIT 1`,
		itemID, key, value,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("store.AttachAnnotations: probe entry: %w", err)
	}
	return true, nil
}
