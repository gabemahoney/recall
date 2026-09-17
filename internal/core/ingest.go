package core

// Core-owned ingest dispatch (SR-2.1). Ingesters push events into a
// Sink; this file implements that sink and performs ALL store effects
// so no ingester ever writes to the store directly. The structural
// audit is in internal/ingest: that package does not import
// internal/store, and it never will.
//
// # Dispatch policy
//
//   - new-item → InsertItem in one transaction with two pending rows
//     (chunk, embed). The item is queryable and its background work is
//     enqueued atomically.
//   - edit → enqueue an edit-propagate row ONLY. No in-place mutation
//     of the canonical row, no re-chunk, no re-embed. E11 owns that.
//   - delete → enqueue a delete-propagate row ONLY. Same reasoning.
//
// # Unknown external ID on edit/delete
//
// Decision (least-committal): STILL DURABLY ENQUEUE the propagation
// with an "unresolved":true marker in the payload, and log via the
// returned error only when the store itself fails. Rationale:
//
//   - Enqueue-only is the whole point of E1 — refusing to record the
//     event would drop upstream signal on the floor.
//   - Returning a typed error would force every ingester to invent a
//     buffering / retry policy, which is exactly the coupling SR-2.1's
//     seam is meant to prevent.
//   - A payload marker gives E11 a cheap signal to decide policy (skip,
//     retry-once, resurrect-and-apply) without needing to re-derive
//     the "was this ever a known item?" question.
//
// Ordering matters: an edit or delete that arrives before its
// new-item event is a common upstream reorder; parking it in the queue
// with the marker preserves the signal until the ingester (or an
// operator) resolves it.
//
// This function NEVER panics on unknown external IDs — the only errors
// returned are IO / store failures.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// IngestSink is the core-side implementation of ingest.Sink. It holds
// the one Store the dispatch writes through and knows the pending-work
// kinds each event turns into.
//
// Construct with NewIngestSink; the zero value is not usable.
type IngestSink struct {
	s *store.Store
	// ingest is the SR-8 ingest-refusal gate consulted at the top of
	// every Emit call (E15 D4). Nil is legal — tests and pre-E14
	// callers that build a sink directly skip the gate. Surface wiring
	// (serve.Runtime.NewIngestSink) sets it once availability is
	// assembled so the tail's dispatcher, cold-start backfill, and
	// gap-repair all inherit the SAME refusal decision.
	ingest IngestChecker
}

// IngestSinkOption tunes NewIngestSink. Variadic-option shape so
// pre-E15 in-process callers (unit tests, worker tests that construct
// a sink over a fresh store) keep the one-argument constructor while
// surface wiring threads WithSinkIngestAvailability to inherit the
// SR-8 refusal gate.
type IngestSinkOption func(*IngestSink)

// WithSinkIngestAvailability installs the SR-8 ingest-refusal gate on
// an IngestSink. When set, every Emit call consults the checker BEFORE
// touching the store; on refusal Emit returns *IngestRefusalError with
// the verbatim reason string. Unset preserves the pre-gate behaviour.
func WithSinkIngestAvailability(c IngestChecker) IngestSinkOption {
	return func(s *IngestSink) { s.ingest = c }
}

// NewIngestSink wraps a Store as an ingest.Sink. The sink retains the
// Store pointer for the lifetime of any ingester it is passed to.
func NewIngestSink(s *store.Store, opts ...IngestSinkOption) *IngestSink {
	sink := &IngestSink{s: s}
	for _, o := range opts {
		o(sink)
	}
	return sink
}

// SetIngestAvailability late-binds the SR-8 ingest-refusal gate on a
// sink after construction. cmd/recall/serve.go builds the runtime's
// canonical ingest sink BEFORE the availability provider is assembled
// (the provider needs the tail composite, which is wired later), so
// the seam has to be a setter — not another constructor option. Safe
// to call from serve wiring before any Emit fires; not safe under
// concurrent Emit.
func (c *IngestSink) SetIngestAvailability(g IngestChecker) {
	if c == nil {
		return
	}
	c.ingest = g
}

// Emit dispatches one ingest event to the store per the policy above.
// It is safe to call from a single goroutine (the ingester's Run); it
// does not synchronize its own writes because the underlying *sql.DB
// serializes writers via SQLite's write lock.
func (c *IngestSink) Emit(ctx context.Context, ev ingest.Event) error {
	if c == nil || c.s == nil {
		return errors.New("core.IngestSink: nil store")
	}
	// SR-8 ingest-refusal gate (E15 D4). The SAME reason string every
	// other ingest entry point surfaces — "upgrade in progress" in
	// particular — refuses the event before any store touch. On
	// refusal the ingester's supervisor sees *IngestRefusalError; the
	// upstream tail is expected to be stopped for the duration of the
	// window (D5), so a hit here is the belt-and-braces path for any
	// caller that reached Emit while the durable state says "in
	// progress" (backfill, gap repair, tests).
	if err := checkIngestGate(ctx, c.ingest); err != nil {
		return err
	}
	switch ev.Kind {
	case ingest.KindNewItem:
		if ev.NewItem == nil {
			return errors.New("core.IngestSink: new-item event with nil payload")
		}
		return c.handleNewItem(ctx, *ev.NewItem)
	case ingest.KindEdit:
		if ev.Edit == nil {
			return errors.New("core.IngestSink: edit event with nil payload")
		}
		return c.handleEdit(ctx, *ev.Edit)
	case ingest.KindDelete:
		if ev.Delete == nil {
			return errors.New("core.IngestSink: delete event with nil payload")
		}
		return c.handleDelete(ctx, *ev.Delete)
	default:
		return fmt.Errorf("core.IngestSink: unknown event kind %q", ev.Kind)
	}
}

// handleNewItem inserts the canonical row + FTS row + chunk & embed
// pending rows in one transaction via store.InsertItem's variadic tail.
func (c *IngestSink) handleNewItem(ctx context.Context, n ingest.NewItem) error {
	it := coretype.Item{
		Source:       n.Source,
		ExternalID:   n.ExternalID,
		Scope:        n.Scope,
		Timestamp:    n.Timestamp,
		Author:       n.Author,
		SourceRef:    n.SourceRef,
		Text:         n.Text,
		MetadataJSON: n.MetadataJSON,
	}
	// The pending-work payloads carry only (source, external_id) — not
	// the freshly-assigned item ID — because InsertItem builds the
	// pending rows before LastInsertId is available inside the same
	// transaction. Downstream workers (chunker, embedder, E11) resolve
	// the item ID from (source, external_id) at drain time. The pair
	// is the authoritative identifier per SR-1.2.
	payload := newItemPendingPayload(n)
	if _, err := c.s.InsertItem(ctx, it,
		store.PendingWork{Kind: coretype.PendingChunk, PayloadJSON: payload, EnqueuedAt: n.Timestamp},
		store.PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: payload, EnqueuedAt: n.Timestamp},
	); err != nil {
		return fmt.Errorf("core.IngestSink: new item %s/%s: %w", n.Source, n.ExternalID, err)
	}
	return nil
}

func (c *IngestSink) handleEdit(ctx context.Context, e ingest.Edit) error {
	itemID, unresolved, err := c.resolveItemID(ctx, e.Source, e.ExternalID)
	if err != nil {
		return fmt.Errorf("core.IngestSink: edit %s/%s: %w", e.Source, e.ExternalID, err)
	}
	payload := editPayload{
		Source:     e.Source,
		ExternalID: e.ExternalID,
		ItemID:     itemID,
		NewText:    e.NewText,
		Unresolved: unresolved,
	}
	if err := c.s.EnqueuePending(ctx, store.PendingWork{
		Kind:        coretype.PendingEditPropagate,
		PayloadJSON: mustJSON(payload),
	}); err != nil {
		return fmt.Errorf("core.IngestSink: enqueue edit-propagate %s/%s: %w", e.Source, e.ExternalID, err)
	}
	return nil
}

func (c *IngestSink) handleDelete(ctx context.Context, d ingest.Delete) error {
	itemID, unresolved, err := c.resolveItemID(ctx, d.Source, d.ExternalID)
	if err != nil {
		return fmt.Errorf("core.IngestSink: delete %s/%s: %w", d.Source, d.ExternalID, err)
	}
	payload := deletePayload{
		Source:     d.Source,
		ExternalID: d.ExternalID,
		ItemID:     itemID,
		Unresolved: unresolved,
	}
	if err := c.s.EnqueuePending(ctx, store.PendingWork{
		Kind:        coretype.PendingDeletePropagate,
		PayloadJSON: mustJSON(payload),
	}); err != nil {
		return fmt.Errorf("core.IngestSink: enqueue delete-propagate %s/%s: %w", d.Source, d.ExternalID, err)
	}
	return nil
}

// resolveItemID looks up (source, external_id) and returns
// (itemID, unresolved, err). ErrNotFound is the "unresolved" case —
// it is NOT an error to the caller; it becomes a marker in the payload.
func (c *IngestSink) resolveItemID(ctx context.Context, source, externalID string) (int64, bool, error) {
	it, err := c.s.LookupItemByExternalID(ctx, source, externalID)
	if err == nil {
		return it.ID, false, nil
	}
	if errors.Is(err, store.ErrNotFound) {
		return 0, true, nil
	}
	return 0, false, err
}

// Payload shapes below are the ONLY contract between E1 and the E11
// propagation worker. Adding fields is safe; removing them is not.

type newItemPayload struct {
	Source     string `json:"source"`
	ExternalID string `json:"external_id"`
}

type editPayload struct {
	Source     string `json:"source"`
	ExternalID string `json:"external_id"`
	ItemID     int64  `json:"item_id,omitempty"`
	NewText    string `json:"new_text"`
	Unresolved bool   `json:"unresolved,omitempty"`
}

type deletePayload struct {
	Source     string `json:"source"`
	ExternalID string `json:"external_id"`
	ItemID     int64  `json:"item_id,omitempty"`
	Unresolved bool   `json:"unresolved,omitempty"`
}

func newItemPendingPayload(n ingest.NewItem) string {
	return mustJSON(newItemPayload{
		Source:     n.Source,
		ExternalID: n.ExternalID,
	})
}

// mustJSON encodes to JSON. The inputs are internal structs of scalars
// and strings; encoding cannot fail in practice. A panic here would be
// a programming error, not a runtime condition — but this dispatch is
// on the hot ingest path, so we prefer a returned error string over a
// panic. json.Marshal returning an error on these types would indicate
// a corrupted runtime; we fall back to a well-formed empty object.
func mustJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return string(b)
}
