// Package ingest defines the seam every recall data source plugs into:
// a single Go interface delivering three event kinds — new
// item, edit, delete — and a core-provided sink that receives them.
//
// # Architecture
//
// The shape is PUSH: the service core hands the ingester a Sink, the
// ingester calls Sink.Emit per event, and the sink — implemented in
// internal/core — performs ALL store effects (canonical write, FTS
// write, pending-work enqueue). No ingester ever touches the store
// directly; this package deliberately does not import internal/store so
// the constraint is grep-auditable.
//
// The value of this shape is the extensibility clause: adding a
// new source is "implement Ingester" and nothing else. Query, filter,
// and index maintenance code never changes when a source is added,
// because those live behind the sink in core.
//
// # Event model
//
//   - New item: the full canonical shape (source, external ID, scope,
//     timestamp, author, source ref, text, metadata blob). Core turns
//     this into an items row + FTS row + chunk/embed pending work in
//     one transaction.
//   - Edit: external ID plus new content. Core enqueues an
//     edit-propagate pending row ONLY — no in-place mutation, no
//     re-chunk, no re-embed. The propagation handlers perform those changes.
//   - Delete: external ID. Core enqueues a delete-propagate pending row
//     ONLY. Same reasoning as edit.
//
// Edits and deletes are enqueue-only in the ingest sink by design:
// the queue is the audit trail consumed by the propagation handlers.
// This separates ingest from propagation with a well-defined input contract.
//
// # Connectors
//
// A connector instance (an operator-named, configured source) plugs in
// through the Connector interface in connector.go, which extends this
// seam; there is no second ingest framework. The rule is: report the
// present, recall keeps history. A connector reports what is true now
// — messages (new, edited, deleted), poster reports, conversation
// descriptors and membership reports — and recall records when it
// observed each fact. No contract type has a field for name history,
// membership history or change timestamps.
//
// A connector is pulled, not pushed: the core cycle runner
// (internal/connector) asks it for conversations, membership, posters
// and pages of messages, and core owns scheduling, backfill, cursors,
// catch-up, idempotency, edit detection and health. Message emissions
// reach the store only through core.IngestSink and its ingest gate.
// Failures are reported in the closed ErrorClass set
// (connector_errors.go).
//
// This package and every connector package import nothing from
// internal/store.
package ingest

import (
	"context"
	"time"
)

// Kind discriminates the three event shapes. Values are stable strings
// so events can be serialized (see internal/ingest/testingester/format.go
// for the corpus file format that reuses these values).
type Kind string

const (
	KindNewItem Kind = "new"
	KindEdit    Kind = "edit"
	KindDelete  Kind = "delete"
)

// NewItem carries the full canonical shape of a freshly-observed item.
// Field semantics match core.Item; MetadataJSON is an opaque
// source-defined blob the store persists verbatim.
type NewItem struct {
	Source       string
	ExternalID   string
	Scope        string
	Timestamp    time.Time
	Author       string
	SourceRef    string
	Text         string
	MetadataJSON string
}

// Edit says: the upstream item identified by (Source, ExternalID) now
// has NewText. The ingest sink does not rewrite the canonical row; it only records
// that a propagation is owed.
type Edit struct {
	Source     string
	ExternalID string
	NewText    string
}

// Delete says: the upstream item identified by (Source, ExternalID) is
// gone. The ingest sink does not remove the canonical row; it only records that a
// propagation is owed.
type Delete struct {
	Source     string
	ExternalID string
}

// Event is one ingester emission. Exactly one of NewItem / Edit /
// Delete is non-nil, matching Kind. A single struct (rather than a
// sealed interface) keeps events trivially serializable, which is what
// the testingester corpus file format depends on.
type Event struct {
	Kind    Kind     `json:"kind"`
	NewItem *NewItem `json:"new_item,omitempty"`
	Edit    *Edit    `json:"edit,omitempty"`
	Delete  *Delete  `json:"delete,omitempty"`
}

// Sink is the core-provided receiver. An ingester calls Emit once per
// event, in the order events occurred upstream. The sink is
// responsible for all persistence; the ingester is responsible for
// nothing beyond producing events.
//
// Emit is synchronous: if it returns an error, the ingester should
// stop and propagate. Emit is safe to call only from the goroutine
// running the ingester unless the concrete sink documents otherwise.
type Sink interface {
	Emit(ctx context.Context, ev Event) error
}

// Ingester is the seam. Run consumes some upstream source and emits
// events into sink until it is done or ctx is cancelled. Returning nil
// means "source exhausted cleanly"; any error should describe why the
// source could not continue.
//
// Implementations MUST NOT retain sink past the Run call and MUST NOT
// call the store directly. Adding a new Ingester requires no changes
// to query/filter code anywhere — that is the guarantee this
// interface encodes.
type Ingester interface {
	Run(ctx context.Context, sink Sink) error
}
