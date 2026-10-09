package core

// Annotate operation (SR-6 + SR-7.1). This file is THE single core
// implementation of annotate; the CLI binds it today and the
// recall_annotate MCP tool maps onto the same entry point, sharing
// the reference union, validation errors, and result type.
//
// # Admin only
//
// Bots are read-only on messages (b.hat): they keep what they want to
// remember in Topics. Annotate is therefore an admin write, under the
// operator-command check (operator.go, Deployment.AuthorizeOperator):
// every call proceeds in open mode, and in a connector deployment,
// enforced or disabled, or under a config error only a declaration
// matching the admin secret does. Every other caller, a declared bot
// poster, no declaration or a wrong secret, gets *OperatorRefusalError
// ("admin caller required") before the caller gate and everything else,
// so a refused annotate reads, writes and creates nothing. Admin then
// passes the caller gate (access.go) unchanged: a config error still
// refuses it there. Existing annotation rows stay readable and
// filterable; nothing here touches the read path.
//
// # Discipline
//
//   - Annotate touches the store only, through
//     Store.LookupItemByExternalIDWithin and Store.AttachAnnotationsWithin.
//     It does NOT enqueue pending work, does NOT invoke the embedder,
//     and does NOT touch canonical items / FTS / vec0 rows. Annotation
//     changes filterability only — the canonical row, FTS content, and
//     embedding rows are byte-for-byte unchanged after Annotate returns.
//   - Synchronous-visibility contract: the write is a plain SQLite
//     transaction that commits before Annotate returns; a query
//     filtering on the new tag/entry — issued immediately after, in the
//     same process or a separate one — sees the annotation. There is
//     no drain, no worker, no wait.
//   - Concurrency: multiple concurrent callers ride E1's WAL +
//     busy_timeout serialization; the idempotent set semantics on
//     Store.AttachAnnotations make races benign — a duplicate second
//     writer converges on the same row set. No new locking.

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gabemahoney/recall/internal/store"
)

// ItemRefKind discriminates the two ways an item can be named on the
// annotate boundary. Shaped as a small enum so E10's structured
// bindings (MCP tool arg, CLI flag) map onto it directly without a
// second translation layer.
type ItemRefKind string

const (
	// ItemRefInternalID names an item by its stable internal integer
	// ID (SR-1.2).
	ItemRefInternalID ItemRefKind = "internal_id"
	// ItemRefExternalID names an item by (source, external_id), the
	// upstream-system natural key. Both fields are required.
	ItemRefExternalID ItemRefKind = "external_id"
)

// ItemRef is the union type for the annotate boundary: either an
// internal ID or a (source, external ID) pair. Callers set Kind to
// pick the discriminator. Constructors below enforce the shape so
// downstream code can trust Kind matches the populated fields.
type ItemRef struct {
	Kind       ItemRefKind
	ID         int64  // populated when Kind == ItemRefInternalID
	Source     string // populated when Kind == ItemRefExternalID
	ExternalID string // populated when Kind == ItemRefExternalID
}

// ItemRefByID builds an internal-ID reference.
func ItemRefByID(id int64) ItemRef {
	return ItemRef{Kind: ItemRefInternalID, ID: id}
}

// ItemRefByExternal builds a (source, external ID) reference.
func ItemRefByExternal(source, externalID string) ItemRef {
	return ItemRef{Kind: ItemRefExternalID, Source: source, ExternalID: externalID}
}

// AnnotateEntry is one key/value pair to attach as a kv-kind
// annotation. Value may be the empty string — a legitimate
// key-exists marker per SR-1.6; E10 inherits this shape verbatim.
type AnnotateEntry struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// AnnotateRequest is the full input shape for the operation. Zero tags
// AND zero entries together is a validation error — a no-op annotate
// is almost certainly a caller mistake and the error names the
// requirement explicitly.
//
// Caller is the caller's declaration (SR-11.1; see caller.go), an input
// to the access gate only; it is never written anywhere. The zero value
// is no declaration.
type AnnotateRequest struct {
	Ref     ItemRef
	Tags    []string
	Entries []AnnotateEntry
	Caller  CallerDeclaration
}

// AnnotateResult summarises what landed. NewTags/NewEntries carry the
// inputs that inserted a new row; ExistingTags/ExistingEntries carry
// the inputs that were idempotent no-ops (already-present rows). E10
// serialises this result type verbatim, so field additions must be
// backward-compatible.
type AnnotateResult struct {
	// ItemID is the resolved internal ID of the annotated item.
	ItemID int64 `json:"item_id"`

	// NewTags lists the input tags that landed as new rows.
	NewTags []string `json:"new_tags"`
	// ExistingTags lists the input tags that were idempotent no-ops.
	ExistingTags []string `json:"existing_tags"`

	// NewEntries lists the input entries that landed as new rows.
	NewEntries []AnnotateEntry `json:"new_entries"`
	// ExistingEntries lists the input entries that were idempotent
	// no-ops (an exact (key,value) row already existed).
	ExistingEntries []AnnotateEntry `json:"existing_entries"`
}

// ErrEmptyAnnotate is the sentinel wrapped by EmptyAnnotateError. It
// exists so bindings that only need to know "the caller supplied no
// annotations" can errors.Is-check without pulling in the concrete
// type.
var ErrEmptyAnnotate = errors.New("core.Annotate: no tags or entries")

// EmptyAnnotateError is returned when a request carries zero tags AND
// zero entries. The message names the CLI flag pair so users see the
// same wording regardless of which surface they hit.
type EmptyAnnotateError struct{}

func (e *EmptyAnnotateError) Error() string {
	return "core.Annotate: at least one --tag or --set is required"
}

func (e *EmptyAnnotateError) Unwrap() error { return ErrEmptyAnnotate }

// ErrInvalidAnnotationInput is the sentinel wrapped by
// InvalidAnnotationInputError.
var ErrInvalidAnnotationInput = errors.New("core.Annotate: invalid annotation input")

// InvalidAnnotationInputError names the specific input (an empty /
// whitespace-only tag, or an empty key) that failed validation. Value
// carries the offending literal when relevant so error messages can
// echo it back to the user.
type InvalidAnnotationInputError struct {
	// Field is either "tag" or "key" — the input kind that failed.
	Field string
	// Index is the offset into the input slice, so callers can point
	// the user at the specific bad input in a batch.
	Index int
	// Reason is a short human-readable explanation.
	Reason string
}

func (e *InvalidAnnotationInputError) Error() string {
	return fmt.Sprintf("core.Annotate: invalid %s at index %d: %s", e.Field, e.Index, e.Reason)
}

func (e *InvalidAnnotationInputError) Unwrap() error { return ErrInvalidAnnotationInput }

// ErrItemNotFound is the shared sentinel both not-found variants wrap.
// Callers that don't care which reference form was used can
// errors.Is-check against this one value.
var ErrItemNotFound = errors.New("core.Annotate: item not found")

// ItemNotFoundByIDError is returned when the ItemRef named an internal
// ID and no such item exists.
type ItemNotFoundByIDError struct {
	ID int64
}

func (e *ItemNotFoundByIDError) Error() string {
	return fmt.Sprintf("core.Annotate: item not found by internal id %d", e.ID)
}

func (e *ItemNotFoundByIDError) Unwrap() error { return ErrItemNotFound }

// ItemNotFoundByExternalIDError is returned when the ItemRef named a
// (source, external ID) pair and no such item exists.
type ItemNotFoundByExternalIDError struct {
	Source     string
	ExternalID string
}

func (e *ItemNotFoundByExternalIDError) Error() string {
	return fmt.Sprintf("core.Annotate: item not found by external id %s/%s", e.Source, e.ExternalID)
}

func (e *ItemNotFoundByExternalIDError) Unwrap() error { return ErrItemNotFound }

// ErrInvalidItemRef is returned when the reference union is malformed
// (unknown Kind, missing fields for the declared Kind).
var ErrInvalidItemRef = errors.New("core.Annotate: invalid item reference")

// AnnotateOption tunes one Annotate invocation. Variadic-option shape
// so callers that need no gate (test entry points, in-process
// invocations) pass no options, while surface bindings (CLI, MCP)
// thread the SR-8 ingest-refusal gate through WithIngestAvailability.
type AnnotateOption func(*annotateConfig)

type annotateConfig struct {
	// ingest, when non-nil, is the SR-8 ingest-refusal gate consulted
	// BEFORE any store touch. See core/status.go for the shape and the
	// IngestRefusalError contract. A nil checker is a no-op so unit
	// tests that dial Annotate directly stay green.
	ingest IngestChecker
	// deployment, when non-nil, is the resolved deployment the admin-only
	// check (requireAnnotateAdmin) and then the access gate (access.go)
	// check first. Nil is open mode's no-op. Set via WithWriteDeployment.
	deployment *Deployment
	// withholdUpgradeCounts records that an access gate already taken
	// classified a caller whose ingest refusal may not carry the upgrade
	// done and total counts (SR-14.2). Set only by withoutWriteGate.
	withholdUpgradeCounts bool
}

// WithIngestAvailability installs the SR-8 ingest-refusal gate on an
// Annotate invocation (E15 D4). When set, Annotate consults the
// checker BEFORE zero-payload / validation / store touch and, when
// the checker returns refuse=true, returns *IngestRefusalError with
// the verbatim reason string. Unset preserves the pre-gate behaviour.
func WithIngestAvailability(c IngestChecker) AnnotateOption {
	return func(cfg *annotateConfig) { cfg.ingest = c }
}

// Annotate attaches the requested tags and entries to the referenced
// item and returns a summary of what landed vs. what was an idempotent
// no-op. The write is one transaction (see Store.AttachAnnotations)
// and commits before Annotate returns — a query filtering on any of
// the new tags/entries issued after Annotate returns will see them
// (synchronous-visibility contract).
//
// Validation errors do not touch the store: on the first invalid input
// nothing is written and the operation returns a typed error naming
// which input failed.
//
// When WithIngestAvailability is set (surface bindings always set it),
// the SR-8 ingest-refusal gate runs BEFORE zero-payload rejection so a
// caller that hits the gate sees the SAME reason string every other
// ingest entry point returns — most importantly, the byte-identical
// "upgrade in progress" text the query gate produces when an upgrade is
// in flight (E15 D4 gate reuse).
//
// vis is the caller's visibility decision (SR-12.1, SR-12.4 item 9),
// required: the admin-only check (requireAnnotateAdmin) runs first, then
// the SR-11.3 access gate, then the zero Visibility (no decision) fails
// closed with *MissingVisibilityError, all before the ingest gate,
// validation and any store access. Under a restricted
// decision an item outside the visible set is not found: by either
// reference form it returns the same typed not-found, with the same text,
// as a nonexistent item, and nothing is written. The check rides inside
// the write transaction (Store.AttachAnnotationsWithin's existence probe),
// and the external-ID resolution is restricted too.
func Annotate(ctx context.Context, s *store.Store, req AnnotateRequest, vis Visibility, opts ...AnnotateOption) (AnnotateResult, error) {
	var cfg annotateConfig
	for _, o := range opts {
		o(&cfg)
	}
	// Admin only (see the file comment): first of all, so every caller
	// but admin sees the one refusal. Reads nothing; no-op in open mode.
	if err := requireAnnotateAdmin(req.Caller, vis, cfg.deployment); err != nil {
		return AnnotateResult{}, err
	}
	// SR-11.3 caller gate (access.go): before the ingest gate,
	// validation, item-reference resolution and any other store access.
	// A gated decision becomes the gate's outcome; a deployment option
	// narrows the decision. No-op in open mode. A refused annotate writes
	// nothing.
	vis, aud, err := accessDecision(ctx, storeRecords(s), req.Caller, vis, cfg.deployment)
	if err != nil {
		return AnnotateResult{}, err
	}
	// SR-12.1 missing-decision check: right after the access gate, before
	// the ingest gate and any store access. restr is the one conversion of
	// the decision both store calls below receive.
	restr, err := vis.StoreRestriction()
	if err != nil {
		return AnnotateResult{}, err
	}
	// SR-8 ingest-refusal gate (E15 D4). Runs FIRST so a caller hitting
	// the gate never sees a downstream validation error mask the real
	// reason — an upgrade-in-progress refusal must land verbatim, with
	// its counts only for an audience that may see them (SR-14.2).
	if err := checkCallerIngestGate(ctx, cfg.ingest, cfg.withholdUpgradeCounts || aud.withholdsUpgradeCounts()); err != nil {
		return AnnotateResult{}, err
	}
	// 1) Zero-payload rejection — the ticket names this explicitly so
	//    a caller who forgot both flags gets an unambiguous message.
	if len(req.Tags) == 0 && len(req.Entries) == 0 {
		return AnnotateResult{}, &EmptyAnnotateError{}
	}

	// 2) Per-input validation. Empty/whitespace tag rejected; empty
	//    key rejected; empty VALUE explicitly allowed (key-exists
	//    marker, SR-1.6 caller pattern).
	for i, t := range req.Tags {
		if strings.TrimSpace(t) == "" {
			return AnnotateResult{}, &InvalidAnnotationInputError{
				Field:  "tag",
				Index:  i,
				Reason: "empty or whitespace-only",
			}
		}
	}
	for i, e := range req.Entries {
		if e.Key == "" {
			return AnnotateResult{}, &InvalidAnnotationInputError{
				Field:  "key",
				Index:  i,
				Reason: "empty",
			}
		}
	}

	// 3) Resolve the item reference. Distinct typed not-found errors
	//    name which reference form was used; callers can switch on
	//    either the concrete type or the shared ErrItemNotFound.
	itemID, err := resolveItemRef(ctx, s, req.Ref, restr)
	if err != nil {
		return AnnotateResult{}, err
	}

	// 4) One transaction to the store. Idempotency handled there.
	//    The existence probe rides INSIDE that transaction (see
	//    Store.AttachAnnotations) so a concurrent delete between
	//    step 3's resolution and this attach surfaces as the typed
	//    not-found rather than an FK constraint error. Any
	//    ErrNotFound out of AttachAnnotations is translated into
	//    the reference-form-specific typed error below. The probe also
	//    applies the visibility restriction, so an item the caller cannot
	//    see is the same not-found as a missing one, and is checked in
	//    the same transaction as the writes.
	entries := make([]store.AnnotationEntry, len(req.Entries))
	for i, e := range req.Entries {
		entries[i] = store.AnnotationEntry{Key: e.Key, Value: e.Value}
	}
	attached, err := s.AttachAnnotationsWithin(ctx, itemID, req.Tags, entries, restr)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return AnnotateResult{}, notFoundForRef(req.Ref, itemID)
		}
		return AnnotateResult{}, fmt.Errorf("core.Annotate: attach: %w", err)
	}

	// 5) Bucket the per-input outcomes into new vs. existing so
	//    downstream surfaces can render "attached X, already had Y"
	//    without re-inspecting outcome slices.
	out := AnnotateResult{ItemID: itemID}
	for i, o := range attached.TagOutcomes {
		if o.Existed {
			out.ExistingTags = append(out.ExistingTags, req.Tags[i])
		} else {
			out.NewTags = append(out.NewTags, req.Tags[i])
		}
	}
	for i, o := range attached.EntryOutcomes {
		if o.Existed {
			out.ExistingEntries = append(out.ExistingEntries, req.Entries[i])
		} else {
			out.NewEntries = append(out.NewEntries, req.Entries[i])
		}
	}
	return out, nil
}

// AnnotateStateDir opens the store for stateDir, runs Annotate, and
// closes. Symmetric with QueryPageStateDir so cmd/recall never imports
// internal/store directly (SR-7.1). The variadic opts thread through
// verbatim — the CLI passes WithIngestAvailability to inherit the
// SR-8 gate in a standalone `recall annotate` process.
//
// vis is the required visibility decision. The admin-only check runs
// first, reading nothing, then the access gate, reading the database
// read-only (accessDecisionStateDir), and then the missing-decision
// check; all refuse before the store is opened, so a refused call creates
// no database. Annotate then runs under the gate's outcome, without
// running either check again.
func AnnotateStateDir(ctx context.Context, stateDir string, req AnnotateRequest, vis Visibility, opts ...AnnotateOption) (AnnotateResult, error) {
	var cfg annotateConfig
	for _, o := range opts {
		o(&cfg)
	}
	// The admin-only check and the access gate refuse before the store
	// is opened.
	if err := requireAnnotateAdmin(req.Caller, vis, cfg.deployment); err != nil {
		return AnnotateResult{}, err
	}
	vis, aud, err := accessDecisionStateDir(ctx, stateDir, req.Caller, vis, cfg.deployment)
	if err != nil {
		return AnnotateResult{}, err
	}
	// So does a missing decision.
	if _, err := vis.StoreRestriction(); err != nil {
		return AnnotateResult{}, err
	}
	s, err := store.Open(stateDir)
	if err != nil {
		return AnnotateResult{}, err
	}
	defer func() { _ = s.Close() }()
	gated := append(append([]AnnotateOption(nil), opts...), withoutWriteGate(aud))
	return Annotate(ctx, s, req, vis, gated...)
}

// requireAnnotateAdmin is annotate's admin-only check (see the file
// comment): the operator-command check (Deployment.AuthorizeOperator) on
// every deployment the call carries, the gated decision's and the
// WithWriteDeployment option's, against the request's declaration. It
// reads nothing. A call that carries no deployment (an explicit decision
// alone: test entry points, and the inner call of AnnotateStateDir, whose
// check has already run) is not checked, as the caller gate is not.
func requireAnnotateAdmin(caller CallerDeclaration, vis Visibility, d *Deployment) error {
	if vis.kind == visibilityGated {
		if err := vis.gate.AuthorizeOperator(caller); err != nil {
			return err
		}
	}
	if d != nil {
		return d.AuthorizeOperator(caller)
	}
	return nil
}

// notFoundForRef maps a store-level ErrNotFound (raised from inside
// the AttachAnnotations transaction) back into the reference-form-
// specific typed not-found. resolvedID is the internal ID the ref
// resolved to at step 3 — used verbatim for the by-ID variant and
// preserved on the by-external-ID variant so callers can report which
// row went missing.
func notFoundForRef(ref ItemRef, resolvedID int64) error {
	switch ref.Kind {
	case ItemRefInternalID:
		return &ItemNotFoundByIDError{ID: ref.ID}
	case ItemRefExternalID:
		return &ItemNotFoundByExternalIDError{Source: ref.Source, ExternalID: ref.ExternalID}
	default:
		// resolveItemRef would have already returned ErrInvalidItemRef
		// on an unknown Kind, so this branch is unreachable in practice.
		return &ItemNotFoundByIDError{ID: resolvedID}
	}
}

// resolveItemRef turns an ItemRef into an internal item ID. Malformed
// references return ErrInvalidItemRef; a well-formed reference to a
// missing item returns the reference-form-specific typed not-found
// error.
//
// restr is the caller's conversation restriction. The external-ID lookup
// applies it, so an invisible item resolves to the same typed not-found as
// a nonexistent one. This lookup runs before the write transaction; it is
// not the enforcement point on its own: the existence probe inside
// AttachAnnotationsWithin re-applies the restriction in the transaction
// for both reference forms.
func resolveItemRef(ctx context.Context, s *store.Store, ref ItemRef, restr store.ConversationRestriction) (int64, error) {
	switch ref.Kind {
	case ItemRefInternalID:
		if ref.ID <= 0 {
			return 0, fmt.Errorf("%w: internal_id must be > 0", ErrInvalidItemRef)
		}
		// Existence is verified inside the AttachAnnotations
		// transaction (SR-1.5, E11 Task 2 TOCTOU fix): a pre-flight
		// probe outside the tx opens a race with concurrent delete
		// propagation where the item vanishes between probe and
		// attach, surfacing an FK-backstop infra error rather than
		// the typed not-found. The store returns ErrNotFound from
		// inside the tx; the caller (Annotate step 4) translates that
		// into the reference-form-specific typed error via
		// notFoundForRef.
		return ref.ID, nil

	case ItemRefExternalID:
		if ref.Source == "" || ref.ExternalID == "" {
			return 0, fmt.Errorf("%w: external_id requires both source and external_id", ErrInvalidItemRef)
		}
		it, err := s.LookupItemByExternalIDWithin(ctx, ref.Source, ref.ExternalID, restr)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return 0, &ItemNotFoundByExternalIDError{Source: ref.Source, ExternalID: ref.ExternalID}
			}
			return 0, fmt.Errorf("core.Annotate: lookup by external id: %w", err)
		}
		return it.ID, nil

	default:
		return 0, fmt.Errorf("%w: unknown kind %q", ErrInvalidItemRef, string(ref.Kind))
	}
}
