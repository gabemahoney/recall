package core

// The visibility decision (SR-12.1, SR-12.4, SR-12.5).
//
// Every core read entry point (Query, QueryPage, QueryPageStateDir), the
// caller write (Annotate, AnnotateStateDir) and Status take a Visibility
// as a required parameter. A decision is one of two things:
//
//   - open (OpenVisibility): an explicit choice meaning every row is
//     visible, today's behaviour;
//   - restricted (RestrictedVisibility): only the rows of a set of
//     (source, scope) conversations are visible. An empty set is valid and
//     sees nothing.
//
// The zero Visibility is "no decision". It is never read as open: an
// entry point that receives it returns *MissingVisibilityError before any
// data read. Open mode is itself an explicit decision; there is no
// implicit see-everything default. Status is the one exception to the
// error: it always answers (SR-14.1), so it treats a missing decision like
// a restricted one and withholds its message-derived numbers instead.
//
// # Where it is enforced
//
// Core converts the decision to a store.ConversationRestriction at each
// entry point, through the one conversion (StoreRestriction), and passes
// that value to every store call on the read path, so store query
// construction restricts the candidate population before ranking, LIMIT
// and counting. Bindings only choose which decision to pass; they compute
// no visibility.
//
// # Relation to the access gate
//
// The decision is separate from the Deployment and its SR-11.3 access gate
// (access.go): the decision carries no deployment state and the deployment
// carries no decision. On every gated entry point the access gate runs
// first, then the missing-decision check, and both run before validation,
// cursor decode, the availability gate, opening the store and any data
// read. An open decision never bypasses the access gate.
//
// # Cursors
//
// A decision carries no caller identity and is never serialised into a
// cursor: a resumed page is evaluated under the decision passed with that
// call (SR-12.5). MarshalJSON refuses, so it cannot leak into one by
// accident.

import (
	"errors"
	"slices"

	"github.com/gabemahoney/recall/internal/store"
)

// ConversationKey names one conversation by (source, scope). For a
// connector item that is the instance name and the conversation's native
// ID; for legacy and corpus items it is their existing source and scope.
// A key with an empty scope matches nothing: an item with no scope belongs
// to no conversation.
type ConversationKey struct {
	Source string
	Scope  string
}

// visibilityKind discriminates a Visibility. Its zero value is "no
// decision".
type visibilityKind uint8

const (
	visibilityNone visibilityKind = iota
	visibilityOpen
	visibilityRestricted
)

// Visibility is the explicit visibility decision every core read entry
// point requires. Build it with OpenVisibility or RestrictedVisibility;
// the zero value means no decision and fails closed. A Visibility is
// immutable once built.
type Visibility struct {
	kind  visibilityKind
	convs []ConversationKey
}

// OpenVisibility returns the explicit open decision: every row is
// visible. Every surface, the eval tools and testkit pass it until callers
// are resolved.
func OpenVisibility() Visibility {
	return Visibility{kind: visibilityOpen}
}

// RestrictedVisibility returns a decision under which only the rows of
// convs are visible. An empty or nil convs is a valid decision that sees
// nothing. convs is copied.
func RestrictedVisibility(convs []ConversationKey) Visibility {
	return Visibility{kind: visibilityRestricted, convs: slices.Clone(convs)}
}

// IsOpen reports whether v is the explicit open decision.
func (v Visibility) IsOpen() bool { return v.kind == visibilityOpen }

// IsRestricted reports whether v is a restricted decision (possibly with
// an empty set). The zero value is neither open nor restricted.
func (v Visibility) IsRestricted() bool { return v.kind == visibilityRestricted }

// MarshalJSON refuses: a decision is never serialised (SR-12.5).
func (v Visibility) MarshalJSON() ([]byte, error) {
	return nil, errors.New("core: a visibility decision is not serialisable")
}

// ErrVisibilityMissing is the sentinel every MissingVisibilityError
// unwraps to. It is distinct from ErrAccessRefused.
var ErrVisibilityMissing = errors.New("core: read refused: no visibility decision")

// MissingVisibilityError is the fail-closed error a read entry point
// returns when it receives no visibility decision (the zero Visibility).
// Its text is fixed and generic: no message-derived data and no
// conversation identifier. It is not an *AccessRefusalError and does not
// unwrap to ErrAccessRefused.
type MissingVisibilityError struct{}

// Error returns the fixed text.
func (*MissingVisibilityError) Error() string { return ErrVisibilityMissing.Error() }

// Unwrap so errors.Is(err, ErrVisibilityMissing) succeeds.
func (*MissingVisibilityError) Unwrap() error { return ErrVisibilityMissing }

// StoreRestriction is the ONE conversion from a decision to the store's
// restriction value. Open converts to store.Unrestricted(), restricted to
// store.RestrictToConversations over its set, and the zero value (no
// decision) to *MissingVisibilityError, never to a store value.
func (v Visibility) StoreRestriction() (store.ConversationRestriction, error) {
	switch v.kind {
	case visibilityOpen:
		return store.Unrestricted(), nil
	case visibilityRestricted:
		keys := make([]store.ConversationKey, len(v.convs))
		for i, c := range v.convs {
			keys[i] = store.ConversationKey{Source: c.Source, Scope: c.Scope}
		}
		return store.RestrictToConversations(keys), nil
	default:
		return store.ConversationRestriction{}, &MissingVisibilityError{}
	}
}
