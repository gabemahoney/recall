package core

// The visibility decision (SR-12.1, SR-12.4, SR-12.5).
//
// Every core read entry point (Query, QueryPage, QueryPageStateDir), the
// caller write (Annotate, AnnotateStateDir) and Status take a Visibility
// as a required parameter. A decision is one of three things:
//
//   - open (OpenVisibility): an explicit choice meaning every row is
//     visible, today's behaviour;
//   - restricted (RestrictedVisibility): only the rows of a set of
//     (source, scope) conversations are visible. An empty set is valid and
//     sees nothing;
//   - gated (GatedVisibility): the caller gate's outcome, still to be
//     taken. It carries the resolved deployment, and the entry point runs
//     the SR-11.3 gate (access.go) on it against the request's own
//     declaration and the database as it is now. The gate either refuses
//     or yields an explicit decision: open for every call in open and
//     disabled mode and for admin, restricted for an accepted caller (its
//     visible set, caller_resolution.go). Every surface's message read and
//     annotate passes this one.
//
// The zero Visibility is "no decision". It is never read as open: an
// entry point that receives it returns *MissingVisibilityError before any
// data read. Open mode is itself an explicit decision; there is no
// implicit see-everything default. Status is the one exception to the
// error: it always answers (SR-14.1), so it treats a missing (or gated)
// decision like a restricted one and withholds its message-derived
// numbers instead.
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
// An explicit decision (open or restricted) carries no deployment state,
// and the deployment carries no decision. On every gated entry point the
// access gate runs first, then the missing-decision check, and both run
// before validation, cursor decode, the availability gate, opening the
// store and any data read. The gate never widens a decision: an entry
// point given both a decision and a deployment (WithDeployment,
// WithWriteDeployment) uses the narrower of the two (narrow). An open
// decision never bypasses the access gate.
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
	visibilityGated
)

// Visibility is the explicit visibility decision every core read entry
// point requires. Build it with OpenVisibility or RestrictedVisibility;
// the zero value means no decision and fails closed. A Visibility is
// immutable once built.
type Visibility struct {
	kind  visibilityKind
	convs []ConversationKey
	// gate is the deployment of a gated decision; nil otherwise.
	gate *Deployment
}

// OpenVisibility returns the explicit open decision: every row is
// visible. The paths that are open by design pass it (status until it is
// caller-scoped, legacy forget, the eval tools), as do testkit and
// in-process suites. No message read or annotate seam builds it: they pass
// GatedVisibility, whose gate yields it where it applies.
func OpenVisibility() Visibility {
	return Visibility{kind: visibilityOpen}
}

// RestrictedVisibility returns a decision under which only the rows of
// convs are visible. An empty or nil convs is a valid decision that sees
// nothing. convs is copied.
func RestrictedVisibility(convs []ConversationKey) Visibility {
	return Visibility{kind: visibilityRestricted, convs: slices.Clone(convs)}
}

// GatedVisibility returns the caller gate's outcome for deployment d,
// still to be taken: the decision every surface passes to a message read
// or an annotate. The entry point runs the gate (accessDecision) on d
// against the request's declaration (PageRequest.Caller,
// AnnotateRequest.Caller) and its own database, per request, and either
// refuses or proceeds under the explicit decision the gate yields. Open
// mode is reached only through that gate (or an explicit OpenVisibility),
// never by default: a zero or unresolved d refuses every call.
func GatedVisibility(d Deployment) Visibility {
	return Visibility{kind: visibilityGated, gate: &d}
}

// IsOpen reports whether v is the explicit open decision.
func (v Visibility) IsOpen() bool { return v.kind == visibilityOpen }

// IsRestricted reports whether v is a restricted decision (possibly with
// an empty set). The zero value and a gated decision are neither open nor
// restricted.
func (v Visibility) IsRestricted() bool { return v.kind == visibilityRestricted }

// narrow returns the narrower of two decisions, so a gate's outcome never
// widens a decision it is combined with: no decision in either gives no
// decision; open gives the other; two restricted sets give their
// intersection, in v's order. Neither may be gated.
func (v Visibility) narrow(w Visibility) Visibility {
	switch {
	case v.kind == visibilityNone || w.kind == visibilityNone:
		return Visibility{}
	case v.kind == visibilityGated || w.kind == visibilityGated:
		return Visibility{}
	case v.kind == visibilityOpen:
		return w
	case w.kind == visibilityOpen:
		return v
	}
	in := make(map[ConversationKey]bool, len(w.convs))
	for _, c := range w.convs {
		in[c] = true
	}
	keep := make([]ConversationKey, 0, len(v.convs))
	for _, c := range v.convs {
		if in[c] {
			keep = append(keep, c)
		}
	}
	return Visibility{kind: visibilityRestricted, convs: keep}
}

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
// decision) to *MissingVisibilityError, never to a store value. A gated
// decision converts only after its gate has run (the entry points replace
// it with the gate's outcome first); unresolved it fails closed the same
// way.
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
