package core

// Membership reads: the conversations a poster is in, and the members of
// a conversation.
//
// This is the ONE implementation behind `recall poster conversations`,
// `recall conversation members`, `recall_poster_conversations` and
// `recall_conversation_members`; the bindings only parse and render. The
// CLI reaches it through PosterConversationsStateDir /
// ConversationMembersStateDir (so cmd/recall never imports
// internal/store); serve's MCP closures call PosterConversations /
// ConversationMembers with the resident store handle.
//
// # Membership is protected
//
// Unlike poster records (poster_read.go), membership answers only
// within the caller's visible set: the same set its message reads see.
// Every entry point takes a required Visibility and the request's caller
// declaration. The bindings validate first, through the exposed
// ValidatePosterConversationsRequest / ValidateConversationMembersRequest,
// so a malformed request is rejected before any gate runs. For a
// well-formed request the entry point runs the shared caller gate
// (access.go) first, before its own re-validation, cursor decode and any
// read but the gate's own. Surfaces
// pass GatedVisibility(deployment), so the steps apply in order:
// a config error refuses every caller, admin included; admin proceeds
// over everything; a connector deployment without visibility.yaml
// refuses every non-admin caller; no declaration and an unrecognized one
// are refused with the fixed texts; an accepted caller proceeds under its
// visible set, which may be empty. In open and disabled mode everyone
// sees everything. The zero Visibility fails closed
// (*MissingVisibilityError). A refusal is the gate's
// *AccessRefusalError: its fixed text only, with no entries, no counts
// and no request id.
//
// The decision becomes a store.ConversationRestriction (the one
// conversion, Visibility.StoreRestriction) that the store reads apply in
// query construction, so an invisible membership never enters a page, a
// LIMIT or has_more.
//
// # Unknown, invisible and nonexistent inputs
//
// A malformed poster ID or conversation reference (syntax)
// is a validation error. Any well-formed one gives a page: an unknown
// poster, a conversation the caller cannot see and a conversation that
// does not exist all give the empty page. For conversation members the
// invisible and nonexistent cases take the same store statement and
// produce the same value, so their serialized pages are byte-identical.
//
// # Not logged, always served
//
// These reads write no query_log row, mint no request id and consult no
// availability gate: they are served whenever the database is readable,
// whatever the state of the embedder, chunker, connectors or an
// upgrade.
//
// # Pagination
//
// The shared contract: k defaults to DefaultK (max MaxK), max_total to
// DefaultMaxTotal, one membership is one result, has_more and
// more_beyond_budget as on the query page, cursor absent on the final
// page. Poster conversations sort by conversation reference ascending and
// conversation members by poster ID ascending, both bytewise, with resume
// strictly after the last delivered key, so a chain never repeats or
// skips an entry. The positional, k, max_total, the delivered count and
// the keyset position are frozen in an operation-bound cursor
// (cursor.go: CursorOpPosterConversations, CursorOpConversationMembers),
// which carries no visibility: each page is answered under the decision
// of the call that presents it.

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
)

// PosterParamConversation is the conversation reference parameter of
// conversation members: the MCP conversation parameter, the CLI
// positional <conversation-ref>. The other membership-read parameters are
// PosterParamPosterID, PosterParamK, PosterParamMaxTotal and
// PosterParamCursor. PosterParamHumansOnly selects known non-bot members.
const (
	PosterParamConversation PosterParam = "conversation"
	PosterParamHumansOnly   PosterParam = "humans_only"
)

// membershipPositionalRequiredReason is the fixed reason of a fresh
// membership read with no positional.
const membershipPositionalRequiredReason = "required on a fresh request"

// PosterConversation is one conversation of a poster-conversations
// page: a current membership of the poster in a conversation the caller
// can see.
type PosterConversation struct {
	// Conversation is the conversation reference
	// `<instance>:<native-conversation-id>`.
	Conversation string `json:"conversation"`
	// CurrentName is the conversation's current name; nil (JSON null)
	// when unknown.
	CurrentName *string `json:"current_name"`
	// Kind is the conversation kind: public_channel, private_channel, dm
	// or group_dm.
	Kind string `json:"kind"`
	// FirstSeen and LastSeen are the membership's first- and last-seen
	// observation times in UTC, serialized as RFC 3339.
	FirstSeen time.Time `json:"first_seen"`
	LastSeen  time.Time `json:"last_seen"`
}

// PosterConversationsPage is one page of poster conversations. Field
// names and semantics are the query page's (Page): Results is never nil,
// HasMore and MoreBeyondBudget are on every page, and NextCursor is
// absent on the final page. It has no request_id and no total.
type PosterConversationsPage struct {
	Results          []PosterConversation `json:"results"`
	HasMore          bool                 `json:"has_more"`
	MoreBeyondBudget bool                 `json:"more_beyond_budget"`
	NextCursor       *string              `json:"cursor,omitempty"`
}

// ConversationMember is one current member of a conversation-members
// page.
type ConversationMember struct {
	// PosterID is the poster ID `<instance>:<native-id>`.
	PosterID string `json:"poster_id"`
	// CurrentName is the poster's current name; nil (JSON null) when
	// unknown.
	CurrentName *string `json:"current_name"`
	// IsBot and Gone are tri-state: nil (JSON null) when unknown.
	// Humans-only pages omit IsBot from JSON.
	IsBot     *bool `json:"is_bot"`
	Gone      *bool `json:"gone"`
	omitIsBot bool
}

// MarshalJSON preserves the unfiltered tri-state shape and omits is_bot
// only on humans-only pages. The typed flag remains available to tables.
func (m ConversationMember) MarshalJSON() ([]byte, error) {
	type member ConversationMember
	if !m.omitIsBot {
		return json.Marshal(member(m))
	}
	return json.Marshal(struct {
		PosterID    string  `json:"poster_id"`
		CurrentName *string `json:"current_name"`
		Gone        *bool   `json:"gone"`
	}{m.PosterID, m.CurrentName, m.Gone})
}

// ConversationMembersPage is one page of conversation members, with the
// same page fields as PosterConversationsPage.
type ConversationMembersPage struct {
	Results          []ConversationMember `json:"results"`
	HasMore          bool                 `json:"has_more"`
	MoreBeyondBudget bool                 `json:"more_beyond_budget"`
	NextCursor       *string              `json:"cursor,omitempty"`
}

// PosterConversationsRequest is the poster-conversations request. Every
// fresh parameter is a pointer so presence is tracked: nil is absent. A
// continuation (non-empty Cursor) takes every value from the cursor and
// must carry no fresh parameter.
type PosterConversationsRequest struct {
	// PosterID is the poster whose conversations are listed. Required on
	// a fresh request.
	PosterID *string
	// K is the page size; nil means DefaultK.
	K *int
	// MaxTotal is the chain's delivery budget; nil means DefaultMaxTotal.
	MaxTotal *int
	// Cursor resumes a chain; empty means a fresh request.
	Cursor string
	// Caller is the caller's declaration, the gate's only input from the
	// caller. It is environment, not a parameter: it is allowed with a
	// cursor, is never a cursor offender and never enters a cursor.
	Caller CallerDeclaration
}

// ConversationMembersRequest is the conversation-members request, with
// the same presence and continuation rules as PosterConversationsRequest.
type ConversationMembersRequest struct {
	// Conversation is the conversation reference whose members are
	// listed. Required on a fresh request.
	Conversation *string
	// K is the page size; nil means DefaultK.
	K *int
	// MaxTotal is the chain's delivery budget; nil means DefaultMaxTotal.
	MaxTotal *int
	// HumansOnly selects known non-bot members; nil and false are unfiltered.
	HumansOnly *bool
	// Cursor resumes a chain; empty means a fresh request.
	Cursor string
	// Caller is the caller's declaration (see
	// PosterConversationsRequest.Caller).
	Caller CallerDeclaration
}

// PosterConversationsFreshParams returns poster conversations' fresh
// parameters in canonical order: exactly the set that may not accompany a
// cursor. Global and environment inputs (--json, --state-dir, the caller
// declaration) are not parameters of the operation and never appear.
func PosterConversationsFreshParams() []PosterParam {
	return []PosterParam{PosterParamPosterID, PosterParamK, PosterParamMaxTotal}
}

// ConversationMembersFreshParams returns conversation members' fresh
// parameters in canonical order, under the same rule as
// PosterConversationsFreshParams.
func ConversationMembersFreshParams() []PosterParam {
	return []PosterParam{PosterParamConversation, PosterParamK, PosterParamMaxTotal, PosterParamHumansOnly}
}

// FreshParamsPresent returns the fresh parameters r carries, in the order
// of PosterConversationsFreshParams.
func (r PosterConversationsRequest) FreshParamsPresent() []PosterParam {
	return membershipFreshPresent(PosterParamPosterID, r.PosterID != nil, r.K, r.MaxTotal)
}

// FreshParamsPresent returns the fresh parameters r carries, in the order
// of ConversationMembersFreshParams.
func (r ConversationMembersRequest) FreshParamsPresent() []PosterParam {
	out := membershipFreshPresent(PosterParamConversation, r.Conversation != nil, r.K, r.MaxTotal)
	if r.HumansOnly != nil {
		out = append(out, PosterParamHumansOnly)
	}
	return out
}

// membershipFreshPresent lists the present fresh parameters of a
// membership read: its positional, then k, then max_total.
func membershipFreshPresent(positional PosterParam, hasPositional bool, k, maxTotal *int) []PosterParam {
	var out []PosterParam
	if hasPositional {
		out = append(out, positional)
	}
	if k != nil {
		out = append(out, PosterParamK)
	}
	if maxTotal != nil {
		out = append(out, PosterParamMaxTotal)
	}
	return out
}

// ValidateConversationRef checks the shape of a conversation reference
// `<instance>:<native-conversation-id>`. A malformed reference
// is a *PosterValidationError naming PosterParamConversation and quoting
// the value.
func ValidateConversationRef(ref string) error {
	if _, err := ident.ParseConversationRef(ref); err != nil {
		return &PosterValidationError{
			Param:  PosterParamConversation,
			Reason: fmt.Sprintf("malformed conversation reference %q: %v", ref, err),
			Err:    err,
		}
	}
	return nil
}

// ValidatePosterConversationsRequest applies the pre-read rules of poster
// conversations: a continuation carries no fresh parameter
// (*PosterCursorConflictError naming every offender); otherwise a poster
// ID is present and well-formed, k is in 1..MaxK and max_total is at
// least 1 (*PosterValidationError). The cursor itself is decoded by the
// entry points.
func ValidatePosterConversationsRequest(req PosterConversationsRequest) error {
	if req.Cursor != "" {
		if offenders := req.FreshParamsPresent(); len(offenders) > 0 {
			return &PosterCursorConflictError{Offenders: offenders}
		}
		return nil
	}
	if req.PosterID == nil {
		return &PosterValidationError{Param: PosterParamPosterID, Reason: membershipPositionalRequiredReason}
	}
	if err := ValidatePosterID(*req.PosterID); err != nil {
		return err
	}
	return validateMembershipBounds(req.K, req.MaxTotal)
}

// ValidateConversationMembersRequest applies the pre-read rules of
// conversation members, as ValidatePosterConversationsRequest does with a
// conversation reference in place of the poster ID.
func ValidateConversationMembersRequest(req ConversationMembersRequest) error {
	if req.Cursor != "" {
		if offenders := req.FreshParamsPresent(); len(offenders) > 0 {
			return &PosterCursorConflictError{Offenders: offenders}
		}
		return nil
	}
	if req.Conversation == nil {
		return &PosterValidationError{Param: PosterParamConversation, Reason: membershipPositionalRequiredReason}
	}
	if err := ValidateConversationRef(*req.Conversation); err != nil {
		return err
	}
	return validateMembershipBounds(req.K, req.MaxTotal)
}

// validateMembershipBounds applies the shared k and max_total bounds.
func validateMembershipBounds(k, maxTotal *int) error {
	if k != nil {
		if *k < 1 {
			return &PosterValidationError{Param: PosterParamK, Reason: fmt.Sprintf("must be >= 1 (got %d)", *k)}
		}
		if *k > MaxK {
			return &PosterValidationError{Param: PosterParamK, Reason: fmt.Sprintf("must be <= %d (got %d)", MaxK, *k)}
		}
	}
	if maxTotal != nil && *maxTotal < 1 {
		return &PosterValidationError{Param: PosterParamMaxTotal, Reason: fmt.Sprintf("must be >= 1 (got %d)", *maxTotal)}
	}
	return nil
}

// PosterConversations returns one page of the conversations a poster is
// a current member of, within the caller's visible set. vis is the
// required decision (GatedVisibility on the surfaces): the caller gate
// runs first against req.Caller and s, then the missing-decision check,
// then validation and cursor decode, then the read. A refusal is an
// *AccessRefusalError; a malformed request a *PosterValidationError or
// *PosterCursorConflictError; another operation's cursor a *CursorError.
// An unknown poster gives the empty page.
func PosterConversations(ctx context.Context, s *store.Store, req PosterConversationsRequest, vis Visibility) (*PosterConversationsPage, error) {
	vis, _, err := accessDecision(ctx, storeRecords(s), req.Caller, vis, nil)
	if err != nil {
		return nil, err
	}
	restr, err := vis.StoreRestriction()
	if err != nil {
		return nil, err
	}
	st, err := resolvePosterConversations(req)
	if err != nil {
		return nil, err
	}
	return posterConversationsPage(ctx, s, st, restr)
}

// PosterConversationsStateDir is PosterConversations over the database
// of stateDir: the CLI's seam, so cmd/recall never imports
// internal/store. The caller gate reads the database read-only and only
// when it must resolve a declaration (accessDecisionStateDir); a refusal,
// a missing decision and an invalid request are all returned before the
// store is opened, so they create, migrate and write nothing.
func PosterConversationsStateDir(ctx context.Context, stateDir string, req PosterConversationsRequest, vis Visibility, readOnly ...StateDirReadOnly) (*PosterConversationsPage, error) {
	vis, _, err := accessDecisionStateDir(ctx, stateDir, req.Caller, vis, nil)
	if err != nil {
		return nil, err
	}
	restr, err := vis.StoreRestriction()
	if err != nil {
		return nil, err
	}
	st, err := resolvePosterConversations(req)
	if err != nil {
		return nil, err
	}
	s, err := openStateDirRead(ctx, stateDir, readOnly...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	return posterConversationsPage(ctx, s, st, restr)
}

// ConversationMembers returns one page of the current members of a
// conversation the caller can see, in the order of checks
// PosterConversations takes. A conversation the caller cannot see and a
// nonexistent one both give the empty page, through the same read.
func ConversationMembers(ctx context.Context, s *store.Store, req ConversationMembersRequest, vis Visibility) (*ConversationMembersPage, error) {
	vis, _, err := accessDecision(ctx, storeRecords(s), req.Caller, vis, nil)
	if err != nil {
		return nil, err
	}
	restr, err := vis.StoreRestriction()
	if err != nil {
		return nil, err
	}
	st, err := resolveConversationMembers(req)
	if err != nil {
		return nil, err
	}
	return conversationMembersPage(ctx, s, st, restr)
}

// ConversationMembersStateDir is ConversationMembers over the database of
// stateDir, with the same before-open guarantees as
// PosterConversationsStateDir.
func ConversationMembersStateDir(ctx context.Context, stateDir string, req ConversationMembersRequest, vis Visibility, readOnly ...StateDirReadOnly) (*ConversationMembersPage, error) {
	vis, _, err := accessDecisionStateDir(ctx, stateDir, req.Caller, vis, nil)
	if err != nil {
		return nil, err
	}
	restr, err := vis.StoreRestriction()
	if err != nil {
		return nil, err
	}
	st, err := resolveConversationMembers(req)
	if err != nil {
		return nil, err
	}
	s, err := openStateDirRead(ctx, stateDir, readOnly...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.Close() }()
	return conversationMembersPage(ctx, s, st, restr)
}

// resolvePosterConversations validates req and resolves the chain state
// the page starts from: the fresh request's resolved parameters with
// nothing delivered, or the decoded cursor.
func resolvePosterConversations(req PosterConversationsRequest) (PosterConversationsCursor, error) {
	if err := ValidatePosterConversationsRequest(req); err != nil {
		return PosterConversationsCursor{}, err
	}
	if req.Cursor != "" {
		p, err := DecodePosterConversationsCursor(req.Cursor)
		if err != nil {
			return PosterConversationsCursor{}, err
		}
		return *p, nil
	}
	k, maxTotal := membershipFreshBounds(req.K, req.MaxTotal)
	return PosterConversationsCursor{PosterID: *req.PosterID, K: k, MaxTotal: maxTotal}, nil
}

// resolveConversationMembers is resolvePosterConversations for
// conversation members.
func resolveConversationMembers(req ConversationMembersRequest) (ConversationMembersCursor, error) {
	if err := ValidateConversationMembersRequest(req); err != nil {
		return ConversationMembersCursor{}, err
	}
	if req.Cursor != "" {
		p, err := DecodeConversationMembersCursor(req.Cursor)
		if err != nil {
			return ConversationMembersCursor{}, err
		}
		return *p, nil
	}
	k, maxTotal := membershipFreshBounds(req.K, req.MaxTotal)
	return ConversationMembersCursor{Conversation: *req.Conversation, K: k, MaxTotal: maxTotal, HumansOnly: req.HumansOnly != nil && *req.HumansOnly}, nil
}

// membershipFreshBounds resolves a validated fresh request's k and
// max_total, defaulting the absent ones.
func membershipFreshBounds(k, maxTotal *int) (int, int) {
	outK, outMax := DefaultK, DefaultMaxTotal
	if k != nil {
		outK = *k
	}
	if maxTotal != nil {
		outMax = *maxTotal
	}
	return outK, outMax
}

// membershipPageSize is the number of entries a page may deliver: k,
// capped by what the budget still allows. Every issued cursor has
// delivered < maxTotal (one is issued only while the budget allows
// another page, and the decoders reject any other), so it is at least 1.
func membershipPageSize(k, maxTotal, delivered int) int {
	if quota := maxTotal - delivered; quota < k {
		return quota
	}
	return k
}

// posterConversationsPage reads the page after st's position under restr
// and issues the next cursor.
func posterConversationsPage(ctx context.Context, s *store.Store, st PosterConversationsCursor, restr store.ConversationRestriction) (*PosterConversationsPage, error) {
	rows, more, err := s.ListPosterConversations(ctx, st.PosterID, restr, st.After, membershipPageSize(st.K, st.MaxTotal, st.Delivered))
	if err != nil {
		return nil, fmt.Errorf("core.PosterConversations: %w", err)
	}
	page := &PosterConversationsPage{Results: make([]PosterConversation, 0, len(rows))}
	for _, r := range rows {
		page.Results = append(page.Results, PosterConversation{
			Conversation: r.Ref,
			CurrentName:  optionalString(r.CurrentName),
			Kind:         r.Kind,
			FirstSeen:    r.FirstSeen.UTC(),
			LastSeen:     r.LastSeen.UTC(),
		})
	}
	delivered := st.Delivered + len(rows)
	// As on the query page: a next page exists only while visible entries
	// remain AND the budget allows another; a chain the budget cut says
	// so on its terminal page.
	page.HasMore = more && delivered < st.MaxTotal
	page.MoreBeyondBudget = more && delivered >= st.MaxTotal
	if page.HasMore {
		next := st
		next.Delivered = delivered
		next.After = rows[len(rows)-1].Ref
		tok, err := EncodePosterConversationsCursor(&next)
		if err != nil {
			return nil, fmt.Errorf("core.PosterConversations: encode cursor: %w", err)
		}
		page.NextCursor = &tok
	}
	return page, nil
}

// conversationMembersPage reads the page after st's position under restr
// and issues the next cursor.
func conversationMembersPage(ctx context.Context, s *store.Store, st ConversationMembersCursor, restr store.ConversationRestriction) (*ConversationMembersPage, error) {
	rows, more, err := s.ListConversationMembers(ctx, st.Conversation, restr, st.HumansOnly, st.After, membershipPageSize(st.K, st.MaxTotal, st.Delivered))
	if err != nil {
		return nil, fmt.Errorf("core.ConversationMembers: %w", err)
	}
	page := &ConversationMembersPage{Results: make([]ConversationMember, 0, len(rows))}
	for _, r := range rows {
		page.Results = append(page.Results, ConversationMember{
			PosterID:    r.PosterID,
			CurrentName: optionalString(r.CurrentName),
			IsBot:       r.IsBot,
			Gone:        r.Gone,
			omitIsBot:   st.HumansOnly,
		})
	}
	delivered := st.Delivered + len(rows)
	page.HasMore = more && delivered < st.MaxTotal
	page.MoreBeyondBudget = more && delivered >= st.MaxTotal
	if page.HasMore {
		next := st
		next.Delivered = delivered
		next.After = rows[len(rows)-1].PosterID
		tok, err := EncodeConversationMembersCursor(&next)
		if err != nil {
			return nil, fmt.Errorf("core.ConversationMembers: encode cursor: %w", err)
		}
		page.NextCursor = &tok
	}
	return page, nil
}
