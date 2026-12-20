package testkit

// Membership expectations: the current
// memberships a prepared JSONL deployment holds, and what each
// membership read must return to a caller, computed from fixture
// constants alone, never read from recall. A test compares recall's
// membership pages with these, as the caller roster's VisibleTokens is
// compared with message reads:
//
//	poster conversations(P) = { c : P is a current member of c } ∩ scope
//	conversation members(c) = c ∈ scope ? current members of c : ∅
//
// where scope is every conversation for admin (and in open and disabled
// mode) and the caller's visible set otherwise
// (CallerRosterEntry.MembershipScope). Both are sorted bytewise: poster
// conversations by conversation reference, conversation members by
// poster ID.
//
// Two prepared states:
//
//   - MatrixMemberships: the visibility matrix's prepared directory
//     (StartVisibilityMatrix): the JSONL main fixture's four
//     conversations and the never-snapshotted conversation, whose
//     members are current although no snapshot of it ever succeeded;
//   - StatusFixtureMemberships: the status fixture's
//     (StartStatusDeployment): those five and the empty conversation.
//
// A scenario script changes a member set; MembershipSet.With states the
// result (JSONLChannelTwoMembersAfterJoin after JSONLScriptJoin,
// JSONLChannelOneMembersAfterLeave after JSONLScriptLeave).
//
// Membership entries carry the conversation's and the poster's state as
// loaded (ExpectedPosterConversations, ExpectedConversationMembers): the
// names, kinds and flags of JSONLExpectedConversations and
// JSONLExpectedPosters. A rename or a gone script changes those; the
// test states the new value itself. Membership times (first_seen,
// last_seen) are observation times, set by whichever cycle observed the
// membership, so they are not expected here.
//
// The reads' inputs that name nothing are MembershipNonexistentConversationRef
// (a well-formed reference no conversation has) and CallerUnknownPosterID
// (a well-formed poster ID no poster has); their malformed counterparts
// are MembershipMalformedConversationRef and CallerMalformedPosterID.
// MembershipBotOneNonMemberConversation is a conversation bot one is not
// in. Every value is built from existing placeholder constants, so this
// file adds no literal to the deny-set.

import (
	"maps"
	"slices"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
)

// Inputs of the membership reads that name nothing, and a conversation
// bot one is not in.
var (
	// MembershipNonexistentConversationRef is a well-formed reference of
	// the JSONL instance that no conversation has.
	MembershipNonexistentConversationRef = JSONLConversationRef(NonexistentConversation)

	// MembershipMalformedConversationRef is channel one's bare native ID:
	// not a well-formed conversation reference (no instance).
	MembershipMalformedConversationRef = JSONLChannelOne

	// MembershipBotOneNonMemberConversation is channel two: a main
	// fixture conversation bot one (JSONLBotOne) is not a member of,
	// until JSONLScriptJoin.
	MembershipBotOneNonMemberConversation = JSONLChannelTwo
)

// MembershipSet is a prepared state's current memberships: each
// conversation's native ID to its current members' native IDs.
type MembershipSet map[string][]string

// MatrixMemberships returns the current memberships of the visibility
// matrix's prepared directory (see the file comment).
func MatrixMemberships() MembershipSet {
	m := MembershipSet{JSONLNeverSnapshottedConversation: slices.Clone(JSONLNeverSnapshottedMembers)}
	for _, c := range JSONLExpectedConversations {
		m[c.ID] = slices.Clone(c.Members)
	}
	return m
}

// StatusFixtureMemberships returns the current memberships of the
// status fixture's prepared directory (see the file comment).
func StatusFixtureMemberships() MembershipSet {
	return MatrixMemberships().With(StatusFixtureEmptyConversation, StatusFixtureEmptyMembers)
}

// With returns a copy of m in which conversation native's current
// members are members.
func (m MembershipSet) With(native string, members []string) MembershipSet {
	out := make(MembershipSet, len(m)+1)
	for c, ms := range m {
		out[c] = slices.Clone(ms)
	}
	out[native] = slices.Clone(members)
	return out
}

// Conversations returns m's conversation native IDs, in conversation
// reference order.
func (m MembershipSet) Conversations() []string {
	return slices.Sorted(maps.Keys(m))
}

// MembershipScope is the conversations a caller's membership reads may
// reach: every conversation (All), or exactly Visible (native IDs).
type MembershipScope struct {
	All     bool
	Visible []string
}

// MembershipScopeAll is admin's scope, and every caller's in open and
// disabled mode.
func MembershipScopeAll() MembershipScope { return MembershipScope{All: true} }

// MembershipScopeOf is an accepted caller's scope: exactly its visible
// conversations, native IDs.
func MembershipScopeOf(visible ...string) MembershipScope {
	return MembershipScope{Visible: slices.Clone(visible)}
}

// Contains reports whether conversation native is in scope.
func (s MembershipScope) Contains(native string) bool {
	return s.All || slices.Contains(s.Visible, native)
}

// MembershipScope is the entry's scope in an enforced connector
// deployment whose visibility.yaml is present: everything for admin, its
// VisibleConversations for an accepted caller, nothing for a refused one
// (whose reads are refused before any scope applies).
func (e CallerRosterEntry) MembershipScope() MembershipScope {
	if e.Admin() {
		return MembershipScopeAll()
	}
	return MembershipScopeOf(e.VisibleConversations()...)
}

// PosterConversations returns the references of the conversations
// within s that posterID (a poster ID, `work:<native>`) is a current
// member of, sorted bytewise; empty for a poster that is a member of
// nothing in s, an unknown or malformed ID included.
func (m MembershipSet) PosterConversations(posterID string, s MembershipScope) []string {
	out := []string{}
	for _, c := range m.Conversations() {
		if !s.Contains(c) {
			continue
		}
		for _, member := range m[c] {
			if JSONLPosterID(member) == posterID {
				out = append(out, JSONLConversationRef(c))
			}
		}
	}
	slices.Sort(out)
	return out
}

// ConversationMembers returns the poster IDs of conversation native's
// current members when it is within s, sorted bytewise; empty when it is
// not, or holds no current member (a nonexistent conversation included).
func (m MembershipSet) ConversationMembers(conversation string, s MembershipScope) []string {
	out := []string{}
	if !s.Contains(conversation) {
		return out
	}
	for _, p := range m[conversation] {
		out = append(out, JSONLPosterID(p))
	}
	slices.Sort(out)
	return out
}

// MembershipConversation is a poster-conversations entry without its
// observation times.
type MembershipConversation struct {
	Ref  string
	Name *string
	Kind string
}

// MembershipMember is a conversation-members entry.
type MembershipMember struct {
	PosterID string
	Name     *string
	IsBot    *bool
	Gone     *bool
}

// membershipConversationMeta is each prepared conversation's name and
// kind, as loaded.
func membershipConversationMeta() map[string]MembershipConversation {
	out := map[string]MembershipConversation{
		JSONLNeverSnapshottedConversation: {Name: optionalName(JSONLNeverSnapshottedConversationName), Kind: string(ingest.ConversationPublicChannel)},
		StatusFixtureEmptyConversation:    {Name: optionalName(StatusFixtureEmptyConversationName), Kind: string(ingest.ConversationPrivateChannel)},
	}
	for _, c := range JSONLExpectedConversations {
		out[c.ID] = MembershipConversation{Name: optionalName(c.Name), Kind: string(c.Kind)}
	}
	for native, c := range out {
		c.Ref = JSONLConversationRef(native)
		out[native] = c
	}
	return out
}

// optionalName is a name as a page carries it: null when empty.
func optionalName(name string) *string {
	if name == "" {
		return nil
	}
	return &name
}

// ExpectedPosterConversations returns PosterConversations(posterID, s)
// as entries, with each conversation's name and kind as loaded.
func (m MembershipSet) ExpectedPosterConversations(posterID string, s MembershipScope) []MembershipConversation {
	byRef := map[string]MembershipConversation{}
	for _, c := range membershipConversationMeta() {
		byRef[c.Ref] = c
	}
	out := []MembershipConversation{}
	for _, ref := range m.PosterConversations(posterID, s) {
		out = append(out, byRef[ref])
	}
	return out
}

// ExpectedConversationMembers returns ConversationMembers(conversation,
// s) as entries, with each poster's name and flags as loaded
// (JSONLExpectedPosters). humansOnly selects known non-bots and reflects
// the omitted is_bot field in the expected wire entries.
func (m MembershipSet) ExpectedConversationMembers(conversation string, s MembershipScope, humansOnly ...bool) []MembershipMember {
	out := []MembershipMember{}
	for _, id := range m.ConversationMembers(conversation, s) {
		for _, p := range JSONLExpectedPosters {
			if JSONLPosterID(p.ID) == id {
				bot := p.IsBot
				if len(humansOnly) > 0 && humansOnly[0] {
					if bot == nil || *bot {
						continue
					}
					bot = nil // the filtered wire entries omit is_bot
				}
				out = append(out, MembershipMember{PosterID: id, Name: optionalName(p.CurrentName), IsBot: bot, Gone: p.Gone})
			}
		}
	}
	return out
}

// PosterConversationEntries returns a poster-conversations page's
// entries without their observation times, for comparison with
// ExpectedPosterConversations.
func PosterConversationEntries(p *core.PosterConversationsPage) []MembershipConversation {
	out := []MembershipConversation{}
	if p == nil {
		return out
	}
	for _, c := range p.Results {
		out = append(out, MembershipConversation{Ref: c.Conversation, Name: c.CurrentName, Kind: c.Kind})
	}
	return out
}

// ConversationMemberEntries returns a conversation-members page's
// entries, for comparison with ExpectedConversationMembers.
func ConversationMemberEntries(p *core.ConversationMembersPage) []MembershipMember {
	out := []MembershipMember{}
	if p == nil {
		return out
	}
	for _, m := range p.Results {
		out = append(out, MembershipMember{PosterID: m.PosterID, Name: m.CurrentName, IsBot: m.IsBot, Gone: m.Gone})
	}
	return out
}

// MembershipPosters are the poster IDs whose conversations a membership
// leg reads: every JSONL fixture poster (the author-only poster, a member
// of nothing, included) and CallerUnknownPosterID.
func MembershipPosters() []string {
	out := make([]string, 0, len(JSONLExpectedPosters)+1)
	for _, p := range JSONLExpectedPosters {
		out = append(out, JSONLPosterID(p.ID))
	}
	return append(out, CallerUnknownPosterID)
}
