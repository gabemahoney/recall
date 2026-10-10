package testkit

// The caller roster (SR-11.2, SR-11.3, SR-12.2, SR-12.3): the caller
// states of the visibility tests over the JSONL main fixture, each with
// the visibility.yaml it runs under and what it must get in an enforced
// connector deployment whose visibility.yaml is present: a fixed
// refusal, everything (admin), or exactly its visible conversations.
//
// Every expectation is computed here from fixture constants alone: the
// member sets of JSONLExpectedConversations, the entry's grants and
// denies, and whether it reads after its snapshots went stale. Nothing
// is read from recall, so a test that compares recall's answer with an
// entry compares it with the rule (SR-12.2, SR-12.3), not with itself:
//
//	visible = (fresh ? member conversations : none) ∪ grants − denies
//
// The never-snapshotted conversation (JSONLNeverSnapshottedConversation,
// bot one and the human current members) and the admin-only item
// populations (jsonl_admin_only.go) are never in a non-admin entry's
// set: VisibleTokens names what a read may reach, and
// AdminOnlyTokens what only admin reaches.
//
// Two lists:
//
//   - CallerRoster: the read-path caller states, one representative per
//     refusal text a caller (rather than the deployment) decides, and
//     the accepted states: the internal/core read path x caller state
//     table and the end-to-end matrix both cross every read path with
//     it;
//   - CallerRosterNotRecognized: every other way a declaration is not
//     an accepted caller (SR-11.2), each refused with
//     core.RefusalCallerNotRecognized, for a matrix that pins the fixed
//     text per cause. The precedence table in internal/core owns the
//     resolution sub-causes at the unit level.
//
// Stale entries read RosterStaleAfter after the last successful
// snapshot; the others read at the snapshot's time. A test injects that
// clock (core.Deployment.Clock in process; the matrix harness its own
// way), never real time.
//
// Each entry also carries its Topic expectation (Topics SRD SR-1.1,
// SR-17.3): TopicExpectation names, for every Topic deployment state
// (TopicDeploymentStates), whether the entry is admin, the owner it
// acts as, or the one caller-identity refusal; TopicVisibility is the
// visibility.yaml it runs under in that state. Refusal above stays the
// message gate's text and says nothing about Topics.
//
// The roster's distinctive literal (the unknown poster's native ID) is
// registered in the SR-10.1 deny-set (AllCallerRosterLiterals, see
// lint_test.go). Every ID is a host-neutral placeholder (REQ-0).

import (
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
)

// Declarations no fixture poster answers to.
const (
	// CallerUnknownPosterNative is a well-formed native ID no JSONL
	// fixture poster, author or member has.
	CallerUnknownPosterNative = "U0EXAMPLE19"
	// CallerUnknownPosterID is a well-formed poster ID of the JSONL
	// instance that names no poster: an unknown poster.
	CallerUnknownPosterID = JSONLInstance + ident.Separator + CallerUnknownPosterNative
	// CallerUnconfiguredInstancePosterID is bot one's native ID under
	// ContractInstanceOther, an instance the JSONL deployments never
	// configure: a well-formed poster ID of an unconfigured instance.
	CallerUnconfiguredInstancePosterID = ContractInstanceOther + ident.Separator + JSONLBotOne
	// CallerMalformedPosterID is bot one's bare native ID: not a
	// well-formed poster ID (no instance).
	CallerMalformedPosterID = JSONLBotOne
)

// CallerCorpusSourceChannelOneRef is a well-formed conversation
// reference whose (source, scope) is the corpus-source admin-only item's
// (AdminOnlyCorpusSource: SourceSlackfake, JSONLChannelOne). No roster
// deployment configures an instance named SourceSlackfake, so a grant on
// it reaches nothing: a grant never exposes a corpus or legacy item that
// carries the same (source, scope) as the reference. (The legacy Slack
// source has no such reference: its name is reserved, so a grant on it
// does not load.)
const CallerCorpusSourceChannelOneRef = SourceSlackfake + ident.Separator + JSONLChannelOne

// AllCallerRosterLiterals enumerates the roster's distinctive literals
// for the SR-10.1 deny-set.
var AllCallerRosterLiterals = []string{CallerUnknownPosterNative}

// RosterStaleAfter is how long after the last successful membership
// snapshot a Stale entry reads: past the default membership_max_age,
// so every snapshot of the fixture is stale. (The boundary itself is
// the store tests'.)
const RosterStaleAfter = config.DefaultMembershipMaxAge + time.Minute

// RosterDeclares is what a roster entry declares.
type RosterDeclares int

const (
	// RosterDeclaresPoster declares the entry's Poster value.
	RosterDeclaresPoster RosterDeclares = iota
	// RosterDeclaresNothing declares nothing.
	RosterDeclaresNothing
	// RosterDeclaresAdmin declares the admin secret, generated at run
	// time by the test (NewAdminSecret) and declared only through the
	// secret-safe paths (CallerEnv on the CLI).
	RosterDeclaresAdmin
	// RosterDeclaresWrongSecret declares another strong secret
	// (NewWrongSecret of the admin secret), generated at run time.
	RosterDeclaresWrongSecret
)

// CallerRosterEntry is one caller state.
type CallerRosterEntry struct {
	// Name identifies the state, for subtest names.
	Name string

	// Declares is what the caller declares; Poster is the declared
	// value under RosterDeclaresPoster.
	Declares RosterDeclares
	Poster   string

	// HumanCaller lists Poster in human_callers.
	HumanCaller bool

	// Grants and Denies are Poster's grants and denies entries, as
	// JSONL conversation native IDs.
	Grants []string
	Denies []string

	// ForeignGrants are further conversation references in Poster's
	// grants entry, taken verbatim, of instances no roster deployment
	// configures: they add nothing to the visible set.
	ForeignGrants []string

	// Stale means the caller reads RosterStaleAfter after the last
	// successful snapshot, when every membership is stale.
	Stale bool

	// Refusal is the fixed refusal text the caller gets in an enforced
	// connector deployment with visibility.yaml present; "" when it
	// proceeds (admin, or an accepted caller).
	Refusal string
}

// Admin reports whether the entry is admin: it sees everything.
func (e CallerRosterEntry) Admin() bool { return e.Declares == RosterDeclaresAdmin }

// Accepted reports whether the entry is an accepted caller, which sees
// exactly VisibleConversations.
func (e CallerRosterEntry) Accepted() bool { return e.Refusal == "" && !e.Admin() }

// VisibilitySpec is the visibility.yaml the entry runs under: its
// grants, denies and human_callers entry, every other key at its
// default (enforced, the default membership_max_age).
func (e CallerRosterEntry) VisibilitySpec() VisibilitySpec {
	var s VisibilitySpec
	if len(e.Grants) > 0 || len(e.ForeignGrants) > 0 {
		g := rosterEntry(e.Poster, e.Grants)
		g.Refs = append(g.Refs, e.ForeignGrants...)
		s.Grants = []VisibilityEntry{g}
	}
	if len(e.Denies) > 0 {
		s.Denies = []VisibilityEntry{rosterEntry(e.Poster, e.Denies)}
	}
	if e.HumanCaller {
		s.HumanCallers = []string{e.Poster}
	}
	return s
}

// Visibility is VisibilitySpec as a fixture, named after the entry.
func (e CallerRosterEntry) Visibility() VisibilityFixture {
	return VisibilityPresent("roster-"+e.Name, e.VisibilitySpec())
}

func rosterEntry(poster string, natives []string) VisibilityEntry {
	refs := make([]string, 0, len(natives))
	for _, c := range natives {
		refs = append(refs, JSONLConversationRef(c))
	}
	return VisibilityEntry{Poster: poster, Refs: refs}
}

// VisibleConversations is an accepted entry's visible set, as JSONL
// conversation native IDs, sorted: the conversations whose fixture
// member set lists the poster (none when Stale), plus its grants, minus
// its denies. ForeignGrants add nothing. Nil for admin and for a refused
// entry.
func (e CallerRosterEntry) VisibleConversations() []string {
	if !e.Accepted() {
		return nil
	}
	set := map[string]bool{}
	if native, ok := strings.CutPrefix(e.Poster, JSONLInstance+ident.Separator); ok && !e.Stale {
		for _, c := range JSONLExpectedConversations {
			if slices.Contains(c.Members, native) {
				set[c.ID] = true
			}
		}
	}
	for _, c := range e.Grants {
		set[c] = true
	}
	for _, c := range e.Denies {
		delete(set, c)
	}
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	slices.Sort(out)
	return out
}

// jsonlConversationTokens maps every connector conversation of the
// JSONL fixture and its admin-only population to its token.
func jsonlConversationTokens() map[string]string {
	m := map[string]string{JSONLNeverSnapshottedConversation: JSONLTokenNeverSnapshotted}
	for _, c := range JSONLExpectedConversations {
		m[c.ID] = c.Token
	}
	return m
}

// RosterConversationToken is the token every message text of the JSONL
// connector conversation native carries (a main fixture conversation,
// or JSONLNeverSnapshottedConversation); "" for any other.
func RosterConversationToken(native string) string {
	return jsonlConversationTokens()[native]
}

// AllRosterTokens is every token a read of the JSONL fixture with every
// admin-only population can reach: the main fixture's conversation
// tokens, then the populations' (AllAdminOnlyPopulations order).
func AllRosterTokens() []string {
	var out []string
	for _, c := range JSONLExpectedConversations {
		out = append(out, c.Token)
	}
	for _, p := range AllAdminOnlyPopulations {
		out = append(out, p.Token())
	}
	return out
}

// AdminOnlyTokens is the token of every admin-only population: no
// caller but admin may reach one, in any mode.
func AdminOnlyTokens() []string {
	out := make([]string, 0, len(AllAdminOnlyPopulations))
	for _, p := range AllAdminOnlyPopulations {
		out = append(out, p.Token())
	}
	return out
}

// VisibleTokens is the tokens the entry may reach in an enforced
// connector deployment, in AllRosterTokens order: every token for
// admin, the visible conversations' tokens for an accepted caller, none
// for a refused one.
func (e CallerRosterEntry) VisibleTokens() []string {
	if e.Admin() {
		return AllRosterTokens()
	}
	allowed := map[string]bool{}
	for _, c := range e.VisibleConversations() {
		allowed[RosterConversationToken(c)] = true
	}
	var out []string
	for _, tok := range AllRosterTokens() {
		if allowed[tok] {
			out = append(out, tok)
		}
	}
	return out
}

// The CallerRoster entries, by role, for tests that need one by name.
var (
	// RosterAdmin declares the admin secret.
	RosterAdmin = CallerRosterEntry{Name: "admin", Declares: RosterDeclaresAdmin}
	// RosterNothingDeclared declares nothing.
	RosterNothingDeclared = CallerRosterEntry{Name: "nothing declared", Declares: RosterDeclaresNothing, Refusal: core.RefusalCallerIdentityMissing}
	// RosterUnknownPoster declares CallerUnknownPosterID.
	RosterUnknownPoster = CallerRosterEntry{Name: "unknown poster", Poster: CallerUnknownPosterID, Refusal: core.RefusalCallerNotRecognized}
	// RosterBotFresh is bot one, member of channel one, the DM and the
	// never-snapshotted conversation, reading while its snapshots are
	// fresh.
	RosterBotFresh = CallerRosterEntry{Name: "bot with a fresh membership", Poster: JSONLPosterID(JSONLBotOne)}
	// RosterBotStale is bot one after every snapshot went stale.
	RosterBotStale = CallerRosterEntry{Name: "bot whose snapshot is stale", Poster: JSONLPosterID(JSONLBotOne), Stale: true}
	// RosterHumanAllowlisted is the human, listed in human_callers: a
	// member of every main fixture conversation, the DM included.
	RosterHumanAllowlisted = CallerRosterEntry{Name: "allowlisted human in the DM", Poster: JSONLPosterID(JSONLHuman), HumanCaller: true}
	// RosterGrantStale is bot two after every snapshot went stale, with
	// a grant on channel one (not one of its member conversations).
	RosterGrantStale = CallerRosterEntry{Name: "grant on a stale conversation", Poster: JSONLPosterID(JSONLBotTwo), Grants: []string{JSONLChannelOne}, Stale: true}
	// RosterDenyMember is bot one denied the DM, one of its member
	// conversations.
	RosterDenyMember = CallerRosterEntry{Name: "deny on a member conversation", Poster: JSONLPosterID(JSONLBotOne), Denies: []string{JSONLDM}}
	// RosterGrantAndDeny is bot two granted and denied channel one.
	RosterGrantAndDeny = CallerRosterEntry{Name: "grant and deny on the same conversation", Poster: JSONLPosterID(JSONLBotTwo), Grants: []string{JSONLChannelOne}, Denies: []string{JSONLChannelOne}}
	// RosterMemberOfNothing is the author-only poster (known, no member
	// of any conversation, bot flag unknown) listed in human_callers:
	// accepted, with an empty visible set.
	RosterMemberOfNothing = CallerRosterEntry{Name: "member of nothing", Poster: JSONLPosterID(JSONLAuthorOnlyPoster), HumanCaller: true}
	// RosterMemberOfNothingGrant is RosterMemberOfNothing with a grant
	// on channel two.
	RosterMemberOfNothingGrant = CallerRosterEntry{Name: "member of nothing with one grant", Poster: JSONLPosterID(JSONLAuthorOnlyPoster), HumanCaller: true, Grants: []string{JSONLChannelTwo}}
	// RosterGrantCorpusSource is bot two, member of channel two, with a
	// grant on CallerCorpusSourceChannelOneRef: it still sees channel two
	// alone, never the corpus-source item.
	RosterGrantCorpusSource = CallerRosterEntry{Name: "grant on the corpus source's channel one", Poster: JSONLPosterID(JSONLBotTwo), ForeignGrants: []string{CallerCorpusSourceChannelOneRef}}
)

// CallerRoster is the read-path caller states (see the file comment).
var CallerRoster = []CallerRosterEntry{
	RosterAdmin,
	RosterNothingDeclared,
	RosterUnknownPoster,
	RosterBotFresh,
	RosterBotStale,
	RosterHumanAllowlisted,
	RosterGrantStale,
	RosterDenyMember,
	RosterGrantAndDeny,
	RosterMemberOfNothing,
	RosterMemberOfNothingGrant,
	RosterGrantCorpusSource,
}

// CallerRosterNotRecognized is every other declaration that is not an
// accepted caller (see the file comment); each is refused with
// core.RefusalCallerNotRecognized.
var CallerRosterNotRecognized = []CallerRosterEntry{
	{Name: "wrong secret", Declares: RosterDeclaresWrongSecret, Refusal: core.RefusalCallerNotRecognized},
	{Name: "malformed poster ID", Poster: CallerMalformedPosterID, Refusal: core.RefusalCallerNotRecognized},
	{Name: "poster of an unconfigured instance", Poster: CallerUnconfiguredInstancePosterID, Refusal: core.RefusalCallerNotRecognized},
	{Name: "unknown poster with a grant", Poster: CallerUnknownPosterID, Grants: []string{JSONLChannelOne}, Refusal: core.RefusalCallerNotRecognized},
	{Name: "gone bot", Poster: JSONLPosterID(JSONLGoneBot), Refusal: core.RefusalCallerNotRecognized},
	{Name: "gone bot with a grant", Poster: JSONLPosterID(JSONLGoneBot), Grants: []string{JSONLChannelOne}, Refusal: core.RefusalCallerNotRecognized},
	{Name: "bot flag unknown", Poster: JSONLPosterID(JSONLUnknownFlagPoster), Refusal: core.RefusalCallerNotRecognized},
	{Name: "human not in human_callers", Poster: JSONLPosterID(JSONLHuman), Refusal: core.RefusalCallerNotRecognized},
}

// ---------------------------------------------------------------------
// The Topic expectation (Topics SRD SR-1.1, SR-1.2, SR-17.3)
// ---------------------------------------------------------------------

// TopicDeploymentState is one deployment state of the Topic caller
// classification's table (Topics SRD SR-1.1). The zero value is no
// state.
type TopicDeploymentState int

// The Topic deployment states, in the SR-1.1 table's order.
const (
	// TopicStateOpen: open mode (no connector instance configured).
	TopicStateOpen TopicDeploymentState = iota + 1
	// TopicStateEnforced: a connector deployment, enforced, with
	// visibility.yaml present (the entry's own).
	TopicStateEnforced
	// TopicStateDisabled: a connector deployment in disabled mode (the
	// entry's own visibility.yaml with enforce: false).
	TopicStateDisabled
	// TopicStateVisibilityMissing: a connector deployment with no
	// visibility.yaml, so no human_callers.
	TopicStateVisibilityMissing
	// TopicStateConfigError: a config error (one-shot CLI only; serve
	// does not start).
	TopicStateConfigError
	// TopicStateUnresolved: an unresolved or unknown deployment kind (the
	// zero core.Deployment).
	TopicStateUnresolved
)

// TopicDeploymentStates lists every TopicDeploymentState, in the SR-1.1
// table's order.
var TopicDeploymentStates = []TopicDeploymentState{
	TopicStateOpen,
	TopicStateEnforced,
	TopicStateDisabled,
	TopicStateVisibilityMissing,
	TopicStateConfigError,
	TopicStateUnresolved,
}

// topicDeploymentStateNames are the subtest names.
var topicDeploymentStateNames = map[TopicDeploymentState]string{
	TopicStateOpen:              "open",
	TopicStateEnforced:          "enforced",
	TopicStateDisabled:          "disabled",
	TopicStateVisibilityMissing: "visibility config missing",
	TopicStateConfigError:       "config error",
	TopicStateUnresolved:        "unresolved",
}

// String returns the state's subtest name.
func (s TopicDeploymentState) String() string {
	if n, ok := topicDeploymentStateNames[s]; ok {
		return n
	}
	return "TopicDeploymentState(" + strconv.Itoa(int(s)) + ")"
}

// Connector reports whether s is a connector deployment: enforced,
// disabled or without visibility.yaml.
func (s TopicDeploymentState) Connector() bool {
	return s == TopicStateEnforced || s == TopicStateDisabled || s == TopicStateVisibilityMissing
}

// humanCallers reports whether the entry's human_callers entry is part
// of the deployment in state s: in a connector deployment whose
// visibility.yaml is present.
func (s TopicDeploymentState) humanCallers() bool {
	return s == TopicStateEnforced || s == TopicStateDisabled
}

// TopicOutcome is what the Topic caller classification makes of a
// caller.
type TopicOutcome int

// Topic outcomes.
const (
	// TopicRefused: the caller-identity refusal (tier 3).
	TopicRefused TopicOutcome = iota
	// TopicAdmin: admin, which acts on the owner its `owner` names.
	TopicAdmin
	// TopicOwner: an accepted owner, which acts on its own Topics.
	TopicOwner
)

// TopicExpectation is what an entry gets from a Topic call in one
// deployment state.
type TopicExpectation struct {
	// Outcome is the classification.
	Outcome TopicOutcome

	// Owner is the owner identity under TopicOwner (the declared poster
	// ID, which is the stored record's ID bytewise); "" otherwise.
	Owner string

	// Refusal is the refusal text under TopicRefused
	// (core.RefusalAcceptedCallerIdentityRequired, whatever the cause);
	// "" otherwise.
	Refusal string
}

// TopicExpectation is the entry's Topic expectation in state s, over the
// JSONL main fixture after one cycle (JSONLExpectedPosters), computed
// from fixture constants alone and never from recall:
//
//   - in a connector deployment (TopicStateEnforced, TopicStateDisabled,
//     TopicStateVisibilityMissing) the entry is admin when it declares
//     the admin secret (Admin), and an owner exactly when its
//     declaration passes the personas acceptance rule: a poster ID of
//     JSONLInstance (the instance the JSONL deployments configure)
//     naming a fixture poster that is not gone and is a bot or, where
//     visibility.yaml is present, is listed in human_callers
//     (HumanCaller). Without visibility.yaml no human caller is listed.
//     Staleness, grants, denies and enforce never matter;
//   - under TopicStateConfigError only admin proceeds;
//   - TopicStateOpen and TopicStateUnresolved refuse every entry.
//
// Every refusal is the one text core.RefusalAcceptedCallerIdentityRequired.
func (e CallerRosterEntry) TopicExpectation(s TopicDeploymentState) TopicExpectation {
	switch {
	case e.Admin() && (s.Connector() || s == TopicStateConfigError):
		return TopicExpectation{Outcome: TopicAdmin}
	case s.Connector() && e.topicAccepted(s.humanCallers()):
		return TopicExpectation{Outcome: TopicOwner, Owner: e.Poster}
	}
	return TopicExpectation{Outcome: TopicRefused, Refusal: core.RefusalAcceptedCallerIdentityRequired}
}

// topicAccepted applies the personas acceptance rule to the entry's
// declaration over the fixture constants, with or without its
// human_callers entry.
func (e CallerRosterEntry) topicAccepted(humanCallers bool) bool {
	if e.Declares != RosterDeclaresPoster {
		return false
	}
	native, ok := strings.CutPrefix(e.Poster, JSONLInstance+ident.Separator)
	if !ok {
		return false
	}
	for _, p := range JSONLExpectedPosters {
		if p.ID != native {
			continue
		}
		if p.Gone != nil && *p.Gone {
			return false
		}
		return (p.IsBot != nil && *p.IsBot) || (humanCallers && e.HumanCaller)
	}
	return false
}

// TopicVisibility is the visibility.yaml the entry runs under in state
// s: none (VisibilityAbsent) for TopicStateVisibilityMissing, its own
// VisibilitySpec with enforce: false for TopicStateDisabled, and its own
// Visibility in every other state.
func (e CallerRosterEntry) TopicVisibility(s TopicDeploymentState) VisibilityFixture {
	switch s {
	case TopicStateVisibilityMissing:
		return VisibilityAbsent()
	case TopicStateDisabled:
		spec := e.VisibilitySpec()
		spec.Enforce = JSONLBool(false)
		return VisibilityPresent("roster-disabled-"+e.Name, spec)
	}
	return e.Visibility()
}
