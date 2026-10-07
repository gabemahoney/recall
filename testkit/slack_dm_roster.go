package testkit

// The Slack DM caller roster (Epic 20; SR-5.5, SR-12.2): the callers of
// the Slack DM visibility tests over the fake's DM family
// (SlackDMListFake), each with the conversations it must see in the
// roster deployment: the token owner (a human, listed in human_callers
// by SlackDMVisibility), each DM partner bot, a third in-channel bot with
// no DM, and admin.
//
// The roster deployment is ConnectorsSlack (the allowlisted channels
// ChannelPublic and ChannelPrivate) with SlackDMRosterInstance, which
// limits the DMs to SlackDMRosterDMs: exactly two DMs, each with a bot
// in one allowlisted channel. Every expectation is computed here from
// the fake's constants (its channel members, its DM parties), never read
// from recall, so a test comparing recall's answer with an entry
// compares it with the rule:
//
//	visible = (allowlisted channels the poster is in ∪ its included DMs) − excluded
//
// where excluded is what the test made unreadable (a membership gone
// stale, a channel the bot left). Every ID is a host-neutral placeholder
// (REQ-0); the roster adds no literal of its own.

import (
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// SlackDMRosterDMs are the DMs the roster deployment includes, sorted:
// the token owner's DMs with the two partner bots.
var SlackDMRosterDMs = []string{fakeslack.DMBotPublic, fakeslack.DMBotPrivate}

// SlackDMRosterInstance is the roster deployment's instance options:
// dm_bots_only lists the two partner bots, so of the DM family's
// otherwise-qualifying DMs exactly SlackDMRosterDMs are included.
func SlackDMRosterInstance() []SlackInstanceOption {
	return []SlackInstanceOption{SlackDMBotsOnly(fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate)}
}

// SlackDMRosterConversations is every conversation the roster deployment
// ingests, sorted: the allowlisted channels and SlackDMRosterDMs. Admin
// sees them all.
func SlackDMRosterConversations() []string {
	return sortedUnion(ConnectorsSlackChannels(), SlackDMRosterDMs)
}

// SlackPosterID is the poster ID of a fake Slack user under the Slack
// harness's instance (ConnectorsInstanceWork): `work:<native>`.
func SlackPosterID(native string) string {
	return ConnectorsInstanceWork + ident.Separator + native
}

// SlackConversationRef is the conversation reference of a fake Slack
// conversation under the Slack harness's instance: `work:<native>`.
func SlackConversationRef(native string) string {
	return ConnectorsInstanceWork + ident.Separator + native
}

// SlackDMVisibility is the roster deployment's visibility.yaml: enforced,
// the token owner listed in human_callers, and membership_max_age set to
// maxAge when it is positive (the default otherwise). Use it as
// Options.Visibility in-process (it then also sets the runner's
// MembershipMaxAge) and as Serve.Visibility served.
func SlackDMVisibility(maxAge time.Duration) VisibilityFixture {
	spec := VisibilitySpec{HumanCallers: []string{SlackPosterID(fakeslack.UserOwner)}}
	if maxAge > 0 {
		spec.MembershipMaxAge = maxAge.String()
	}
	return VisibilityPresent("slack-dm-roster", spec)
}

// SlackDMRosterEntry is one caller of the Slack DM roster.
type SlackDMRosterEntry struct {
	// Name identifies the caller, for subtest names.
	Name string

	// Declares is RosterDeclaresPoster (SlackPosterID(Native)) or
	// RosterDeclaresAdmin (the run-time admin secret).
	Declares RosterDeclares

	// Native is the poster's native user ID; "" for admin.
	Native string

	// HumanCaller: the poster is a human, listed in human_callers.
	HumanCaller bool

	// Channels are the allowlisted channels the poster is a member of,
	// and DMs the roster DMs it is a party to, each sorted.
	Channels []string
	DMs      []string
}

// Admin reports whether the entry is admin: it sees every conversation
// (SlackDMRosterConversations).
func (e SlackDMRosterEntry) Admin() bool { return e.Declares == RosterDeclaresAdmin }

// PosterID is the entry's declared poster ID; "" for admin.
func (e SlackDMRosterEntry) PosterID() string {
	if e.Admin() {
		return ""
	}
	return SlackPosterID(e.Native)
}

// Visible is the entry's visible conversations, sorted, without
// excluded (conversations the test made unreadable to it): every roster
// conversation for admin, its Channels and DMs otherwise.
func (e SlackDMRosterEntry) Visible(excluded ...string) []string {
	all := SlackDMRosterConversations()
	if !e.Admin() {
		all = sortedUnion(e.Channels, e.DMs)
	}
	return slices.DeleteFunc(all, func(c string) bool { return slices.Contains(excluded, c) })
}

// VisibleRefs is Visible as conversation references
// (SlackConversationRef), sorted.
func (e SlackDMRosterEntry) VisibleRefs(excluded ...string) []string {
	var out []string
	for _, c := range e.Visible(excluded...) {
		out = append(out, SlackConversationRef(c))
	}
	slices.Sort(out)
	return out
}

// Sees reports whether conversation is in Visible(excluded...).
func (e SlackDMRosterEntry) Sees(conversation string, excluded ...string) bool {
	return slices.Contains(e.Visible(excluded...), conversation)
}

// The roster's entries, by role.
var (
	// SlackDMRosterOwner is the token owner: a human in both allowlisted
	// channels and a party to every roster DM, listed in human_callers.
	SlackDMRosterOwner = SlackDMRosterEntry{
		Name: "token owner", Native: fakeslack.UserOwner, HumanCaller: true,
		Channels: ConnectorsSlackChannels(), DMs: SlackDMRosterDMs,
	}
	// SlackDMRosterBotPublic is the partner bot of DMBotPublic, a member
	// of ChannelPublic.
	SlackDMRosterBotPublic = SlackDMRosterEntry{
		Name: "public-channel DM partner bot", Native: fakeslack.UserDMBotPublic,
		Channels: []string{fakeslack.ChannelPublic}, DMs: []string{fakeslack.DMBotPublic},
	}
	// SlackDMRosterBotPrivate is the partner bot of DMBotPrivate, a
	// member of ChannelPrivate.
	SlackDMRosterBotPrivate = SlackDMRosterEntry{
		Name: "private-channel DM partner bot", Native: fakeslack.UserDMBotPrivate,
		Channels: []string{fakeslack.ChannelPrivate}, DMs: []string{fakeslack.DMBotPrivate},
	}
	// SlackDMRosterBotNoDM is the third in-channel bot (UserDMBotRoster,
	// in ChannelPublic) with no DM.
	SlackDMRosterBotNoDM = SlackDMRosterEntry{
		Name: "in-channel bot with no DM", Native: fakeslack.UserDMBotRoster,
		Channels: []string{fakeslack.ChannelPublic},
	}
	// SlackDMRosterAdmin declares the run-time admin secret.
	SlackDMRosterAdmin = SlackDMRosterEntry{Name: "admin", Declares: RosterDeclaresAdmin}
)

// SlackDMRoster is every roster caller.
var SlackDMRoster = []SlackDMRosterEntry{
	SlackDMRosterOwner,
	SlackDMRosterBotPublic,
	SlackDMRosterBotPrivate,
	SlackDMRosterBotNoDM,
	SlackDMRosterAdmin,
}

// SlackDMToken is the token every message text of a fake conversation
// carries (an allowlisted or off-allowlist channel, or any DM of the
// default and DM families); "" for any other.
func SlackDMToken(conversation string) string {
	return map[string]string{
		fakeslack.ChannelPublic:       fakeslack.TokenPublic,
		fakeslack.ChannelPrivate:      fakeslack.TokenPrivate,
		fakeslack.ChannelOffAllowlist: fakeslack.TokenOffAllowlist,
		fakeslack.DMOwner:             fakeslack.TokenDM,
		fakeslack.GroupDMOwner:        fakeslack.TokenGroupDM,
		fakeslack.DMBotPublic:         fakeslack.TokenDMBotPublic,
		fakeslack.DMBotPrivate:        fakeslack.TokenDMBotPrivate,
		fakeslack.DMBotOffAllowlist:   fakeslack.TokenDMBotOffAllowlist,
		fakeslack.DMBotUnknownFlag:    fakeslack.TokenDMBotUnknownFlag,
		fakeslack.DMBotIntegration:    fakeslack.TokenDMBotIntegration,
		fakeslack.DMBotAdd:            fakeslack.TokenDMBotAdd,
		fakeslack.DMNonBot:            fakeslack.TokenDMNonBot,
		fakeslack.DMBotOnlyExcluded:   fakeslack.TokenDMBotOnlyExcluded,
		fakeslack.DMSelf:              fakeslack.TokenDMSelf,
		fakeslack.DMBotToBot:          fakeslack.TokenDMBotToBot,
		fakeslack.GroupDMBots:         fakeslack.TokenGroupDMBots,
	}[conversation]
}

// RosterCaller is entry e's declaration in-process (Status, LexicalAs):
// the harness's admin secret for admin, its poster ID otherwise.
func (s *SlackHarness) RosterCaller(e SlackDMRosterEntry) core.CallerDeclaration {
	if e.Admin() {
		return core.DeclareCaller(s.Secrets.AdminSecret.Reveal())
	}
	return core.DeclareCaller(e.PosterID())
}

// RosterCaller is entry e's declaration on serve's surfaces: the admin
// secret through a run-time-named variable (CallerEnv; never on argv)
// for admin, its poster ID as a literal otherwise.
func (s *SlackServe) RosterCaller(tb testing.TB, e SlackDMRosterEntry) SurfaceCaller {
	tb.Helper()
	if e.Admin() {
		return CallerEnv(matrixCallerVar(tb), s.Secrets.AdminSecret.Reveal())
	}
	return CallerLiteral(e.PosterID())
}

// sortedUnion is the sorted union of the lists, without duplicates.
func sortedUnion(lists ...[]string) []string {
	var out []string
	for _, l := range lists {
		out = append(out, l...)
	}
	slices.Sort(out)
	return slices.Compact(out)
}
