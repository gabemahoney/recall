package testkit

// The Reader DM roster describes callers over SlackDMListFake. Expectations
// come from fixture memberships, independently of recall's stored answers.
// Readers have private and shared DMs, a person only seen in a Reader DM,
// group DMs, and a known bot with no visible memberships.

import (
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// SlackDMRosterDMs are the included direct and group DMs, sorted by callers.
var SlackDMRosterDMs = []string{fakeslack.DMBotPublic, fakeslack.DMBotPrivate, fakeslack.DMNonBot, fakeslack.DMBotToBot, fakeslack.GroupDMBots}

// SlackDMRosterReaders configures the two fixture Readers. Use it in Readers
// on either harness together with SlackDMListFake.
func SlackDMRosterReaders() []SlackReaderOptions {
	return []SlackReaderOptions{
		{Key: SecretsTokenKey, UserID: fakeslack.UserDMBotPublic},
		{Key: SecretsTokenKeyOther, UserID: fakeslack.UserDMBotPrivate},
	}
}

// SlackDMRosterInstance is the Reader roster's configuration-only counterpart.
func SlackDMRosterInstance() []SlackInstanceOption {
	return []SlackInstanceOption{SlackReaders(SecretsTokenKey, SecretsTokenKeyOther)}
}

// SlackDMRosterConversations is the complete included union, seen by admin.
func SlackDMRosterConversations() []string {
	return sortedUnion([]string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate}, SlackDMRosterDMs)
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
// the fixture humans listed in human_callers, and membership_max_age set to
// maxAge when it is positive (the default otherwise). Use it as
// Options.Visibility in-process (it then also sets the runner's
// MembershipMaxAge) and as Serve.Visibility served.
func SlackDMVisibility(maxAge time.Duration) VisibilityFixture {
	spec := VisibilitySpec{HumanCallers: []string{SlackPosterID(fakeslack.UserOwner), SlackPosterID(fakeslack.UserDMNonBot)}}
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

	// Channels are the included channels the poster is a member of,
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
	if e.Admin() {
		return all
	}
	all = sortedUnion(e.Channels, e.DMs)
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
	SlackDMRosterOwner = SlackDMRosterEntry{
		Name: "human channel member", Native: fakeslack.UserOwner, HumanCaller: true,
		Channels: []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate},
		DMs:      []string{fakeslack.DMBotPublic, fakeslack.DMBotPrivate, fakeslack.GroupDMBots},
	}
	SlackDMRosterBotPublic = SlackDMRosterEntry{
		Name: "public Reader", Native: fakeslack.UserDMBotPublic,
		Channels: []string{fakeslack.ChannelPublic},
		DMs:      []string{fakeslack.DMBotPublic, fakeslack.DMNonBot, fakeslack.DMBotToBot, fakeslack.GroupDMBots},
	}
	SlackDMRosterBotPrivate = SlackDMRosterEntry{
		Name: "private Reader", Native: fakeslack.UserDMBotPrivate,
		Channels: []string{fakeslack.ChannelPrivate},
		DMs:      []string{fakeslack.DMBotPrivate, fakeslack.DMBotToBot, fakeslack.GroupDMBots},
	}
	SlackDMRosterBotNoDM = SlackDMRosterEntry{
		Name: "other channel bot", Native: fakeslack.UserDMBotRoster,
		Channels: []string{fakeslack.ChannelPublic},
	}
	SlackDMRosterPerson = SlackDMRosterEntry{
		Name: "person only in a Reader DM", Native: fakeslack.UserDMNonBot, HumanCaller: true,
		DMs: []string{fakeslack.DMNonBot},
	}
	SlackDMRosterZero  = SlackDMRosterEntry{Name: "bot without memberships", Native: fakeslack.UserDMBotAdd}
	SlackDMRosterAdmin = SlackDMRosterEntry{Name: "admin", Declares: RosterDeclaresAdmin}
)

// SlackDMRoster covers Readers, humans, other bots, no visibility and admin.
var SlackDMRoster = []SlackDMRosterEntry{
	SlackDMRosterOwner, SlackDMRosterBotPublic, SlackDMRosterBotPrivate,
	SlackDMRosterBotNoDM, SlackDMRosterPerson, SlackDMRosterZero, SlackDMRosterAdmin,
}

// SlackDMToken is the token every message text of a fake conversation
// carries (a channel or any DM of the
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
