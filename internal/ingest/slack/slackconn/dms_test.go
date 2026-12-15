package slackconn_test

// Scope: which of the token owner's DMs the connector includes, in-process through the testkit
// Slack harness against the fake's DM family (testkit.SlackDMListFake),
// on the test clock:
//
//   - the selection matrix: one table over config (defaults,
//     dm_bots_add only, dm_bots_only only, both lists, an empty
//     dm_bots_only, dm_include false) by fixture partner, with a named
//     subtest per config and partner; the expected included set is
//     computed from the fixture constants by the rule (membership of an
//     allowlisted channel or dm_bots_add, then dm_bots_only, then a true
//     bot flag, unknown counting as not a bot), never read from recall;
//   - per partner: an included DM is recorded as kind dm with no name,
//     its members exactly its two parties in a complete snapshot, and
//     its token lexically findable; an excluded DM (every group DM,
//     self-DM, bot-to-bot DM and human DM included) has no conversation,
//     membership or item record and no request ever names it; a partner
//     failing the membership condition is never asked about through
//     users.info, a partner past it with no stored flag is asked during
//     selection, and one whose stored flag is known is not; a partner in
//     no allowlisted channel whose DM is excluded (the non-bot on
//     dm_bots_add, which is asked about) has no poster record;
//   - per config: every users.info ID DM selection asks about is an
//     allowlisted-channel member or on dm_bots_add, and none is asked
//     again within one poster-refresh period; users.conversations asks
//     for the 1:1 DM type only, and with dm_include false it is never
//     called;
//   - a stale channel snapshot (members fetch failing, the clock past
//     membership_max_age) no longer admits its bot, unless the bot is on
//     dm_bots_add;
//   - a failed selection lookup keeps the last known flag (unknown when
//     there is none), the directory's when only a poster refresh has
//     answered (after a restart);
//   - a DM's own fresh membership never meets the membership condition:
//     a dm_bots_add bot dropped from the list at a restart loses its DM.
//
// Not here: the human partner across poster refresh and `recall poster
// list`, two-member visibility, and a DM that stops being polled, kept
// and goes admin-only (test/acceptance's Slack DM file); the DM keys'
// config parsing (internal/config/connectors_test.go); the dm_bots_only
// warning (dm_list_warning_test.go); the legacy refusal of a DM ID on
// `channels` (conversations_test.go).

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// dmPartner is one of the fake's DM family conversations, seen from the
// token owner, with the facts the DM rule reads, as the fake's
// constants document them.
type dmPartner struct {
	name string
	// user is the DM's other party; "" for a conversation that is not a
	// 1:1 DM of the owner with someone else (never included).
	user string
	dm   string
	// msg is the DM's message, authored by user.
	msg fakeslack.MessageKey
	// channels are the allowlisted channels user is a member of.
	channels []string
	// bot is user's bot flag as users.info reports it.
	bot ingest.Flag
}

var (
	partnerBotPublic = dmPartner{name: "bot in public channel", user: fakeslack.UserDMBotPublic, dm: fakeslack.DMBotPublic,
		msg: fakeslack.MsgDMBotPublic, channels: []string{fakeslack.ChannelPublic}, bot: ingest.FlagTrue}
	partnerBotPrivate = dmPartner{name: "bot in private channel", user: fakeslack.UserDMBotPrivate, dm: fakeslack.DMBotPrivate,
		msg: fakeslack.MsgDMBotPrivate, channels: []string{fakeslack.ChannelPrivate}, bot: ingest.FlagTrue}
	partnerBotOffAllowlist = dmPartner{name: "bot only in off-allowlist channel", user: fakeslack.UserDMBotOffAllowlist,
		dm: fakeslack.DMBotOffAllowlist, msg: fakeslack.MsgDMBotOffAllowlist, bot: ingest.FlagTrue}
	partnerBotUnknownFlag = dmPartner{name: "unknown-flag bot in public channel", user: fakeslack.UserDMBotUnknownFlag,
		dm: fakeslack.DMBotUnknownFlag, msg: fakeslack.MsgDMBotUnknownFlag, channels: []string{fakeslack.ChannelPublic}, bot: ingest.FlagUnknown}
	partnerBotIntegration = dmPartner{name: "integration bot", user: fakeslack.UserDMBotIntegration,
		dm: fakeslack.DMBotIntegration, msg: fakeslack.MsgDMBotIntegration, bot: ingest.FlagTrue}
	partnerBotAdd = dmPartner{name: "out-of-channel bot", user: fakeslack.UserDMBotAdd, dm: fakeslack.DMBotAdd,
		msg: fakeslack.MsgDMBotAdd, bot: ingest.FlagTrue}
	partnerNonBot = dmPartner{name: "non-bot", user: fakeslack.UserDMNonBot, dm: fakeslack.DMNonBot,
		msg: fakeslack.MsgDMNonBot, bot: ingest.FlagFalse}
	partnerBotOnlyExcluded = dmPartner{name: "second bot in public channel", user: fakeslack.UserDMBotOnlyExcluded,
		dm: fakeslack.DMBotOnlyExcluded, msg: fakeslack.MsgDMBotOnlyExcluded, channels: []string{fakeslack.ChannelPublic}, bot: ingest.FlagTrue}
	partnerHuman = dmPartner{name: "human", user: fakeslack.UserDMPartner, dm: fakeslack.DMOwner,
		msg: fakeslack.MsgDMPartner, bot: ingest.FlagFalse}
)

// dmPartners is every row of the matrix's partner axis.
var dmPartners = []dmPartner{
	partnerBotPublic, partnerBotPrivate, partnerBotOffAllowlist, partnerBotUnknownFlag,
	partnerBotIntegration, partnerBotAdd, partnerNonBot, partnerBotOnlyExcluded, partnerHuman,
	{name: "self-DM", dm: fakeslack.DMSelf},
	{name: "bot-to-bot DM", dm: fakeslack.DMBotToBot},
	{name: "group DM with bots", dm: fakeslack.GroupDMBots},
	{name: "group DM", dm: fakeslack.GroupDMOwner},
}

// dmConfig is one instance's DM keys.
type dmConfig struct {
	name string
	// off sets dm_include: false (absent otherwise: the default, true).
	off bool
	// add is dm_bots_add; nil leaves the key absent.
	add []string
	// only is dm_bots_only; nil leaves it unset, a non-nil empty list
	// sets it empty (no one admitted).
	only []string
}

func (c dmConfig) options() []testkit.SlackInstanceOption {
	var o []testkit.SlackInstanceOption
	if c.off {
		o = append(o, testkit.SlackDMInclude(false))
	}
	if c.add != nil {
		o = append(o, testkit.SlackDMBotsAdd(c.add...))
	}
	if c.only != nil {
		o = append(o, testkit.SlackDMBotsOnly(c.only...))
	}
	return o
}

// member is the rule's condition 1 for p's partner, with fresh the
// allowlisted channels whose membership snapshot is fresh: a member of
// one of them, or on dm_bots_add. False for a conversation that is not a
// 1:1 DM of the owner with someone else, and with DMs off.
func (c dmConfig) member(p dmPartner, fresh []string) bool {
	if c.off || p.user == "" {
		return false
	}
	for _, ch := range p.channels {
		if slices.Contains(fresh, ch) {
			return true
		}
	}
	return slices.Contains(c.add, p.user)
}

// includes is the DM rule: condition 1, then dm_bots_only, then a true
// bot flag (unknown is not a bot).
func (c dmConfig) includes(p dmPartner, fresh []string) bool {
	return c.member(p, fresh) && (c.only == nil || slices.Contains(c.only, p.user)) && p.bot == ingest.FlagTrue
}

// dmConfigs is the matrix's config axis.
var dmConfigs = []dmConfig{
	{name: "defaults"},
	{name: "dm_bots_add only",
		add: []string{fakeslack.UserDMBotAdd, fakeslack.UserDMNonBot, fakeslack.UserDMBotUnknownFlag}},
	{name: "dm_bots_only only",
		only: []string{fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate, fakeslack.UserDMBotAdd,
			fakeslack.UserDMNonBot, fakeslack.UserDMBotUnknownFlag}},
	{name: "both lists",
		add:  []string{fakeslack.UserDMBotAdd, fakeslack.UserDMNonBot, fakeslack.UserDMBotOffAllowlist},
		only: []string{fakeslack.UserDMBotPrivate, fakeslack.UserDMBotAdd, fakeslack.UserDMNonBot, fakeslack.UserDMBotUnknownFlag}},
	{name: "empty dm_bots_only", add: []string{fakeslack.UserDMBotAdd}, only: []string{}},
	{name: "dm_include false", off: true, add: []string{fakeslack.UserDMBotAdd}},
}

// dmMatrixCycles is how many cycles each matrix row runs: condition 1
// reads the previous cycle's channel snapshots and stored flags (the
// first full poster refresh), so channel bots' DMs are listed from the
// second cycle; the third shows nothing is asked again.
const dmMatrixCycles = 3

// selectionLookups returns the users.info requests a cycle's DM
// selection made: those right after the cycle's users.conversations
// listing, before any other request (selection runs inside
// Conversations, after the listing and before the membership refresh).
func selectionLookups(reqs []fakeslack.Request) []fakeslack.Request {
	var out []fakeslack.Request
	listed := false
	for _, q := range reqs {
		switch {
		case q.Method == fakeslack.MethodUsersConversations:
			listed, out = true, nil
		case listed && q.Method == fakeslack.MethodUsersInfo:
			out = append(out, q)
		case listed:
			return out
		}
	}
	return out
}

// lookupUsers is the user IDs of users.info requests, in order.
func lookupUsers(reqs []fakeslack.Request) []string {
	out := make([]string, 0, len(reqs))
	for _, q := range reqs {
		out = append(out, q.User)
	}
	return out
}

// dmCycle runs one cycle, fails t on an instance-wide failure, and
// returns the cycle's selection lookups.
func dmCycle(t *testing.T, s *testkit.SlackHarness) []fakeslack.Request {
	t.Helper()
	rep, reqs := cycleRequests(t, s)
	if rep.InstanceError != nil {
		t.Fatalf("cycle %d: instance error %v", len(s.Reports), rep.InstanceError)
	}
	return selectionLookups(reqs)
}

// lastListed reports whether the last cycle listed conversation.
func lastListed(s *testkit.SlackHarness, conversation string) bool {
	return slices.Contains(s.Reports[len(s.Reports)-1].Conversations, conversation)
}

// wantIncludedDM asserts p's DM is recorded included as kind dm with no
// name, its current members are exactly the owner and the partner in a
// complete snapshot, and its token finds exactly its message.
func wantIncludedDM(t *testing.T, s *testkit.SlackHarness, p dmPartner) {
	t.Helper()
	rec, ok := convRecords(s.Conversations(t))[p.dm]
	if want := (convRecord{Kind: ingest.ConversationDM, Included: true}); !ok || rec != want {
		t.Errorf("conversation record = %+v (recorded %v); want %+v", rec, ok, want)
	}
	cur, _ := currentMembers(t, s, p.dm)
	want := []string{pid(t, fakeslack.UserOwner), pid(t, p.user)}
	slices.Sort(want)
	if !slices.Equal(cur, want) {
		t.Errorf("current members = %v; want exactly the two parties %v", cur, want)
	}
	if snap := snapshot(t, s, p.dm); !snap.Complete {
		t.Errorf("membership snapshot %+v; want complete", snap)
	}
	got := lexicalIDs(t, s, testkit.SlackDMToken(p.dm))
	if wantIDs := []string{extID(p.dm, s.Fake.MustTS(t, p.msg))}; !slices.Equal(got, wantIDs) {
		t.Errorf("lexical lookup of the DM's token = %v; want %v", got, wantIDs)
	}
}

// wantNoDMTrace asserts conversation has no conversation, membership or
// item record, its token finds nothing, and no request ever named it.
func wantNoDMTrace(t *testing.T, s *testkit.SlackHarness, conversation string) {
	t.Helper()
	if rec, ok := convRecords(s.Conversations(t))[conversation]; ok {
		t.Errorf("conversation record %+v; want none", rec)
	}
	rows, err := s.Instance().Memberships(context.Background(), conversation)
	if err != nil {
		t.Fatalf("Memberships(%s): %v", conversation, err)
	}
	if len(rows) != 0 {
		t.Errorf("membership rows %+v; want none", rows)
	}
	if _, ok, err := s.Instance().MembershipSnapshot(context.Background(), conversation); err != nil || ok {
		t.Errorf("membership snapshot recorded %v (err %v); want none", ok, err)
	}
	if n := s.StoredCount(t, conversation); n != 0 {
		t.Errorf("%d items stored; want none", n)
	}
	if got := lexicalIDs(t, s, testkit.SlackDMToken(conversation)); len(got) != 0 {
		t.Errorf("lexical lookup of the DM's token = %v; want nothing", got)
	}
	if got := requestsNaming(s.Fake, conversation); len(got) != 0 {
		t.Errorf("requests naming it: %v; want none", got)
	}
}

func TestDMSelection_Matrix(t *testing.T) {
	t.Parallel()
	allowlisted := testkit.ConnectorsSlackChannels()
	for _, cfg := range dmConfigs {
		t.Run(cfg.name, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
			var perCycle [][]string
			var selected []string
			for range dmMatrixCycles {
				ids := lookupUsers(dmCycle(t, s))
				perCycle = append(perCycle, ids)
				selected = append(selected, ids...)
			}

			for _, p := range dmPartners {
				t.Run(p.name, func(t *testing.T) {
					include := cfg.includes(p, allowlisted)
					if got := lastListed(s, p.dm); got != include {
						t.Errorf("listed in the last cycle = %v; want %v", got, include)
					}
					if include {
						wantIncludedDM(t, s, p)
					} else {
						wantNoDMTrace(t, s, p.dm)
					}
					if p.user == "" {
						return
					}
					member := cfg.member(p, allowlisted)
					switch {
					case !member:
						// A channel member is still asked by poster
						// refresh (with DMs off); anyone else never.
						if slices.Contains(selected, p.user) || (len(p.channels) == 0 && s.Fake.UsersInfoAsked(p.user)) {
							t.Errorf("users.info asked about %s, which fails the membership condition (selection asked %v)", p.user, perCycle)
						}
					case len(p.channels) == 0 || !p.bot.Known():
						if !slices.Contains(selected, p.user) {
							t.Errorf("DM selection never asked users.info about %s (past the membership condition, no stored flag); selection asked %v", p.user, perCycle)
						}
					default:
						if slices.Contains(selected, p.user) {
							t.Errorf("DM selection asked users.info about %s, whose stored flag is known; selection asked %v", p.user, perCycle)
						}
					}
					if !include && len(p.channels) == 0 {
						if got, ok := poster(t, s, p.user); ok {
							t.Errorf("poster record %+v; want none", got)
						}
					}
				})
			}

			t.Run("selection lookups", func(t *testing.T) {
				allowed := slices.Concat(cfg.add, s.Fake.Members(t, fakeslack.ChannelPublic), s.Fake.Members(t, fakeslack.ChannelPrivate))
				for _, id := range selected {
					if !slices.Contains(allowed, id) {
						t.Errorf("DM selection asked users.info about %s, neither an allowlisted-channel member nor on dm_bots_add (per cycle: %v)", id, perCycle)
					}
				}
				if cfg.off && len(selected) != 0 {
					t.Errorf("DM selection asked %v with dm_include false; want nothing", perCycle)
				}
				if last := perCycle[len(perCycle)-1]; len(last) != 0 {
					t.Errorf("the last cycle's selection asked %v again within one poster-refresh period; want nothing", last)
				}
			})

			t.Run("users.conversations", func(t *testing.T) {
				var listings []fakeslack.Request
				for _, q := range s.Fake.Requests() {
					if q.Method == fakeslack.MethodUsersConversations {
						listings = append(listings, q)
					}
				}
				if cfg.off {
					if len(listings) != 0 {
						t.Errorf("%d users.conversations requests with dm_include false; want none", len(listings))
					}
					return
				}
				if len(listings) < dmMatrixCycles {
					t.Errorf("%d users.conversations requests over %d cycles; want a listing every cycle", len(listings), dmMatrixCycles)
				}
				for _, q := range listings {
					if q.Types != fakeslack.TypeIM {
						t.Errorf("users.conversations types = %q; want the 1:1 DM type only (im)", q.Types)
					}
				}
			})
		})
	}
}

// TestDMSelection_StaleChannelSnapshot: once an allowlisted channel's
// membership snapshot is older than membership_max_age (its members
// fetch failing), its bot no longer meets the membership condition, so
// its DM is no longer listed, unless the bot is on dm_bots_add; the
// other channel, refreshed, still admits its bot.
func TestDMSelection_StaleChannelSnapshot(t *testing.T) {
	t.Parallel()
	for _, cfg := range []dmConfig{
		{name: "defaults"},
		{name: "on dm_bots_add", add: []string{fakeslack.UserDMBotPublic}},
	} {
		t.Run(cfg.name, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
			dmCycle(t, s)
			dmCycle(t, s)
			for _, p := range []dmPartner{partnerBotPublic, partnerBotPrivate} {
				if !lastListed(s, p.dm) {
					t.Fatalf("precondition: %s not listed with fresh channel snapshots", p.dm)
				}
			}

			s.Fake.SetConversationError(t, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic, fakeslack.ErrNotInChannel)
			maxAge := s.Settings.MembershipMaxAge
			s.Clock.Advance(maxAge + time.Minute)
			// The first cycle refreshes the private channel only; the
			// second judges condition 1 on that.
			dmCycle(t, s)
			dmCycle(t, s)
			if snap := snapshot(t, s, fakeslack.ChannelPublic); s.Clock.Now().Sub(snap.LastSuccessfulAt) <= maxAge || snap.LastAttemptOK {
				t.Fatalf("precondition: public channel snapshot %+v at %v is not stale with a failed attempt", snap, s.Clock.Now())
			}

			fresh := []string{fakeslack.ChannelPrivate}
			for _, p := range []dmPartner{partnerBotPublic, partnerBotPrivate} {
				if got, want := lastListed(s, p.dm), cfg.includes(p, fresh); got != want {
					t.Errorf("%s listed = %v; want %v", p.name, got, want)
				}
			}
		})
	}
}

// TestDMSelection_FailedLookupKeepsLastKnownFlag: a selection lookup
// that fails about the partner keeps the flag the last answer gave (a
// bot stays included), or unknown when there was none (not a bot, so
// excluded until a lookup answers).
func TestDMSelection_FailedLookupKeepsLastKnownFlag(t *testing.T) {
	t.Parallel()
	cfg := dmConfig{add: []string{fakeslack.UserDMBotAdd, fakeslack.UserDMBotOffAllowlist}}
	s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
	s.Fake.SetUserLookupError(t, fakeslack.UserDMBotOffAllowlist, fakeslack.ErrUserNotFound)
	dmCycle(t, s)
	dmCycle(t, s)
	if !lastListed(s, fakeslack.DMBotAdd) {
		t.Fatalf("precondition: %s not listed", fakeslack.DMBotAdd)
	}
	if lastListed(s, fakeslack.DMBotOffAllowlist) {
		t.Errorf("%s listed after only failed lookups; want excluded (no known flag is not a bot)", fakeslack.DMBotOffAllowlist)
	}

	// Past membership_max_age the DM's own membership no longer gives a
	// stored flag, and past the poster-refresh period selection asks
	// again: that lookup fails.
	s.Clock.Advance(max(s.Settings.MembershipMaxAge, s.Settings.PosterRefreshPeriod) + time.Minute)
	s.Fake.SetUserLookupError(t, fakeslack.UserDMBotAdd, fakeslack.ErrUserNotFound)
	asked := dmCycle(t, s)
	failed := slices.ContainsFunc(asked, func(q fakeslack.Request) bool {
		return q.User == fakeslack.UserDMBotAdd && q.Error == fakeslack.ErrUserNotFound
	})
	if !failed {
		t.Fatalf("precondition: selection made no failing lookup of %s; asked %+v", fakeslack.UserDMBotAdd, asked)
	}
	if !lastListed(s, fakeslack.DMBotAdd) {
		t.Errorf("%s not listed after a failed lookup; want the last known flag (true) kept", fakeslack.DMBotAdd)
	}
	if lastListed(s, fakeslack.DMBotOffAllowlist) {
		t.Errorf("%s listed; want excluded while its lookups fail", fakeslack.DMBotOffAllowlist)
	}

	// The lookup answering again admits the off-allowlist bot on
	// dm_bots_add (the last cycle began a new poster-refresh period).
	s.Fake.ClearUserLookupError(t, fakeslack.UserDMBotOffAllowlist)
	dmCycle(t, s)
	if !lastListed(s, fakeslack.DMBotOffAllowlist) {
		t.Errorf("%s not listed once its lookup answers; want included", fakeslack.DMBotOffAllowlist)
	}
}

// TestDMSelection_FailedLookupKeepsDirectoryFlag: after a restart, the
// first cycle's full poster refresh looks the partner up (selection,
// reading a fresh stored flag, does not ask), so the directory holds a
// true flag while selection's own memory holds nothing; once the stored
// flag is stale, selection asks, the lookup fails, and the directory's
// flag is kept: the bot's DM stays included.
func TestDMSelection_FailedLookupKeepsDirectoryFlag(t *testing.T) {
	t.Parallel()
	cfg := dmConfig{add: []string{fakeslack.UserDMBotAdd}}
	s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
	dmCycle(t, s)
	dmCycle(t, s)
	if !lastListed(s, fakeslack.DMBotAdd) {
		t.Fatalf("precondition: %s not listed", fakeslack.DMBotAdd)
	}

	s.Restart(t)
	rep, reqs := cycleRequests(t, s)
	if rep.InstanceError != nil {
		t.Fatalf("first cycle after restart: instance error %v", rep.InstanceError)
	}
	if asked := lookupUsers(selectionLookups(reqs)); slices.Contains(asked, fakeslack.UserDMBotAdd) {
		t.Fatalf("precondition: selection asked about %s with a fresh stored flag; asked %v", fakeslack.UserDMBotAdd, asked)
	}
	answered := slices.ContainsFunc(reqs, func(q fakeslack.Request) bool {
		return q.Method == fakeslack.MethodUsersInfo && q.User == fakeslack.UserDMBotAdd && q.Error == ""
	})
	if !answered {
		t.Fatalf("precondition: the restarted process's poster refresh made no successful lookup of %s", fakeslack.UserDMBotAdd)
	}

	// Past membership_max_age (within the poster-refresh period) the
	// stored flag is stale, so selection asks, and that lookup fails.
	if s.Settings.MembershipMaxAge+time.Minute >= s.Settings.PosterRefreshPeriod {
		t.Fatalf("precondition: membership_max_age %v is not within the poster-refresh period %v", s.Settings.MembershipMaxAge, s.Settings.PosterRefreshPeriod)
	}
	s.Clock.Advance(s.Settings.MembershipMaxAge + time.Minute)
	s.Fake.SetUserLookupError(t, fakeslack.UserDMBotAdd, fakeslack.ErrUserNotFound)
	asked := dmCycle(t, s)
	failed := slices.ContainsFunc(asked, func(q fakeslack.Request) bool {
		return q.User == fakeslack.UserDMBotAdd && q.Error == fakeslack.ErrUserNotFound
	})
	if !failed {
		t.Fatalf("precondition: selection made no failing lookup of %s; asked %+v", fakeslack.UserDMBotAdd, asked)
	}
	if !lastListed(s, fakeslack.DMBotAdd) {
		t.Errorf("%s not listed after a failed lookup; want the directory's last good flag (true) kept", fakeslack.DMBotAdd)
	}
}

// TestDMSelection_OwnDMMembershipDoesNotCount: a dm_bots_add bot in no
// allowlisted channel, dropped from dm_bots_add at a restart, no longer
// meets the membership condition although its DM's own membership is
// fresh with it current and its stored flag true; it is not asked about
// either.
func TestDMSelection_OwnDMMembershipDoesNotCount(t *testing.T) {
	t.Parallel()
	cfg := dmConfig{add: []string{fakeslack.UserDMBotAdd}}
	s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
	dmCycle(t, s)
	dmCycle(t, s)
	if !lastListed(s, fakeslack.DMBotAdd) {
		t.Fatalf("precondition: %s not listed", fakeslack.DMBotAdd)
	}
	cur, _ := currentMembers(t, s, fakeslack.DMBotAdd)
	snap := snapshot(t, s, fakeslack.DMBotAdd)
	age := s.Clock.Now().Sub(snap.LastSuccessfulAt)
	if !snap.Complete || !snap.LastAttemptOK || snap.LastSuccessfulAt.IsZero() || age < 0 || age >= s.Settings.MembershipMaxAge ||
		!slices.Contains(cur, pid(t, fakeslack.UserDMBotAdd)) {
		t.Fatalf("precondition: DM membership %v, snapshot %+v at %v; want fresh with the bot current", cur, snap, s.Clock.Now())
	}
	if p, ok := poster(t, s, fakeslack.UserDMBotAdd); !ok || flagOf(p.IsBot) != yes {
		t.Fatalf("precondition: poster %+v (recorded %v); want a stored true bot flag", p, ok)
	}

	s.RestartWithInstance(t)
	asked := lookupUsers(dmCycle(t, s))
	if lastListed(s, fakeslack.DMBotAdd) {
		t.Errorf("%s listed after the bot left dm_bots_add; its DM's own membership must not count", fakeslack.DMBotAdd)
	}
	if slices.Contains(asked, fakeslack.UserDMBotAdd) {
		t.Errorf("selection asked users.info about %s, which fails the membership condition", fakeslack.UserDMBotAdd)
	}
}
