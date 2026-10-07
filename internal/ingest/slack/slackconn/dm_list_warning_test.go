package slackconn_test

// Scope: the DM-list warning (SR-5.3 list warning, SR-18.5), in-process
// through the testkit Slack harness against the fake's DM family
// (testkit.SlackDMListFake), on the test clock, read back from durable
// instance health (SlackHarness.Health) and admin status
// (SlackHarness.AdminStatus):
//
//   - the warning matrix: per config (dms_test.go's selection configs
//     plus two that set dm_bots_only next to a non-bot on dm_bots_add, or
//     with dm_include false), the cycle's taken set and the stored poster
//     IDs are exactly the bots dm_bots_only leaves out whose DM would
//     otherwise be included (hand-derived per config, for the first cycle,
//     when only dm_bots_add admits, and from the second, when the
//     allowlisted channels' memberships count too), and admin status
//     carries that many bots and those IDs; a named row per partner says
//     whether it is counted, so counting a non-bot, the unknown-flag bot,
//     the integration bot, an out-of-channel bot not on dm_bots_add, a
//     qualifying bot on dm_bots_only or a channel bot with no DM fails
//     that row; a counted bot in no allowlisted channel has no poster
//     record;
//   - the warning clears once the excluded bot has left every
//     allowlisted channel, and at the first cycle after a restart whose
//     config removes the exclusion (the bot named on dm_bots_only,
//     dm_bots_only unset, dm_include false); it survives the restart
//     until then;
//   - a cycle whose DM listing fails (users.conversations answering 5xx),
//     or that does not list (credentials refused, then the wait to retry
//     them), keeps the stored warning, though a successful listing would
//     have cleared it.
//
// Not here: which DMs are included (dms_test.go); the runner's and core's
// handling of any list-exclusion report (internal/connector/
// runner_list_exclusions_test.go); the store's rows
// (internal/store/connector_list_exclusions_test.go); who sees the
// warning, its count and the IDs on each surface
// (test/acceptance/cross_surface_status_test.go).

import (
	"net/http"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// partnerBotNoDM is a bot in an allowlisted channel with no DM with the
// token owner: never a DM partner, so never counted.
var partnerBotNoDM = dmPartner{name: "bot in public channel with no DM", user: fakeslack.UserDMBotRoster,
	channels: []string{fakeslack.ChannelPublic}, bot: ingest.FlagTrue}

// dmConfigNamed returns dms_test.go's selection config named name.
func dmConfigNamed(t *testing.T, name string) dmConfig {
	t.Helper()
	for _, c := range dmConfigs {
		if c.name == name {
			return c
		}
	}
	t.Fatalf("no DM selection config named %q", name)
	return dmConfig{}
}

// onlyOnlyConfig names the selection config the clearing, restart and
// failure tests start from: its dm_bots_only leaves out
// UserDMBotOnlyExcluded alone.
const onlyOnlyConfig = "dm_bots_only only"

// warningConnector returns the harness instance's entry in admin
// status.
func warningConnector(t *testing.T, s *testkit.SlackHarness) availability.ConnectorStatus {
	t.Helper()
	for _, c := range s.AdminStatus(t).Connectors {
		if c.Name == s.InstanceName {
			return c
		}
	}
	t.Fatalf("admin status has no connector entry for %s", s.InstanceName)
	return availability.ConnectorStatus{}
}

// pids returns the poster IDs of natives, in order.
func pids(t *testing.T, natives []string) []string {
	t.Helper()
	out := make([]string, 0, len(natives))
	for _, n := range natives {
		out = append(out, pid(t, n))
	}
	return out
}

// storedWarning returns the stored warning's poster IDs, failing t when
// no health is recorded.
func storedWarning(t *testing.T, s *testkit.SlackHarness) []string {
	t.Helper()
	h, ok := s.Health(t)
	if !ok {
		t.Fatalf("no health recorded")
	}
	return h.ListExcluded
}

// wantStoredWarning asserts the stored warning holds exactly the poster
// IDs of natives (sorted), and admin status shows as many bots and those
// IDs, or no warning when natives is empty.
func wantStoredWarning(t *testing.T, s *testkit.SlackHarness, natives []string) {
	t.Helper()
	want := pids(t, natives)
	if got := storedWarning(t, s); !slices.Equal(got, want) {
		t.Errorf("stored warning %v; want %v", got, want)
	}
	w := warningConnector(t, s).DMListWarning
	switch {
	case len(want) == 0 && w != nil:
		t.Errorf("admin status warning %+v; want none", *w)
	case len(want) == 0:
	case w == nil:
		t.Errorf("admin status has no warning; want %d bots %v", len(want), want)
	case w.BotCount != len(want) || !slices.Equal(w.PosterIDs, want):
		t.Errorf("admin status warning %+v; want %d bots %v", *w, len(want), want)
	}
}

// wantTakenWarning asserts the last cycle took the connector's list
// exclusions as exactly natives (sorted), and the stored warning
// followed (wantStoredWarning).
func wantTakenWarning(t *testing.T, s *testkit.SlackHarness, natives []string) {
	t.Helper()
	rep := s.Reports[len(s.Reports)-1]
	if rep.InstanceError != nil {
		t.Fatalf("cycle %d: instance error %v", len(s.Reports), rep.InstanceError)
	}
	if !rep.ListExclusionsTaken || !slices.Equal(rep.ListExcluded, natives) {
		t.Errorf("cycle %d took list exclusions %v: %v; want taken: %v", len(s.Reports), rep.ListExclusionsTaken, rep.ListExcluded, natives)
	}
	wantStoredWarning(t, s, natives)
}

// TestDMListWarning_Matrix: per config, the warning names exactly the
// bots dm_bots_only leaves out whose DM would otherwise be included,
// first among dm_bots_add's bots (no channel membership is recorded
// before the first cycle), then among the allowlisted channels' members
// too; one named row per partner.
func TestDMListWarning_Matrix(t *testing.T) {
	t.Parallel()
	const (
		bPublic  = fakeslack.UserDMBotPublic
		bPrivate = fakeslack.UserDMBotPrivate
		bOffList = fakeslack.UserDMBotOffAllowlist
		bAdd     = fakeslack.UserDMBotAdd
		bExcl    = fakeslack.UserDMBotOnlyExcluded
		nonBot   = fakeslack.UserDMNonBot
	)
	cases := []struct {
		cfg dmConfig
		// first is the set after the first cycle, later after the second
		// and third (native IDs, sorted).
		first, later []string
	}{
		{cfg: dmConfigNamed(t, "defaults")},
		{cfg: dmConfigNamed(t, "dm_bots_add only")},
		// The second bot in the public channel is the only one left out;
		// the out-of-channel bot on dm_bots_only is not on dm_bots_add.
		{cfg: dmConfigNamed(t, onlyOnlyConfig), later: []string{bExcl}},
		// The off-allowlist bot is on dm_bots_add, not on dm_bots_only.
		{cfg: dmConfigNamed(t, "both lists"), first: []string{bOffList}, later: []string{bPublic, bOffList, bExcl}},
		// Empty: every bot that meets the membership condition.
		{cfg: dmConfigNamed(t, "empty dm_bots_only"), first: []string{bAdd}, later: []string{bPublic, bPrivate, bAdd, bExcl}},
		{cfg: dmConfigNamed(t, "dm_include false")},
		// The non-bot on dm_bots_add and the unknown-flag bot in the
		// public channel meet the membership condition and are not on
		// dm_bots_only; neither is a bot. The private-channel bot
		// qualifies on dm_bots_only; the out-of-channel bot is on no list.
		{cfg: dmConfig{name: "dm_bots_only leaves out a non-bot on dm_bots_add and the unknown-flag bot",
			add: []string{nonBot}, only: []string{bPrivate}}, later: []string{bPublic, bExcl}},
		// With DMs on this would leave out the private-channel bot and
		// the second public-channel bot.
		{cfg: dmConfig{name: "dm_include false with dm_bots_only set", off: true, only: []string{bPublic}}},
	}
	partners := append(slices.Clone(dmPartners), partnerBotNoDM)
	for _, tc := range cases {
		t.Run(tc.cfg.name, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: tc.cfg.options()})
			s.Cycle(t)
			t.Run("first cycle", func(t *testing.T) { wantTakenWarning(t, s, tc.first) })
			for _, cycle := range []string{"second cycle", "third cycle"} {
				s.Cycle(t)
				t.Run(cycle, func(t *testing.T) { wantTakenWarning(t, s, tc.later) })
			}

			stored := storedWarning(t, s)
			for _, p := range partners {
				if p.user == "" {
					continue // not a 1:1 DM of the owner with someone else
				}
				t.Run(p.name, func(t *testing.T) {
					want := slices.Contains(tc.later, p.user)
					if got := slices.Contains(stored, pid(t, p.user)); got != want {
						t.Errorf("counted in the warning = %v; want %v (bot flag %v, in allowlisted channels %v, on dm_bots_add %v, on dm_bots_only %v)",
							got, want, p.bot, p.channels, slices.Contains(tc.cfg.add, p.user), slices.Contains(tc.cfg.only, p.user))
					}
					if want && len(p.channels) == 0 {
						if got, ok := poster(t, s, p.user); ok {
							t.Errorf("poster record %+v for a counted bot in no allowlisted channel; want none", got)
						}
					}
				})
			}
		})
	}
}

// TestDMListWarning_ClearsWhenTheBotLeavesEveryAllowlistedChannel: a bot
// left out by dm_bots_only stays counted while it is a member of one
// allowlisted channel, and the warning clears at the first cycle whose
// selection reads a membership snapshot without it in any: the cycle
// after the one whose membership refresh records the departure
// (selection reads the previous cycle's snapshots).
func TestDMListWarning_ClearsWhenTheBotLeavesEveryAllowlistedChannel(t *testing.T) {
	t.Parallel()
	excl := fakeslack.UserDMBotOnlyExcluded
	cfg := dmConfigNamed(t, onlyOnlyConfig)
	s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, excl)
	s.Cycles(t, 2)
	wantTakenWarning(t, s, []string{excl})

	// leave removes the bot from channel and runs the cycle whose
	// membership refresh records it.
	leave := func(channel string) {
		t.Helper()
		s.Fake.RemoveMember(t, channel, excl)
		s.Cycle(t)
		if cur, _ := currentMembers(t, s, channel); slices.Contains(cur, pid(t, excl)) {
			t.Fatalf("precondition: %s still current in %s after a membership refresh (%v)", excl, channel, cur)
		}
	}

	leave(fakeslack.ChannelPublic)
	s.Cycle(t)
	t.Run("still in the private channel", func(t *testing.T) { wantTakenWarning(t, s, []string{excl}) })

	leave(fakeslack.ChannelPrivate)
	s.Cycle(t)
	t.Run("in no allowlisted channel", func(t *testing.T) { wantTakenWarning(t, s, nil) })
}

// TestDMListWarning_RestartThatRemovesTheExclusionClearsIt: the stored
// warning survives a restart, and the first cycle after a restart whose
// config no longer leaves the bot out clears it.
func TestDMListWarning_RestartThatRemovesTheExclusionClearsIt(t *testing.T) {
	t.Parallel()
	excl := fakeslack.UserDMBotOnlyExcluded
	cfg := dmConfigNamed(t, onlyOnlyConfig)
	for _, tc := range []struct {
		name string
		opts []testkit.SlackInstanceOption
		// listed is whether the bot's DM is included after the restart.
		listed bool
	}{
		{"the bot named on dm_bots_only", []testkit.SlackInstanceOption{testkit.SlackDMBotsOnly(append(slices.Clone(cfg.only), excl)...)}, true},
		{"dm_bots_only unset", nil, true},
		{"dm_include false", []testkit.SlackInstanceOption{testkit.SlackDMInclude(false), testkit.SlackDMBotsOnly(cfg.only...)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
			s.Cycles(t, 2)
			wantTakenWarning(t, s, []string{excl})

			s.RestartWithInstance(t, tc.opts...)
			t.Run("before the first cycle", func(t *testing.T) { wantStoredWarning(t, s, []string{excl}) })
			s.Cycle(t)
			wantTakenWarning(t, s, nil)
			if got := lastListed(s, fakeslack.DMBotOnlyExcluded); got != tc.listed {
				t.Errorf("the bot's DM listed after the restart = %v; want %v", got, tc.listed)
			}
		})
	}
}

// TestDMListWarning_CycleThatDoesNotListKeepsIt: after a restart that
// removes the exclusion (so a successful listing would clear the
// warning), a cycle whose DM listing fails, or that never lists, keeps
// the stored warning and takes nothing.
func TestDMListWarning_CycleThatDoesNotListKeepsIt(t *testing.T) {
	t.Parallel()
	excl := fakeslack.UserDMBotOnlyExcluded
	cfg := dmConfigNamed(t, onlyOnlyConfig)
	for _, tc := range []struct {
		name   string
		inject func(*testing.T, *testkit.SlackHarness)
		// class is the failed cycles' instance-wide class.
		class ingest.ErrorClass
		// cycles is how many failed cycles run; recovers is whether the
		// next cycle lists again.
		cycles   int
		recovers bool
	}{
		{"users.conversations answers HTTP 500", func(t *testing.T, s *testkit.SlackHarness) {
			s.Fake.FailNext(t, fakeslack.MethodUsersConversations, 1, http.StatusInternalServerError)
		}, ingest.ClassSourceUnavailable, 1, true},
		{"credentials refused, then the wait to retry them", func(t *testing.T, s *testkit.SlackHarness) {
			s.Fake.RevokeToken(t)
		}, ingest.ClassAuth, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{Fake: testkit.SlackDMListFake(), Instance: cfg.options()})
			s.Cycles(t, 2)
			wantTakenWarning(t, s, []string{excl})

			s.RestartWithInstance(t)
			tc.inject(t, s)
			for i := range tc.cycles {
				rep := s.Cycle(t)
				if got := ingest.ClassOf(rep.InstanceError); got != tc.class {
					t.Fatalf("failed cycle %d: instance error %v (class %q); want class %q", i+1, rep.InstanceError, got, tc.class)
				}
				if rep.ListExclusionsTaken || rep.ListExcluded != nil {
					t.Errorf("failed cycle %d took list exclusions %v: %v; want none taken", i+1, rep.ListExclusionsTaken, rep.ListExcluded)
				}
				if h, _ := s.Health(t); h.State != string(tc.class) {
					t.Errorf("failed cycle %d: health state %q; want %q", i+1, h.State, tc.class)
				}
				wantStoredWarning(t, s, []string{excl})
			}
			if !tc.recovers {
				return
			}
			s.Cycle(t)
			wantTakenWarning(t, s, nil)
		})
	}
}
