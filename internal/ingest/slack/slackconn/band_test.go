package slackconn_test

// Scope: the capped-read fallback (finding half, and for the band), in-process through the
// testkit Slack harness against the fake's rescan variant, on the test
// clock. Unless a case says otherwise, D (thread_reread_window) is
// fakeslack.ShortRereadWindow, below the horizon, so the band (the part
// of the horizon older than D) holds the already-fetched thread
// MsgThreadBetween. Every test backfills in one cycle and runs the
// first steady-state pass, which the first rescan and band re-read
// follow (rescanned), then runs cycles one default cycle interval
// apart. A band request is told from the fake's request log alone
// (bandHistory, bandReplies), never from internal state:
//
//   - a late reply to MsgThreadBetween, posted just after a band
//     re-read, is lexically findable by the rescan period plus one
//     cycle after it is posted, and not on any cycle before the next
//     band re-read runs; with the rescan disabled (SlackOptions.NoRescan)
//     no band request is sent and the reply is never found;
//   - over several rescan periods the band's history is read on one
//     cycle per rescan period and on none between, bounded at now minus
//     the horizon and now minus D, never below the horizon; its replies
//     call for the thread is told apart from the rescan's call for the
//     same thread (the late reply is inside rescan_window);
//   - the recorded per-method counts equal the fake's counters, the
//     band's calls among them;
//   - an edit and a delete of already-fetched messages in the band are
//     never reflected over several rescan periods, though the band
//     fetches that thread's late reply;
//   - D equal to the horizon (the default): every history request is the
//     per-cycle read of the newest D or the rescan's window read, and no
//     band request is sent;
//   - a band thread step failed by Slack's `ratelimited` answer is
//     resumed on the next cycle, and the late reply lands;
//   - a first reply to a top-level message in the band that had none
//     when it was fetched (a variant scenario, bandFirstReplyScenario),
//     so it has no thread mark: it is lexically findable by the rescan
//     period plus one cycle after it is posted and not before the next
//     band re-read runs, and the band's replies call for that root
//     starts at the root;
//   - band history paged over several pages (a variant scenario with
//     more band parents than the fake's page size): every parent whose
//     latest_reply moved gets one replies call and its late reply, and
//     the parent whose latest_reply did not move gets none;
//   - a band history step failed by an error answer stays in the stored
//     cursor, confined to its conversation: it is resumed with the same
//     bounds on the next cycle and across a restart, and the late reply
//     lands; after a restart that raises D to the horizon it is dropped
//     and no band request follows;
//   - a Reader failure on a reply continuation leaves the cursor, thread
//     mark and stored items unchanged, with no peer takeover; a restart
//     retries the complete thread on the same Reader.
//
// Bounds come from the configured rescan period, rescan window, D and
// horizon and config.DefaultConnectorCycleInterval.
//
// Not here: the per-cycle read of the newest D, D below the horizon on
// the per-cycle path and the horizon gap (history_threads_test.go); the
// rescan's own cases (rescan_test.go); D and the horizon in status
// (test/acceptance/cross_surface_status_test.go).

import (
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// bandLateReply is the late reply the tests post to MsgThreadBetween.
const bandLateReply fakeslack.MessageKey = "public-thread-between-posted-reply"

// bandRescanned is rescanned with D set to fakeslack.ShortRereadWindow,
// after checking that D is below the horizon and MsgThreadBetween and
// its reply lie between them.
func bandRescanned(t *testing.T, o testkit.SlackOptions) *testkit.SlackHarness {
	t.Helper()
	o.Instance = append(o.Instance, testkit.SlackThreadRereadWindow(fakeslack.ShortRereadWindow))
	s := rescanned(t, o).Slack
	cfg := s.Config.Slack
	if cfg.ThreadRereadWindow != fakeslack.ShortRereadWindow || cfg.ThreadRereadWindow >= cfg.ThreadHorizon {
		t.Fatalf("premise: D %v, horizon %v; want D %v, below the horizon", cfg.ThreadRereadWindow, cfg.ThreadHorizon, fakeslack.ShortRereadWindow)
	}
	for _, k := range []fakeslack.MessageKey{fakeslack.MsgThreadBetween, fakeslack.MsgThreadBetweenReply} {
		if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, k))); age <= cfg.ThreadRereadWindow || age >= cfg.ThreadHorizon {
			t.Fatalf("premise: %s is %v old; want between D %v and the horizon %v", k, age, cfg.ThreadRereadWindow, cfg.ThreadHorizon)
		}
	}
	return s
}

// postLateReply posts bandLateReply to MsgThreadBetween now.
func postLateReply(t *testing.T, s *testkit.SlackHarness) string {
	t.Helper()
	return postReply(t, s, bandLateReply, fakeslack.MsgThreadBetween)
}

// bandHistory returns the band's history requests in reqs: a steady
// conversations.history request whose `latest` is at or before its
// arrival minus D. The per-cycle pass reads up from now minus D and the
// rescan inside rescan_window, so neither sends one.
func bandHistory(t *testing.T, s *testkit.SlackHarness, reqs []fakeslack.Request) []fakeslack.Request {
	t.Helper()
	var out []fakeslack.Request
	for _, q := range reqs {
		if q.Method != fakeslack.MethodConversationsHistory || q.Oldest == "" || q.Oldest == "0" || q.Latest == "" {
			continue
		}
		if !tsTime(t, q.Latest).After(q.At.Add(-s.Config.Slack.ThreadRereadWindow)) {
			out = append(out, q)
		}
	}
	return out
}

// rescanOldest is the `oldest` of every request of a rescan begun at
// at: the start of rescan_window rounded up to a whole second, less a
// microsecond.
func rescanOldest(s *testkit.SlackHarness, at time.Time) string {
	from := at.Add(-s.Config.Slack.RescanWindow)
	if f := from.Truncate(time.Second); f.Before(from) {
		from = f.Add(time.Second)
	}
	return slackTS(from.Add(-time.Microsecond))
}

// bandReplies returns the band's thread fetches in reqs: a first-page
// conversations.replies request for a root older than its arrival minus
// D whose `latest` is after its arrival. After the backfill, the
// per-cycle pass follows no such root, and the rescan's `latest` is
// before the rescan began.
func bandReplies(t *testing.T, s *testkit.SlackHarness, reqs []fakeslack.Request) []fakeslack.Request {
	t.Helper()
	var out []fakeslack.Request
	for _, q := range reqs {
		if q.Method != fakeslack.MethodConversationsReplies || q.Cursor != "" || !tsTime(t, q.Latest).After(q.At) {
			continue
		}
		if tsTime(t, q.TS).Before(q.At.Add(-s.Config.Slack.ThreadRereadWindow)) {
			out = append(out, q)
		}
	}
	return out
}

func TestBand_LateReplyFoundWithinTheRescanPeriodPlusOneCycle(t *testing.T) {
	t.Parallel()
	for _, mode := range rescanModes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			s := bandRescanned(t, testkit.SlackOptions{NoRescan: mode.noRescan})
			posted := s.Clock.Now()
			ts := postLateReply(t, s)
			token := fakeslack.MessageToken(bandLateReply)
			deadline := posted.Add(rescanBound(s))

			bandCycles := 0
			var reqs []fakeslack.Request
			for cycle := 1; !s.Clock.Now().Add(config.DefaultConnectorCycleInterval).After(deadline); cycle++ {
				_, got := nextCycle(t, s)
				reqs = append(reqs, got...)
				if len(bandHistory(t, s, got)) > 0 {
					bandCycles++
				}
				found := len(lexicalIDs(t, s, token)) > 0
				switch {
				case bandCycles == 0 && found:
					t.Errorf("cycle %d (%v after the post): late reply found before the band re-read ran", cycle, s.Clock.Now().Sub(posted))
				case bandCycles > 0 && !found:
					t.Errorf("cycle %d (%v after the post): late reply not found after the band re-read ran", cycle, s.Clock.Now().Sub(posted))
				}
			}
			s.DrainQueues(t)

			if mode.noRescan {
				if b := append(bandHistory(t, s, reqs), bandReplies(t, s, reqs)...); len(b) != 0 {
					t.Errorf("rescan disabled: band requests %+v; want none", b)
				}
				if _, ok := s.Items(t)[extID(fakeslack.ChannelPublic, ts)]; ok {
					t.Errorf("rescan disabled: late reply %s stored; want it never fetched", ts)
				}
				if got := lexicalIDs(t, s, token); len(got) != 0 {
					t.Errorf("rescan disabled: late reply found %v; want nothing", got)
				}
				return
			}
			if bandCycles != 1 {
				t.Fatalf("%d cycles with a band history request within the rescan period plus one cycle; want one", bandCycles)
			}
			wantFoundOnce(t, s, fakeslack.ChannelPublic, bandLateReply)
		})
	}
}

func TestBand_ReadOncePerRescanPeriodWithinTheHorizon(t *testing.T) {
	t.Parallel()
	s := bandRescanned(t, testkit.SlackOptions{})
	cfg := s.Config.Slack
	root := s.Fake.MustTS(t, fakeslack.MsgThreadBetween)
	mark := s.Fake.MustTS(t, fakeslack.MsgThreadBetweenReply)
	postLateReply(t, s)

	// Three rescan periods plus a cycle each, cycle by cycle.
	type cycleReqs struct {
		at   time.Time
		reqs []fakeslack.Request
	}
	var cycles []cycleReqs
	start := s.Clock.Now()
	for !s.Clock.Now().Add(config.DefaultConnectorCycleInterval).After(start.Add(3 * rescanBound(s))) {
		_, reqs := nextCycle(t, s)
		cycles = append(cycles, cycleReqs{s.Clock.Now(), reqs})
	}

	for _, ch := range allowlisted {
		var bandAt []time.Time
		for _, c := range cycles {
			hist := requestsOf(bandHistory(t, s, c.reqs), fakeslack.MethodConversationsHistory, ch)
			if len(hist) == 0 {
				continue
			}
			bandAt = append(bandAt, c.at)
			for i, q := range hist {
				// Within the horizon: from now minus the horizon, never below.
				if want := slackTS(q.At.Add(-cfg.ThreadHorizon)); q.Oldest != want {
					t.Errorf("%s at %v: band history oldest %s; want now minus the horizon, %s", ch, c.at, q.Oldest, want)
				}
				if want := slackTS(q.At.Add(-cfg.ThreadRereadWindow)); i == 0 && q.Latest != want {
					t.Errorf("%s at %v: first band history page latest %s; want now minus D, %s", ch, c.at, q.Latest, want)
				}
			}
		}
		if len(bandAt) < 3 {
			t.Fatalf("%s: band read on %d cycles over three rescan periods plus a cycle each; want three", ch, len(bandAt))
		}
		// Once per rescan period: the first within a period plus a cycle
		// of the last, the next no sooner than a period after it and on
		// the first cycle then, and none in between.
		if gap := bandAt[0].Sub(start); gap > rescanBound(s) {
			t.Errorf("%s: first band read %v after the one before; want within %v", ch, gap, rescanBound(s))
		}
		for i := 1; i < len(bandAt); i++ {
			if gap := bandAt[i].Sub(bandAt[i-1]); gap < cfg.RescanPeriod || gap >= rescanBound(s) {
				t.Errorf("%s: band reads %v apart; want at least the rescan period %v and less than %v", ch, gap, cfg.RescanPeriod, rescanBound(s))
			}
		}
	}

	// The band's replies call for MsgThreadBetween: once, on the first
	// band cycle, from the mark (its backfilled reply) up past now; the
	// rescan's calls for the same thread start at the window and end
	// before now.
	var band, rescan []fakeslack.Request
	for _, c := range cycles {
		for _, q := range bandReplies(t, s, c.reqs) {
			if q.TS == root {
				band = append(band, q)
			}
		}
		for _, q := range requestsOf(c.reqs, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic) {
			if q.TS == root && q.Oldest == rescanOldest(s, q.At) {
				rescan = append(rescan, q)
			}
		}
	}
	if len(band) != 1 {
		t.Fatalf("band replies calls for %s: %+v; want one, for the late reply", root, band)
	}
	if q := band[0]; q.Oldest != mark || !tsTime(t, q.Latest).After(q.At) {
		t.Errorf("band replies call oldest %s, latest %s at %v; want from the mark %s to past now", q.Oldest, q.Latest, q.At, mark)
	}
	if len(rescan) == 0 {
		t.Fatalf("premise: no rescan replies call for %s once its late reply was fetched", root)
	}
	for _, q := range rescan {
		if q.Oldest == band[0].Oldest || tsTime(t, q.Latest).After(q.At) {
			t.Errorf("rescan replies call oldest %s, latest %s at %v; not told apart from the band's", q.Oldest, q.Latest, q.At)
		}
	}
}

func TestBand_CallsInTheRecordedCounts(t *testing.T) {
	t.Parallel()
	s := bandRescanned(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders()})
	postLateReply(t, s)
	n := len(s.Fake.Requests())
	runFor(t, s, rescanBound(s))

	if first := s.Fake.Requests()[0].At; first.Before(core.RequestWindowStart(s.Clock.Now())) {
		t.Fatalf("premise: the first request (%v) left the window by %v", first, s.Clock.Now())
	}
	reqs := s.Fake.Requests()[n:]
	if len(bandHistory(t, s, reqs)) == 0 || len(bandReplies(t, s, reqs)) == 0 {
		t.Fatalf("premise: band history calls %d, band replies calls %d; want both", len(bandHistory(t, s, reqs)), len(bandReplies(t, s, reqs)))
	}
	totals := map[string]int{}
	for id, f := range wantReaderFigures(t, s, nil) {
		totals[id.method] += f.Last60Minutes
	}
	for _, method := range fakeslack.Methods {
		if got, want := totals[method], s.Fake.Count(method); got != want {
			t.Errorf("%s: %d recorded across Readers; the fake's counter is %d", method, got, want)
		}
	}
}

func TestBand_EditsAndDeletesNeverReflected(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name         string
		edit, delete fakeslack.MessageKey
	}{
		{"edit the parent, delete its reply", fakeslack.MsgThreadBetween, fakeslack.MsgThreadBetweenReply},
		{"edit the reply, delete its parent", fakeslack.MsgThreadBetweenReply, fakeslack.MsgThreadBetween},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := bandRescanned(t, testkit.SlackOptions{})
			before := fetchedCounts(t, s)
			before[fakeslack.ChannelPublic]++ // the late reply, fetched by the band
			postLateReply(t, s)
			text := editTo(t, s, tc.edit)
			s.Fake.DeleteMessage(t, tc.delete)
			const periods = 3
			reqs := len(s.Fake.Requests())
			runFor(t, s, periods*rescanBound(s))

			if n := len(bandHistory(t, s, s.Fake.Requests()[reqs:])); n < periods {
				t.Fatalf("premise: %d band history calls over %d rescan periods; want at least one each", n, periods)
			}
			wantFoundOnce(t, s, fakeslack.ChannelPublic, bandLateReply)
			wantEdited(t, s, fakeslack.ChannelPublic, tc.edit, text, false)
			wantDeleted(t, s, fakeslack.ChannelPublic, tc.delete, false)
			wantFetchedDroppedBy(t, s, before, nil)
		})
	}
}

func TestBand_NoBandRequestWhenDIsTheHorizon(t *testing.T) {
	t.Parallel()
	s := rescanned(t, testkit.SlackOptions{}).Slack
	cfg := s.Config.Slack
	if cfg.ThreadRereadWindow != cfg.ThreadHorizon || cfg.ThreadHorizon != config.DefaultSlackThreadHorizon {
		t.Fatalf("premise: D %v, horizon %v; want both the default %v", cfg.ThreadRereadWindow, cfg.ThreadHorizon, config.DefaultSlackThreadHorizon)
	}
	n := len(s.Fake.Requests())
	runFor(t, s, 3*rescanBound(s))
	reqs := s.Fake.Requests()[n:]

	if b := append(bandHistory(t, s, reqs), bandReplies(t, s, reqs)...); len(b) != 0 {
		t.Errorf("band requests with D equal to the horizon: %+v; want none", b)
	}
	for _, ch := range allowlisted {
		pass, rescan := 0, 0
		for _, q := range requestsOf(reqs, fakeslack.MethodConversationsHistory, ch) {
			switch {
			case q.Oldest == slackTS(q.At.Add(-cfg.ThreadRereadWindow)) && tsTime(t, q.Latest).After(q.At.Add(-cfg.ThreadRereadWindow)):
				pass++
			case q.Oldest == rescanOldest(s, q.At) && tsTime(t, q.Latest).Before(q.At):
				rescan++
			default:
				t.Errorf("%s: history request oldest %s, latest %s at %v is neither the per-cycle read of the newest D nor the rescan's", ch, q.Oldest, q.Latest, q.At)
			}
		}
		if pass == 0 || rescan < 3 {
			t.Errorf("premise: %s: %d per-cycle and %d rescan history requests; want some and at least three", ch, pass, rescan)
		}
	}
}

func TestBand_RateLimitedStepResumesOnTheNextCycle(t *testing.T) {
	t.Parallel()
	s := bandRescanned(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders()})
	chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPublic, "")
	root := s.Fake.MustTS(t, fakeslack.MsgThreadBetween)
	postLateReply(t, s)

	// Every cycle up to the one the band is due in, then that one with
	// Slack's rate-limit answer on the channel's conversations.replies:
	// the band reads its history, then stops at the late reply's thread.
	period := s.Config.Slack.RescanPeriod
	for elapsed := time.Duration(0); elapsed+config.DefaultConnectorCycleInterval < period; elapsed += config.DefaultConnectorCycleInterval {
		nextCycle(t, s)
	}
	s.Fake.SetTokenFault(t, chosen, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited})
	s.Clock.Advance(config.DefaultConnectorCycleInterval)
	n := len(s.Fake.Requests())
	limited := s.Cycle(t)
	reqs := s.Fake.Requests()[n:]
	s.Fake.ClearTokenFault(t, chosen, fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic)
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
	assertHistoryNoSecrets(t, s, limited, s.RequestCounts(t))

	if err := limited.ConversationErrors[fakeslack.ChannelPublic]; err == nil || ingest.ClassOf(err) != ingest.ClassRateLimited {
		t.Fatalf("premise: the limited cycle's %s error %v; want rate_limited", fakeslack.ChannelPublic, err)
	}
	if len(requestsOf(bandHistory(t, s, reqs), fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic)) == 0 {
		t.Fatalf("premise: the limited cycle read no band history of %s", fakeslack.ChannelPublic)
	}
	if b := bandReplies(t, s, reqs); len(b) != 1 || b[0].TS != root || b[0].Error != fakeslack.ErrRateLimited {
		t.Fatalf("premise: the limited cycle's band replies calls %+v; want one for %s answered %s", b, root, fakeslack.ErrRateLimited)
	}
	if got := lexicalIDs(t, s, fakeslack.MessageToken(bandLateReply)); len(got) != 0 {
		t.Errorf("late reply found %v after the limited cycle; want nothing yet", got)
	}

	// The next cycle resumes the band at its thread step, though no new
	// re-read is due: no band history, the thread fetched, the reply found.
	_, reqs = nextCycle(t, s)
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
	if h := bandHistory(t, s, reqs); len(h) != 0 {
		t.Errorf("the resuming cycle re-read band history %+v; want the band resumed at its thread step", h)
	}
	if b := bandReplies(t, s, reqs); len(b) != 1 || b[0].TS != root || b[0].Error != "" {
		t.Errorf("the resuming cycle's band replies calls %+v; want one for %s, answered", b, root)
	}
	wantFoundOnce(t, s, fakeslack.ChannelPublic, bandLateReply)
}

func TestBand_ReaderFailureDuringPagingPreservesCursorAndMark(t *testing.T) {
	t.Parallel()
	checkReaderFailureDuringReplyPaging(t, true)
}

// bandPaged are the band parents bandPagedScenario adds to
// ChannelPublic, each age old with one reply an hour later, and the late
// reply TestBand_HistoryPagedAcrossSeveralPages posts to each. Every age
// lies between fakeslack.ShortRereadWindow and fakeslack.Horizon.
var bandPaged = []struct {
	parent, reply, late fakeslack.MessageKey
	age                 time.Duration
}{
	{"public-band-paged-a", "public-band-paged-a-reply", "public-band-paged-a-late-reply", 16 * 24 * time.Hour},
	{"public-band-paged-b", "public-band-paged-b-reply", "public-band-paged-b-late-reply", 18 * 24 * time.Hour},
	{"public-band-paged-c", "public-band-paged-c-reply", "public-band-paged-c-late-reply", 23 * 24 * time.Hour},
	{"public-band-paged-d", "public-band-paged-d-reply", "public-band-paged-d-late-reply", 26 * 24 * time.Hour},
}

// bandPagedPageSize is the fake's page size in
// TestBand_HistoryPagedAcrossSeveralPages: below the band's top-level
// message count, so its history spans several pages.
const bandPagedPageSize = 2

// bandPagedScenario is the fake's rescan variant with the bandPaged
// parents and their replies.
func bandPagedScenario() fakeslack.Scenario {
	sc := fakeslack.RescanScenario()
	msg := func(key, parent fakeslack.MessageKey, off time.Duration) fakeslack.Message {
		return fakeslack.Message{Key: key, Channel: fakeslack.ChannelPublic, Parent: parent, Offset: off,
			User: fakeslack.UserRealOnly, Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(key)}
	}
	for _, p := range bandPaged {
		sc.Messages = append(sc.Messages, msg(p.parent, "", -p.age), msg(p.reply, p.parent, -p.age+time.Hour))
	}
	return sc
}

func TestBand_HistoryPagedAcrossSeveralPages(t *testing.T) {
	t.Parallel()
	sc := bandPagedScenario()
	s := bandRescanned(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Fake: fakeslack.Options{Scenario: &sc, PageSize: bandPagedPageSize}})
	chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPublic, "")
	before := fetchedCounts(t, s)
	before[fakeslack.ChannelPublic] += int64(len(bandPaged))
	cfg := s.Config.Slack
	unmoved := s.Fake.MustTS(t, fakeslack.MsgThreadBetween)
	for _, p := range bandPaged {
		if age := s.Clock.Now().Sub(tsTime(t, s.Fake.MustTS(t, p.parent))); age <= cfg.ThreadRereadWindow+rescanBound(s) || age >= cfg.ThreadHorizon {
			t.Fatalf("premise: %s is %v old; want between D %v (plus a rescan period and a cycle) and the horizon %v",
				p.parent, age, cfg.ThreadRereadWindow, cfg.ThreadHorizon)
		}
		for _, k := range []fakeslack.MessageKey{p.parent, p.reply} {
			item(t, s, fakeslack.ChannelPublic, k) // fails unless the backfill stored it
		}
		postReply(t, s, p.late, p.parent)
	}
	n := len(s.Fake.Requests())
	runFor(t, s, rescanBound(s))
	reqs := s.Fake.Requests()[n:]
	wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
	wantFetchedDroppedBy(t, s, before, nil)
	wantReaderFigures(t, s, nil)

	// The band's history of ChannelPublic: one run, paged newest first.
	hist := requestsOf(bandHistory(t, s, reqs), fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic)
	if len(hist) == 0 {
		t.Fatalf("premise: no band history request of %s within a rescan period and a cycle", fakeslack.ChannelPublic)
	}
	at := hist[0].At
	inBand := 0
	for _, m := range sc.Messages {
		if m.Channel != fakeslack.ChannelPublic || m.Parent != "" || m.Phase != 0 {
			continue
		}
		if ts := tsTime(t, s.Fake.MustTS(t, m.Key)); ts.After(at.Add(-cfg.ThreadHorizon)) && ts.Before(at.Add(-cfg.ThreadRereadWindow)) {
			inBand++
		}
	}
	if want := (inBand + bandPagedPageSize - 1) / bandPagedPageSize; len(hist) != want || want < 3 {
		t.Fatalf("band history pages of %s: %d; want %d (%d top-level messages in the band at page size %d), at least three",
			fakeslack.ChannelPublic, len(hist), want, inBand, bandPagedPageSize)
	}
	for i, q := range hist {
		if !q.At.Equal(at) || q.Oldest != slackTS(at.Add(-cfg.ThreadHorizon)) {
			t.Errorf("band history page %d at %v oldest %s; want one run at %v, from now minus the horizon %s", i, q.At, q.Oldest, at, slackTS(at.Add(-cfg.ThreadHorizon)))
		}
		if i == 0 && q.Latest != slackTS(at.Add(-cfg.ThreadRereadWindow)) {
			t.Errorf("first band history page latest %s; want now minus D, %s", q.Latest, slackTS(at.Add(-cfg.ThreadRereadWindow)))
		}
		if i > 0 && !tsTime(t, q.Latest).Before(tsTime(t, hist[i-1].Latest)) {
			t.Errorf("band history page %d latest %s is not older than page %d's %s", i, q.Latest, i-1, hist[i-1].Latest)
		}
	}

	// One band replies call per moved parent, whichever page it was on,
	// and none for the parent whose latest_reply did not move.
	calls := map[string]int{}
	for _, q := range requestsOf(bandReplies(t, s, reqs), fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic) {
		calls[q.TS]++
	}
	for _, p := range bandPaged {
		root := s.Fake.MustTS(t, p.parent)
		if calls[root] != 1 {
			t.Errorf("band replies calls for %s (%s): %d; want one", p.parent, root, calls[root])
		}
		delete(calls, root)
		wantFoundOnce(t, s, fakeslack.ChannelPublic, p.late)
	}
	if calls[unmoved] != 0 {
		t.Errorf("band replies calls for %s, whose latest_reply did not move: %d; want none", fakeslack.MsgThreadBetween, calls[unmoved])
	}
	delete(calls, unmoved)
	if len(calls) != 0 {
		t.Errorf("band replies calls for roots no late reply was posted to: %v", calls)
	}
}

// The top-level message bandFirstReplyScenario adds to ChannelPublic,
// bandFirstReplyAge old with no reply, and the first reply
// TestBand_FirstReplyToAMessageWithNoThreadMark posts to it. The age
// lies between fakeslack.ShortRereadWindow and fakeslack.Horizon.
const (
	bandFirstReplyRoot fakeslack.MessageKey = "public-band-first-reply-root"
	bandFirstReply     fakeslack.MessageKey = "public-band-first-reply-root-first-reply"
	bandFirstReplyAge                       = 18 * 24 * time.Hour
)

// bandFirstReplyScenario is the fake's default scenario with
// bandFirstReplyRoot.
func bandFirstReplyScenario() fakeslack.Scenario {
	sc := fakeslack.DefaultScenario()
	sc.Messages = append(sc.Messages, fakeslack.Message{Key: bandFirstReplyRoot, Channel: fakeslack.ChannelPublic, Offset: -bandFirstReplyAge,
		User: fakeslack.UserRealOnly, Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(bandFirstReplyRoot)})
	return sc
}

func TestBand_FirstReplyToAMessageWithNoThreadMark(t *testing.T) {
	t.Parallel()
	sc := bandFirstReplyScenario()
	s := bandRescanned(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &sc}})
	cfg := s.Config.Slack
	root := s.Fake.MustTS(t, bandFirstReplyRoot)
	if age := s.Clock.Now().Sub(tsTime(t, root)); age <= cfg.ThreadRereadWindow+rescanBound(s) || age >= cfg.ThreadHorizon {
		t.Fatalf("premise: %s is %v old; want between D %v (plus a rescan period and a cycle) and the horizon %v",
			bandFirstReplyRoot, age, cfg.ThreadRereadWindow, cfg.ThreadHorizon)
	}
	// Backfilled with no reply, so no thread: no thread key, no mark.
	if k := threadKey(t, item(t, s, fakeslack.ChannelPublic, bandFirstReplyRoot)); k != "" {
		t.Fatalf("premise: %s has thread key %q before its first reply; want none", bandFirstReplyRoot, k)
	}

	posted := s.Clock.Now()
	reply := postReply(t, s, bandFirstReply, bandFirstReplyRoot)
	token := fakeslack.MessageToken(bandFirstReply)
	deadline := posted.Add(rescanBound(s))

	bandCycles := 0
	var reqs []fakeslack.Request
	for cycle := 1; !s.Clock.Now().Add(config.DefaultConnectorCycleInterval).After(deadline); cycle++ {
		_, got := nextCycle(t, s)
		reqs = append(reqs, got...)
		if len(requestsOf(bandHistory(t, s, got), fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic)) > 0 {
			bandCycles++
		}
		found := len(lexicalIDs(t, s, token)) > 0
		switch {
		case bandCycles == 0 && found:
			t.Errorf("cycle %d (%v after the post): first reply found before the band re-read ran", cycle, s.Clock.Now().Sub(posted))
		case bandCycles > 0 && !found:
			t.Errorf("cycle %d (%v after the post): first reply not found after the band re-read ran", cycle, s.Clock.Now().Sub(posted))
		}
	}
	s.DrainQueues(t)

	if bandCycles != 1 {
		t.Fatalf("%d cycles with a band history request of %s within the rescan period plus one cycle; want one", bandCycles, fakeslack.ChannelPublic)
	}
	wantFoundOnce(t, s, fakeslack.ChannelPublic, bandFirstReply)
	if k := threadKey(t, item(t, s, fakeslack.ChannelPublic, bandFirstReply)); k != root {
		t.Errorf("first reply %s thread key %q; want the root's ts %q", reply, k, root)
	}

	// The band's replies call for the root: one, from the root itself
	// (no mark) up past now.
	var calls []fakeslack.Request
	for _, q := range bandReplies(t, s, reqs) {
		if q.Channel == fakeslack.ChannelPublic && q.TS == root {
			calls = append(calls, q)
		}
	}
	if len(calls) != 1 {
		t.Fatalf("band replies calls for %s (%s): %+v; want one", bandFirstReplyRoot, root, calls)
	}
	if q := calls[0]; q.Oldest != root || !tsTime(t, q.Latest).After(q.At) || q.Error != "" {
		t.Errorf("band replies call oldest %s, latest %s at %v, error %q; want from the root %s to past now, answered", q.Oldest, q.Latest, q.At, q.Error, root)
	}
}

// bandFailure is TestBand_FailedHistoryStepLeftInTheCursor's one-shot
// fault: the first band history page of ChannelPublic (bounded at now
// minus the horizon and now minus D) answered `internal_error`, with
// the bounds it carried.
type bandFailure struct {
	fired          atomic.Bool
	oldest, latest atomic.Pointer[string]
}

// arm installs the fault on shim for s.
func (f *bandFailure) arm(s *testkit.SlackHarness, shim *answerShim) {
	cfg := s.Config.Slack
	shim.arm(func(method string, form url.Values, ans map[string]any) {
		now := s.Clock.Now()
		if method != fakeslack.MethodConversationsHistory || form.Get(fakeslack.ParamChannel) != fakeslack.ChannelPublic ||
			form.Get(fakeslack.ParamOldest) != slackTS(now.Add(-cfg.ThreadHorizon)) ||
			form.Get(fakeslack.ParamLatest) != slackTS(now.Add(-cfg.ThreadRereadWindow)) || !f.fired.CompareAndSwap(false, true) {
			return
		}
		oldest, latest := form.Get(fakeslack.ParamOldest), form.Get(fakeslack.ParamLatest)
		f.oldest.Store(&oldest)
		f.latest.Store(&latest)
		for k := range ans {
			delete(ans, k)
		}
		ans["ok"] = false
		ans["error"] = fakeslack.ErrInternal
	})
}

func TestBand_FailedHistoryStepLeftInTheCursor(t *testing.T) {
	t.Parallel()
	const (
		noRestart = iota
		restart
		restartDRaised
	)
	cases := []struct {
		name    string
		restart int
	}{
		{"resumed on the next cycle", noRestart},
		{"resumed after a restart", restart},
		{"dropped after a restart raising D to the horizon", restartDRaised},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			shim := &answerShim{}
			s := bandRescanned(t, testkit.SlackOptions{Readers: testkit.SlackChannelReaders(), Client: shim.client})
			chosen := wantFetchingReader(t, s, s.Fake.Requests(), fakeslack.ChannelPublic, "")
			root := s.Fake.MustTS(t, fakeslack.MsgThreadBetween)
			postLateReply(t, s)
			var fault bandFailure
			fault.arm(s, shim)

			// Cycles until the band is due and its first ChannelPublic page fails.
			var (
				failed connector.CycleReport
				reqs   []fakeslack.Request
			)
			for deadline := s.Clock.Now().Add(rescanBound(s)); !fault.fired.Load(); {
				if s.Clock.Now().Add(config.DefaultConnectorCycleInterval).After(deadline) {
					t.Fatalf("premise: no band history request of %s within a rescan period and a cycle", fakeslack.ChannelPublic)
				}
				failed, reqs = nextCycle(t, s)
			}
			shim.arm(nil)
			oldest, latest := *fault.oldest.Load(), *fault.latest.Load()
			wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
			assertHistoryNoSecrets(t, s, failed, s.RequestCounts(t))

			if err := failed.ConversationErrors[fakeslack.ChannelPublic]; err == nil || ingest.ClassOf(err) != ingest.ClassSourceUnavailable {
				t.Fatalf("premise: the failing cycle's %s error %v; want source_unavailable", fakeslack.ChannelPublic, err)
			}
			// Confined to its conversation: ChannelPrivate's band ran.
			if err := failed.ConversationErrors[fakeslack.ChannelPrivate]; err != nil {
				t.Errorf("the failing cycle's %s error %v; want none", fakeslack.ChannelPrivate, err)
			}
			if len(requestsOf(bandHistory(t, s, reqs), fakeslack.MethodConversationsHistory, fakeslack.ChannelPrivate)) == 0 {
				t.Errorf("the failing cycle read no band history of %s; want the failure confined to %s", fakeslack.ChannelPrivate, fakeslack.ChannelPublic)
			}
			if b := bandReplies(t, s, reqs); len(b) != 0 {
				t.Errorf("the failing cycle's band replies calls %+v; want none past the failed history step", b)
			}
			if got := lexicalIDs(t, s, fakeslack.MessageToken(bandLateReply)); len(got) != 0 {
				t.Errorf("late reply found %v after the failing cycle; want nothing yet", got)
			}

			switch tc.restart {
			case restart:
				s.Restart(t)
			case restartDRaised:
				// The instance as loaded, less its D option: D defaults to the horizon.
				s.RestartWithInstance(t)
				if cfg := s.Config.Slack; cfg.ThreadRereadWindow != cfg.ThreadHorizon {
					t.Fatalf("premise: after the restart D %v, horizon %v; want D raised to the horizon", cfg.ThreadRereadWindow, cfg.ThreadHorizon)
				}
			}

			if tc.restart == restartDRaised {
				// The leftover band is dropped: over three rescan periods no
				// request carries its bounds and none reads below now minus D;
				// the per-cycle pass, now reading the whole horizon, fetches
				// the late reply.
				n := len(s.Fake.Requests())
				runFor(t, s, 3*rescanBound(s))
				reqs = s.Fake.Requests()[n:]
				wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
				for _, q := range reqs {
					if q.Method == fakeslack.MethodConversationsHistory && (q.Oldest == oldest || q.Latest == latest) {
						t.Errorf("history request %+v carries the dropped band's bounds (oldest %s, latest %s)", q, oldest, latest)
					}
				}
				if b := append(bandHistory(t, s, reqs), bandReplies(t, s, reqs)...); len(b) != 0 {
					t.Errorf("band requests with D raised to the horizon: %+v; want none", b)
				}
				wantFoundOnce(t, s, fakeslack.ChannelPublic, bandLateReply)
				return
			}

			// Resumed, not begun again: the next cycle re-reads ChannelPublic's
			// band with the failed page's bounds, though the clock has moved,
			// then fetches the late reply's thread.
			_, reqs = nextCycle(t, s)
			wantFetchingReader(t, s, reqs, fakeslack.ChannelPublic, chosen)
			var resumed, fresh int
			for _, q := range requestsOf(reqs, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic) {
				switch {
				case q.Oldest == oldest && q.Latest == latest:
					resumed++
				case q.Oldest == slackTS(q.At.Add(-s.Config.Slack.ThreadHorizon)) && q.Latest == slackTS(q.At.Add(-s.Config.Slack.ThreadRereadWindow)):
					fresh++
				}
			}
			if resumed != 1 || fresh != 0 {
				t.Errorf("the resuming cycle's %s history: %d requests with the failed page's bounds (oldest %s, latest %s), %d of a band begun now; want one and none",
					fakeslack.ChannelPublic, resumed, oldest, latest, fresh)
			}
			if b := requestsOf(bandReplies(t, s, reqs), fakeslack.MethodConversationsReplies, fakeslack.ChannelPublic); len(b) != 1 || b[0].TS != root || b[0].Error != "" {
				t.Errorf("the resuming cycle's band replies calls %+v; want one for %s, answered", b, root)
			}
			s.DrainQueues(t)
			wantFoundOnce(t, s, fakeslack.ChannelPublic, bandLateReply)
		})
	}
}
