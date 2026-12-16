package slackconn_test

// Scope: request accounting per configured Reader Credential,
// in-process through the testkit Slack harness against the fake Slack
// Web API, on the test clock. The fake's per-method counters and its
// timestamped request log count every request it answers, injected 429s
// and errors included, so they are the expected figures:
//
//   - after a scripted mix (backfill with threads, steady cycles with new
//     messages and replies, a mention lookup, a 429 waited out, a full
//     poster refresh, a revoked token, its retry and recovery) the
//     recorded requests in the last 60 minutes equal the fake's counter
//     for every method it serves (a method never called is absent), and
//     each recorded busiest minute equals the largest per-minute count in
//     the fake's log;
//   - the 60-minute window rolls: once the clock passes 60 minutes after
//     a method's requests, only the requests inside the window count, and
//     a method with none left is absent;
//   - the counts are durable: equal across testkit.Restart, and a cycle
//     after the restart adds to them;
//   - never per conversation: one figure per method, summed over the
//     conversations, and in admin status the request block's entries
//     carry only testkit.RequestCountKeys and the conversation rows only
//     testkit.ConversationKeysAdmin;
//   - the trailing rescan's calls: over cycles spanning
//     two rescans of a source that does not change, the fake's log shows
//     conversations.replies calls for roots whose latest_reply never
//     advanced, which the per-cycle path alone (SlackOptions.NoRescan)
//     never makes, in both channels, and the recorded figures equal the
//     fake's counters and log for every method, one figure per method.
//   - shared conversations retain their Reader across reconstruction;
//     duplicate Readers share the auth cap and never send reading calls;
//     counts left outside a cycle are flushed on shutdown.
//
// Not here: who may see the counts on the status surfaces
// (test/acceptance/cross_surface_status_test.go); the runner's flush
// and retry rules with a scripted connector (internal/connector); the
// store's upsert, prune and schema (internal/store); the served
// equality with the fake (test/acceptance/slack_serve_test.go).

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// requestFigures are one method's figures over the accounting window.
type requestFigures struct {
	Last60Minutes int
	BusiestMinute int
}

// recordedFigures returns the configured Credential's recorded figures per
// method at the harness clock's time, rejecting any other count identity.
func recordedFigures(t *testing.T, s *testkit.SlackHarness) map[string]requestFigures {
	t.Helper()
	out := map[string]requestFigures{}
	for _, c := range s.RequestCounts(t) {
		if c.Credential != s.Config.Slack.Readers[0] {
			t.Fatal("recorded count does not name the configured token key")
		}
		if _, dup := out[c.Method]; dup {
			t.Errorf("method %s recorded twice: the counts must be one figure per method", c.Method)
		}
		out[c.Method] = requestFigures{Last60Minutes: c.Last60Minutes, BusiestMinute: c.BusiestMinute}
	}
	return out
}

// fakeFigures returns, per method, the requests the fake logged inside
// the accounting window at the harness clock's time (whole UTC minutes:
// the current one and the 59 before it) and the largest number in any
// one minute of it.
func fakeFigures(s *testkit.SlackHarness) map[string]requestFigures {
	start := core.RequestWindowStart(s.Clock.Now())
	perMinute := map[string]map[time.Time]int{}
	for _, q := range s.Fake.Requests() {
		minute := q.At.UTC().Truncate(time.Minute)
		if minute.Before(start) {
			continue
		}
		if perMinute[q.Method] == nil {
			perMinute[q.Method] = map[time.Time]int{}
		}
		perMinute[q.Method][minute]++
	}
	out := map[string]requestFigures{}
	for method, byMinute := range perMinute {
		var f requestFigures
		for _, n := range byMinute {
			f.Last60Minutes += n
			f.BusiestMinute = max(f.BusiestMinute, n)
		}
		out[method] = f
	}
	return out
}

// wantFiguresEqualTheFake asserts that the recorded figures equal the
// fake's for every method it serves, and that nothing else is recorded.
func wantFiguresEqualTheFake(t *testing.T, s *testkit.SlackHarness, what string) map[string]requestFigures {
	t.Helper()
	got, want := recordedFigures(t, s), fakeFigures(s)
	for _, m := range fakeslack.Methods {
		g, recorded := got[m]
		w, sent := want[m]
		if recorded != sent || g != w {
			t.Errorf("%s: %s recorded %+v (present %v); want the fake's %+v (present %v)", what, m, g, recorded, w, sent)
		}
	}
	for m := range got {
		if !slices.Contains(fakeslack.Methods, m) {
			t.Errorf("%s: method %q recorded, which the fake does not serve", what, m)
		}
	}
	status := s.AdminStatus(t)
	testkit.AssertNoSecrets(t, "single-Reader accounting and status", []byte(fmt.Sprintf("%+v %+v", got, status)), s.FakeToken, s.Secrets.AdminSecret)
	if t.Failed() {
		t.FailNow()
	}
	if len(status.Connectors) != 1 || len(status.Connectors[0].Credentials) != 1 || status.Connectors[0].Credentials[0].Key != s.Config.Slack.Readers[0] {
		t.Fatal("admin status must hold exactly the configured Credential")
	}
	statusCounts := map[string]requestFigures{}
	for _, rc := range status.Connectors[0].Credentials[0].RequestCounts {
		if _, duplicate := statusCounts[rc.Method]; duplicate {
			t.Fatalf("admin status repeats method %q", rc.Method)
		}
		statusCounts[rc.Method] = requestFigures{rc.Last60Minutes, rc.BusiestMinute}
	}
	if !maps.Equal(statusCounts, want) {
		t.Errorf("%s: admin status figures %v; want the fake's %v", what, statusCounts, want)
	}
	return got
}

// requestIdentity keeps method accounting separate even when Readers see the
// same conversation or authenticate as the same bot.
type requestIdentity struct{ reader, method string }
type requestMinute struct {
	requestIdentity
	at time.Time
}

func minuteFigures(now time.Time, minutes map[requestMinute]int) map[requestIdentity]requestFigures {
	out := map[requestIdentity]requestFigures{}
	for minute, n := range minutes {
		if minute.at.Before(core.RequestWindowStart(now)) {
			continue
		}
		f := out[minute.requestIdentity]
		f.Last60Minutes += n
		f.BusiestMinute = max(f.BusiestMinute, n)
		out[minute.requestIdentity] = f
	}
	return out
}

// wantReaderFigures checks durable and admin-status summaries independently
// against the fake's named requests. names maps rotated safe labels to keys.
func wantReaderFigures(t *testing.T, s *testkit.SlackHarness, names map[string]string) map[requestIdentity]requestFigures {
	t.Helper()
	minutes := map[requestMinute]int{}
	for _, q := range s.Fake.Requests() {
		key := q.TokenName
		if mapped, ok := names[key]; ok {
			key = mapped
		}
		if !slices.Contains(s.Config.Slack.Readers, key) {
			t.Fatal("fake request names an unconfigured Reader")
		}
		minutes[requestMinute{requestIdentity{key, q.Method}, q.At.UTC().Truncate(time.Minute)}]++
	}
	return wantReaderCounts(t, s, minuteFigures(s.Clock.Now(), minutes))
}

// wantReaderCounts compares persisted and status figures with an independent
// per-key oracle, including when the fake sees one token for several keys.
func wantReaderCounts(t *testing.T, s *testkit.SlackHarness, want map[requestIdentity]requestFigures) map[requestIdentity]requestFigures {
	t.Helper()
	counts, status := s.RequestCounts(t), s.AdminStatus(t)
	secrets := append(slices.Collect(maps.Values(s.ReaderTokens)), s.Secrets.AdminSecret)
	for _, key := range s.Config.Slack.Readers {
		secrets = append(secrets, s.Secrets.Token(t, key))
	}
	for _, value := range []any{counts, status, s.Reports, s.Connector.CredentialReports(), s.Fake.Requests()} {
		testkit.AssertNoSecrets(t, "Reader accounting observations", []byte(fmt.Sprintf("%+v", value)), secrets...)
		if t.Failed() {
			t.FailNow()
		}
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal("marshal Reader accounting observations")
		}
		testkit.AssertNoSecrets(t, "Reader accounting JSON", raw, secrets...)
		if t.Failed() {
			t.FailNow()
		}
	}
	got := map[requestIdentity]requestFigures{}
	for _, c := range counts {
		id := requestIdentity{c.Credential, c.Method}
		if _, dup := got[id]; dup {
			t.Fatalf("duplicate durable count for %+v", id)
		}
		got[id] = requestFigures{c.Last60Minutes, c.BusiestMinute}
	}
	if !maps.Equal(got, want) {
		t.Errorf("Reader durable counts = %v, want fake counts %v", got, want)
	}
	if len(status.Connectors) != 1 || len(status.Connectors[0].Credentials) != len(s.Config.Slack.Readers) {
		t.Fatal("admin status must include every configured Reader exactly once")
	}
	statusCounts := map[requestIdentity]requestFigures{}
	for i, credential := range status.Connectors[0].Credentials {
		if credential.Key != s.Config.Slack.Readers[i] {
			t.Fatal("admin Credentials do not follow configured Reader order")
		}
		for _, c := range credential.RequestCounts {
			id := requestIdentity{credential.Key, c.Method}
			if _, dup := statusCounts[id]; dup {
				t.Fatalf("duplicate status count for %+v", id)
			}
			statusCounts[id] = requestFigures{c.Last60Minutes, c.BusiestMinute}
		}
	}
	if !maps.Equal(statusCounts, want) {
		t.Errorf("Reader status counts = %v, want fake counts %v", statusCounts, want)
	}
	return got
}

func TestAccounting_RecordedCountsEqualTheFakesCounters(t *testing.T) {
	t.Parallel()
	const mentionsNew fakeslack.MessageKey = "public-posted-accounting-mentions-new"
	observed := map[requestMinute]int{}
	limited := map[string][]*ingest.Error{}
	readers := testkit.SlackDMRosterReaders()
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{
		Readers: readers, Fake: fakeslack.Options{Scenario: &scenario},
		Client: func(c *slackconn.ClientConfig) {
			key := c.TokenKey
			c.OnRequest = func(method string, at time.Time) {
				observed[requestMinute{requestIdentity{key, method}, at.UTC().Truncate(time.Minute)}]++
			}
			c.OnRateLimited = func(e *ingest.Error) { limited[key] = append(limited[key], e) }
		},
	})
	names := map[string]string{}
	check := func() map[requestIdentity]requestFigures {
		t.Helper()
		got := wantReaderFigures(t, s, names)
		if want := minuteFigures(s.Clock.Now(), observed); !maps.Equal(got, want) {
			t.Errorf("Reader counts = %v, want independent sent observations %v", got, want)
		}
		return got
	}
	steady := func(what string) connector.CycleReport {
		t.Helper()
		s.Clock.Advance(time.Minute)
		rep := s.Cycle(t)
		check()
		if rep.InstanceError != nil {
			t.Fatalf("%s: cycle failed: %v", what, rep.InstanceError)
		}
		return rep
	}
	steady("backfill")
	s.Fake.AdvancePhase(t)
	steady("phase 1")
	s.Fake.Post(t, fakeslack.Message{Key: mentionsNew, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay,
		Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(mentionsNew) + " " + fakeslack.Mention(fakeslack.UserDMPartner)})
	steady("mention lookup")
	// Each client's rate observer must be attached, including a peer that
	// happens not to win any shared conversation in this cycle.
	retryAfter := "1"
	for _, reader := range readers {
		s.Fake.TokenFaultNext(t, reader.Key, fakeslack.MethodUsersConversations, "", 1,
			fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
	}
	if rep := steady("rate limited"); !rep.RateLimited {
		t.Fatal("premise: cycle missed the injected rate limits")
	}
	for _, reader := range readers {
		reports := limited[reader.Key]
		testkit.AssertNoSecrets(t, "Reader rate observations", []byte(fmt.Sprint(reports)), s.ReaderTokens[reader.Key])
		if t.Failed() {
			t.FailNow()
		}
		if len(reports) != 1 || reports[0].Class != ingest.ClassRateLimited || reports[0].RetryAfter != time.Second {
			t.Errorf("Reader %s must report one rate limit with the injected retry hint", reader.Key)
		}
	}
	// The public channel's fixed rank selects the first key. A real 429
	// charges that sender once and sends the unchanged page to its peer.
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	holdSeconds := fmt.Sprint(int((3 * slackconn.RateWindow).Seconds()))
	s.Fake.TokenFaultNext(t, first, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic, 1,
		fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &holdSeconds})
	before := len(s.Fake.Requests())
	if rep := steady("history failover"); !rep.RateLimited {
		t.Fatal("history limit was not reported")
	}
	history := requestsOf(s.Fake.Requests()[before:], fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic)
	assertHistoryNoSecrets(t, s, history)
	if len(history) < 2 || history[0].TokenName != first || history[0].Status != http.StatusTooManyRequests || history[1].TokenName != peer || history[1].Status != http.StatusOK || history[0].Oldest != history[1].Oldest || history[0].Latest != history[1].Latest {
		t.Fatalf("history did not charge the refused sender and fail over the same bounds: %+v", history)
	}
	client := s.Connector.ReaderClient(first)
	until := client.HoldUntil(fakeslack.MethodConversationsHistory)
	if !until.After(s.Clock.Now()) {
		t.Fatal("premise: history hold must still be live")
	}
	counts, sends, notices, now := check(), s.Fake.Total(), len(limited[first]), s.Clock.Now()
	for range 2 {
		err := client.Call(t.Context(), fakeslack.MethodConversationsHistory, methodParams(fakeslack.MethodConversationsHistory), nil)
		if ingest.ClassOf(err) != ingest.ClassRateLimited {
			t.Fatal("held call must be refused without a send")
		}
	}
	if s.Fake.Total() != sends || len(limited[first]) != notices || !s.Clock.Now().Equal(now) || !maps.Equal(check(), counts) {
		t.Fatal("unsent held calls changed time, observers or persisted accounting")
	}
	if notices != 2 {
		t.Fatal("first Reader must report exactly its listing and history limits")
	}
	s.Clock.Advance(until.Sub(s.Clock.Now()))
	before = len(s.Fake.Requests())
	steady("explicit retry after hold")
	history = requestsOf(s.Fake.Requests()[before:], fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic)
	wantFetchingReader(t, s, history, fakeslack.ChannelPublic, first)
	if history[0].Status != http.StatusOK || history[0].At.Before(until) || len(limited[first]) != notices {
		t.Fatal("later cycle did not resume the normal Reader with one successful charged attempt")
	}
	s.Clock.Advance(s.Settings.PosterRefreshPeriod)
	steady("full poster refresh")
	// Both failed listing attempts and a later unsuccessful auth retry must
	// be flushed before any successful cycle or restart can hide lost counts.
	for _, reader := range readers {
		s.Fake.RevokeNamedToken(t, reader.Key)
	}
	for _, advance := range []time.Duration{time.Minute, ingest.AuthRetryInterval} {
		s.Clock.Advance(advance)
		rep := s.Cycle(t)
		check()
		if errClass(rep.InstanceError) != ingest.ClassAuth {
			t.Fatalf("revoked Readers: error %v, want auth", rep.InstanceError)
		}
	}
	for _, reader := range readers {
		fresh := testkit.NewSlackBotToken(t)
		name := reader.Key + "-rotated"
		s.Fake.AcceptBotToken(t, fakeslack.Token{Value: fresh.Reveal(), Name: name, TeamID: fakeslack.TeamID, UserID: reader.UserID})
		s.RotateReaderToken(t, reader.Key, fresh)
		names[name] = reader.Key
	}
	s.Clock.Advance(ingest.AuthRetryInterval)
	steady("recovered Readers")
	if first := s.Fake.Requests()[0].At; first.Before(core.RequestWindowStart(s.Clock.Now())) {
		t.Fatalf("premise: the first request left the 60-minute accounting window")
	}
	got := check()
	methodTotals := map[string]int{}
	for id, figures := range got {
		methodTotals[id.method] += figures.Last60Minutes
	}
	if !maps.Equal(methodTotals, s.Fake.Counts()) {
		t.Errorf("recorded totals = %v, want fake counters %v", methodTotals, s.Fake.Counts())
	}
	for _, method := range slackconn.Methods() {
		if methodTotals[method] == 0 {
			t.Errorf("premise: mix sent no %s", method)
		}
	}
	for _, reader := range readers {
		id := requestIdentity{reader.Key, fakeslack.MethodUsersConversations}
		if got[id].Last60Minutes <= got[id].BusiestMinute {
			t.Errorf("premise: Reader %s listing traffic was not spread across UTC minutes", reader.Key)
		}
		refusedMethods := map[string]bool{}
		for _, q := range s.Fake.Requests() {
			if q.TokenName == reader.Key && q.Error == fakeslack.ErrTokenRevoked {
				refusedMethods[q.Method] = true
			}
		}
		if !refusedMethods[fakeslack.MethodAuthTest] || !refusedMethods[fakeslack.MethodUsersConversations] {
			t.Errorf("premise: Reader %s needs refused listing and auth attempts", reader.Key)
		}
	}
}

func TestAccounting_WindowRollsAfter60Minutes(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 1, Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake()})
	first := wantReaderFigures(t, s, nil)
	for _, key := range s.Config.Slack.Readers {
		if first[requestIdentity{key, fakeslack.MethodAuthTest}].Last60Minutes != 1 {
			t.Fatalf("premise: first cycle must record one auth.test per Reader")
		}
	}
	s.Clock.Advance(20 * time.Minute)
	s.Cycle(t)
	wantReaderFigures(t, s, nil)
	s.Clock.Advance(41 * time.Minute)
	got := wantReaderFigures(t, s, nil)
	for _, key := range s.Config.Slack.Readers {
		if _, ok := got[requestIdentity{key, fakeslack.MethodAuthTest}]; ok {
			t.Errorf("Reader %s retains auth.test outside the window", key)
		}
		id := requestIdentity{key, fakeslack.MethodUsersConversations}
		if n := got[id].Last60Minutes; n == 0 || n >= s.Fake.TokenCount(key, id.method) {
			t.Errorf("Reader %s listing count %d, want only the later cycle", key, n)
		}
	}
	s.Cycle(t)
	wantReaderFigures(t, s, nil)
	s.Clock.Advance(2 * time.Hour)
	if got := wantReaderFigures(t, s, nil); len(got) != 0 {
		t.Errorf("figures two quiet hours later = %v; want none", got)
	}
}

func TestAccounting_CountsSurviveARestart(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 2, Readers: testkit.SlackDMRosterReaders(), Fake: testkit.SlackDMListFake()})
	before := wantReaderFigures(t, s, nil)
	s.Restart(t)
	if after := wantReaderFigures(t, s, nil); !maps.Equal(after, before) {
		t.Errorf("figures after the restart = %v; want unchanged %v", after, before)
	}
	s.Clock.Advance(time.Minute)
	s.Cycle(t)
	got := wantReaderFigures(t, s, nil)
	for _, key := range s.Config.Slack.Readers {
		if n := got[requestIdentity{key, fakeslack.MethodAuthTest}].Last60Minutes; n != 2 {
			t.Errorf("Reader %s auth.test count %d over two starts, want 2", key, n)
		}
	}
}

func TestAccounting_SharedConversationKeepsItsReaderAcrossReconstruction(t *testing.T) {
	t.Parallel()
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &scenario}, NoRescan: true})
	// The specified descending FNV-1a rank selects this key for the private
	// fixture channel. Pin the outcome independently of the first observed call.
	selected := testkit.SecretsTokenKey
	for _, phase := range []string{"backfill", "repeat", "rebuild", "restart with reordered keys"} {
		if phase == "rebuild" {
			s.Rebuild(t)
		} else if phase == "restart with reordered keys" {
			s.RestartWithInstance(t, testkit.SlackReaders(testkit.SecretsTokenKeyOther, testkit.SecretsTokenKey))
		}
		s.Clock.Advance(time.Minute)
		before := len(s.Fake.Requests())
		itemsBefore := s.Items(t)
		rep := s.Cycle(t)
		wantReaderFigures(t, s, nil)
		if rep.InstanceError != nil {
			t.Fatalf("%s: %v", phase, rep.InstanceError)
		}
		pages := 0
		for _, q := range s.Fake.Requests()[before:] {
			if q.Method != fakeslack.MethodConversationsHistory || q.Channel != fakeslack.ChannelPrivate {
				continue
			}
			if q.TokenName != selected {
				t.Errorf("%s: shared channel charged to %s, want stable Reader %s", phase, q.TokenName, selected)
			}
			if q.Cursor == "" {
				pages++
			}
		}
		if pages != 1 || s.StoredCount(t, fakeslack.ChannelPrivate) == 0 {
			t.Fatalf("%s: shared-channel walks %d; want one walk and stored messages", phase, pages)
		}
		if phase != "backfill" && !reflect.DeepEqual(s.Items(t), itemsBefore) {
			t.Errorf("%s changed stored items without source changes", phase)
		}
	}
	// The exclusive conversation never charges the other Reader.
	exclusive := 0
	for _, q := range s.Fake.Requests() {
		if q.Channel == fakeslack.BotChannelExclusive {
			exclusive++
			if q.TokenName != testkit.SecretsTokenKey {
				t.Errorf("exclusive conversation charged to %s", q.TokenName)
			}
		}
	}
	if exclusive == 0 || s.StoredCount(t, fakeslack.BotChannelExclusive) == 0 {
		t.Fatal("premise: the exclusive conversation must be read and stored")
	}
}

func TestAccounting_DuplicateReadersShareAuthCapacityAndFlushOnShutdown(t *testing.T) {
	t.Parallel()
	for _, alias := range []bool{false, true} {
		t.Run(fmt.Sprintf("aliased_token=%t", alias), func(t *testing.T) {
			t.Parallel()
			authTier, _ := slackconn.TierOf(slackconn.MethodAuthTest)
			n := authTier.Cap() + 1
			var shared testkit.TestSecret
			if alias {
				n = 2
				shared = testkit.NewSlackBotToken(t)
			}
			readers := make([]testkit.SlackReaderOptions, n)
			for i := range readers {
				readers[i] = testkit.SlackReaderOptions{Key: fmt.Sprintf("reader_%02d", i), AcceptedToken: shared}
			}
			observed := map[requestMinute]int{}
			s := loadSlack(t, testkit.SlackOptions{Readers: readers, NoRescan: true,
				Client: func(c *slackconn.ClientConfig) {
					key := c.TokenKey
					c.OnRequest = func(method string, at time.Time) {
						observed[requestMinute{requestIdentity{key, method}, at.UTC().Truncate(time.Minute)}]++
					}
				},
			})
			check := func() map[requestIdentity]requestFigures {
				t.Helper()
				got := wantReaderCounts(t, s, minuteFigures(s.Clock.Now(), observed))
				if !alias {
					wantReaderFigures(t, s, nil)
					return got
				}
				// Identical Authorization bytes have one fake label. Sum the
				// independently observed keys before comparing its counters.
				totals := map[string]int{}
				for minute, count := range observed {
					totals[minute.method] += count
				}
				if !maps.Equal(s.Fake.TokenCounts(readers[0].Key), totals) || !maps.Equal(s.Fake.Counts(), totals) {
					t.Fatal("aliased-token fake counters do not equal both Readers' sent attempts")
				}
				for _, q := range s.Fake.Requests() {
					if q.TokenName != readers[0].Key {
						t.Fatal("aliased token acquired a second fake identity")
					}
				}
				return got
			}
			active := 0
			if !alias {
				active = 1 // the next Reader authenticates while the first is held
				retryAfter := "1"
				s.Fake.TokenFaultNext(t, readers[0].Key, fakeslack.MethodAuthTest, "", 1,
					fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
			}
			rep := s.Cycle(t)
			figures := check()
			if rep.InstanceError != nil || rep.RateLimited != !alias {
				t.Fatal("duplicate-Reader cycle failed or reported the wrong rate-limit state")
			}
			var authTimes []time.Time
			for _, q := range s.Fake.Requests() {
				if q.Method == fakeslack.MethodAuthTest {
					authTimes = append(authTimes, q.At)
				}
			}
			maximum := testkit.MaxInRollingWindow(authTimes, slackconn.RateWindow)
			if len(authTimes) != len(readers) || maximum > authTier.Cap() || !alias && maximum != authTier.Cap() {
				t.Fatalf("combined auth attempts %d, rolling maximum %d, cap %d", len(authTimes), maximum, authTier.Cap())
			}
			for _, reader := range readers {
				want := 1
				if count := figures[requestIdentity{reader.Key, slackconn.MethodAuthTest}].Last60Minutes; count != want {
					t.Errorf("Reader %s auth attempts %d, want %d", reader.Key, count, want)
				}
			}
			reading := 0
			for minute, count := range observed {
				if minute.method == slackconn.MethodAuthTest {
					continue
				}
				if minute.reader != readers[active].Key {
					t.Fatal("duplicate Reader sent a reading request")
				}
				reading += count
			}
			if reading == 0 || s.StoredCount(t, fakeslack.ChannelPublic) == 0 {
				t.Fatal("premise: active Reader must read and store messages")
			}
			reports := s.Connector.CredentialReports()
			if len(reports) != len(readers) {
				t.Fatal("missing Reader reports")
			}
			for i, report := range reports {
				wantState := ingest.CredentialStateDuplicate
				if i == active {
					wantState = ingest.CredentialStateOK
				} else if !alias && i == 0 {
					wantState = ingest.CredentialStateRateLimited
				}
				if report.Credential != readers[i].Key || report.State != wantState || wantState == ingest.CredentialStateDuplicate && report.DuplicateOf != readers[active].Key {
					t.Fatal("Reader state does not reflect the held authentication and active peer")
				}
			}
			// Reading capacity remains local. Sent attempts outside a cycle are
			// flushed on Run's cancelled exit, without another cycle.
			method := slackconn.MethodConversationsMembers
			tier, _ := slackconn.TierOf(method)
			s.Clock.Advance(slackconn.RateWindow)
			before := len(s.Fake.Requests())
			client := s.Connector.ReaderClient(readers[active].Key)
			for range tier.Cap() + 1 {
				if err := client.Call(t.Context(), method, methodParams(method), nil); err != nil {
					t.Fatal("reading-cap request failed")
				}
			}
			var times []time.Time
			for _, q := range s.Fake.Requests()[before:] {
				times = append(times, q.At)
			}
			if len(times) != tier.Cap()+1 || testkit.MaxInRollingWindow(times, slackconn.RateWindow) != tier.Cap() || !times[tier.Cap()].Equal(times[0].Add(slackconn.RateWindow)) {
				t.Fatal("reading attempts did not retain the Reader's binding cap")
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := s.Runner.Run(ctx, time.Minute); err != nil {
				t.Fatal("cancelled runner failed")
			}
			beforeRestart := check()
			s.Restart(t)
			if got := check(); !maps.Equal(got, beforeRestart) {
				t.Fatal("shutdown counts changed on restart")
			}
		})
	}
}

func TestAccounting_NeverPerConversation(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 1, Readers: testkit.SlackDMRosterReaders()[:1], Fake: testkit.SlackDMListFake()})
	got := wantFiguresEqualTheFake(t, s, "after one cycle")
	// Several conversations were read: their history requests sum into one
	// figure.
	perChannel := map[string]int{}
	for _, q := range s.Fake.Requests() {
		if q.Method == fakeslack.MethodConversationsHistory {
			perChannel[q.Channel]++
		}
	}
	total := 0
	for _, n := range perChannel {
		total += n
	}
	if len(perChannel) < 2 || got[fakeslack.MethodConversationsHistory].Last60Minutes != total {
		t.Errorf("conversations.history recorded %+v; want one figure summing the channels' %v", got[fakeslack.MethodConversationsHistory], perChannel)
	}

	raw, err := json.Marshal(s.AdminStatus(t))
	if err != nil {
		t.Fatalf("marshal admin status: %v", err)
	}
	testkit.AssertNoSecrets(t, "admin status", raw, s.FakeToken, s.Secrets.AdminSecret)
	if t.Failed() {
		t.FailNow()
	}
	var st struct {
		Connectors    []map[string]json.RawMessage `json:"connectors"`
		Conversations []map[string]json.RawMessage `json:"conversations"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatalf("decode admin status: %v", err)
	}
	if len(st.Connectors) != 1 {
		t.Fatalf("admin status has %d connectors; want one", len(st.Connectors))
	}
	entry := st.Connectors[0]
	wantConnectorKeys := testkit.ConnectorKeysWithTenant(testkit.ConnectorKeysSlackSucceededAdmin)
	if keys := slices.Sorted(maps.Keys(entry)); !slices.Equal(keys, slices.Sorted(slices.Values(wantConnectorKeys))) {
		t.Errorf("connector keys %v; want %v (no instance-level request_counts)", keys, wantConnectorKeys)
	}
	var credentials []map[string]json.RawMessage
	if err := json.Unmarshal(entry[testkit.ConnectorFieldCredentials], &credentials); err != nil || len(credentials) != 1 {
		t.Fatalf("admin status needs one Credential: count %d, err %v", len(credentials), err)
	}
	credential := credentials[0]
	if keys := slices.Sorted(maps.Keys(credential)); !slices.Equal(keys, slices.Sorted(slices.Values(testkit.CredentialKeysWithPoster))) {
		t.Errorf("Credential keys %v; want %v", keys, testkit.CredentialKeysWithPoster)
	}
	var key string
	if err := json.Unmarshal(credential[testkit.CredentialFieldKey], &key); err != nil || key != s.Config.Slack.Readers[0] {
		t.Fatal("admin status Credential does not name the configured token key")
	}
	var counts []map[string]json.RawMessage
	if err := json.Unmarshal(credential[testkit.CredentialFieldRequestCounts], &counts); err != nil || len(counts) != len(got) {
		t.Fatalf("admin Credential request counts: count %d, want %d (err %v)", len(counts), len(got), err)
	}
	for i, e := range counts {
		if keys := slices.Sorted(maps.Keys(e)); !slices.Equal(keys, slices.Sorted(slices.Values(testkit.RequestCountKeys))) {
			t.Errorf("request count %d keys %v; want %v", i, keys, testkit.RequestCountKeys)
		}
	}
	if len(st.Conversations) != len(perChannel) {
		t.Fatalf("admin status rows %d; want %d", len(st.Conversations), len(perChannel))
	}
	for i, row := range st.Conversations {
		if keys := slices.Sorted(maps.Keys(row)); !slices.Equal(keys, slices.Sorted(slices.Values(testkit.ConversationKeysAdmin))) {
			t.Errorf("row %d keys %v; want %v (no request count per conversation)", i, keys, testkit.ConversationKeysAdmin)
		}
	}
}

func TestAccounting_RescanCallsAreCounted(t *testing.T) {
	t.Parallel()
	// The same cycles with and without the rescan: after the backfill the
	// source does not change, so no root's latest_reply advances and every
	// later conversations.replies call is the rescan's.
	repliesAfterBackfill := func(t *testing.T, noRescan bool) (*testkit.SlackHarness, []fakeslack.Request) {
		t.Helper()
		scenario := fakeslack.BotScenario()
		s := loadSlack(t, testkit.SlackOptions{Cycles: 1, NoRescan: noRescan, Readers: testkit.SlackDMRosterReaders()[:1], Fake: fakeslack.Options{Scenario: &scenario}})
		n := len(s.Fake.Requests())
		// The first steady pass and its rescan, then a rescan period plus
		// one cycle: a second rescan.
		nextCycle(t, s)
		runFor(t, s, rescanBound(s))
		var out []fakeslack.Request
		for _, q := range s.Fake.Requests()[n:] {
			if q.Method == fakeslack.MethodConversationsReplies {
				out = append(out, q)
			}
		}
		return s, out
	}
	if _, perCycle := repliesAfterBackfill(t, true); len(perCycle) != 0 {
		t.Fatalf("premise: the per-cycle path alone sent %d conversations.replies calls after the backfill; want none", len(perCycle))
	}
	s, rescan := repliesAfterBackfill(t, false)
	if first := s.Fake.Requests()[0].At; first.Before(core.RequestWindowStart(s.Clock.Now())) {
		t.Fatalf("premise: the first request (%v) left the window by %v", first, s.Clock.Now())
	}

	// Rescan calls for roots in both channels, at least two rounds of
	// them (one per rescan), each on a minute of its own.
	perChannel := map[string]int{}
	minutes := map[time.Time]bool{}
	for _, q := range rescan {
		perChannel[q.Channel]++
		minutes[q.At.UTC().Truncate(time.Minute)] = true
	}
	for _, ch := range allowlisted {
		if perChannel[ch] == 0 {
			t.Errorf("the rescan sent no conversations.replies call for %s's threads; calls per channel %v", ch, perChannel)
		}
	}
	if len(minutes) < 2 {
		t.Errorf("rescan conversations.replies calls in %d minute(s); want one rescan's calls in each of at least two", len(minutes))
	}

	// The recorded figures include them: equal to the fake's counters and
	// log for every method, and one figure per method, summed over the
	// conversations.
	got := wantFiguresEqualTheFake(t, s, "after two rescans")
	for m, f := range got {
		if n := s.Fake.Count(m); f.Last60Minutes != n {
			t.Errorf("%s: %d recorded; the fake's counter is %d", m, f.Last60Minutes, n)
		}
	}
	if r := got[fakeslack.MethodConversationsReplies]; r.Last60Minutes < len(rescan) {
		t.Errorf("conversations.replies recorded %+v; want at least the rescan's %d calls", r, len(rescan))
	}
}
