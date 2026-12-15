package slackconn_test

// Scope: request accounting per configured token-key Credential,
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
//
// Not here: who may see the counts on the status surfaces
// (test/acceptance/cross_surface_status_test.go); the runner's flush
// and retry rules with a scripted connector (internal/connector); the
// store's upsert, prune and schema (internal/store); the served
// equality with the fake (test/acceptance/slack_serve_test.go).

import (
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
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
		if c.Credential != s.Config.Slack.TokenKey {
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
	if len(status.Connectors) != 1 || len(status.Connectors[0].Credentials) != 1 || status.Connectors[0].Credentials[0].Key != s.Config.Slack.TokenKey {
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

func TestAccounting_RecordedCountsEqualTheFakesCounters(t *testing.T) {
	t.Parallel()
	const mentionsNew fakeslack.MessageKey = "public-posted-accounting-mentions-new"
	s := loadSlack(t, testkit.SlackOptions{TokenKey: testkit.SecretsTokenKeyOther})
	steady := func(what string) connector.CycleReport {
		t.Helper()
		s.Clock.Advance(time.Minute)
		rep := s.Cycle(t)
		if rep.InstanceError != nil {
			t.Fatalf("%s: cycle failed: %v", what, rep.InstanceError)
		}
		return rep
	}

	// Backfill with threads, membership and the first full poster
	// refresh; then new messages and replies.
	if rep := s.Cycle(t); rep.InstanceError != nil {
		t.Fatalf("first cycle failed: %v", rep.InstanceError)
	}
	s.Fake.AdvancePhase(t)
	steady("phase 1")
	// A user first seen in a mention is looked up at ingest.
	s.Fake.Post(t, fakeslack.Message{Key: mentionsNew, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay,
		Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(mentionsNew) + " " + fakeslack.Mention(fakeslack.UserDMPartner)})
	steady("mention lookup")
	// A 429 waited out within the cycle: both the 429 and the retry
	// count.
	s.Fake.RateLimitNext(t, fakeslack.MethodConversationsHistory, 1, 30)
	if rep := steady("rate limited"); !rep.RateLimited {
		t.Errorf("premise: the cycle met no rate limit")
	}
	// A full poster refresh: users.info for every known poster.
	s.Clock.Advance(s.Settings.PosterRefreshPeriod)
	steady("full poster refresh")
	// A revoked token: the refused request counts; then nothing is sent
	// until the retry, whose auth.test counts, and the recovery cycle.
	s.Fake.RevokeToken(t)
	s.Clock.Advance(time.Minute)
	if rep := s.Cycle(t); errClass(rep.InstanceError) != ingest.ClassAuth {
		t.Fatalf("premise: cycle after the revocation: %v; want auth", rep.InstanceError)
	}
	fresh := testkit.NewSlackUserToken(t)
	s.Fake.AcceptToken(t, fresh.Reveal())
	s.RotateToken(t, fresh)
	s.Clock.Advance(connector.AuthRetryInterval)
	if rep := s.Cycle(t); rep.InstanceError != nil || !rep.AuthRetried {
		t.Fatalf("premise: retry cycle: error %v, retried %v; want a successful retry", rep.InstanceError, rep.AuthRetried)
	}

	if first := s.Fake.Requests()[0].At; first.Before(core.RequestWindowStart(s.Clock.Now())) {
		t.Fatalf("premise: the first request (%v) left the window by %v; the mix must fit in 60 minutes", first, s.Clock.Now())
	}
	var limited, refused bool
	for _, q := range s.Fake.Requests() {
		limited = limited || q.Status == http.StatusTooManyRequests
		refused = refused || q.Error == fakeslack.ErrTokenRevoked
	}
	if !limited || !refused {
		t.Fatalf("premise: the fake answered a 429 %v and a revoked token %v; want both counted in the mix", limited, refused)
	}
	got := wantFiguresEqualTheFake(t, s, "after the mix")
	if h := got[fakeslack.MethodConversationsHistory]; h.BusiestMinute >= h.Last60Minutes {
		t.Errorf("premise: conversations.history %+v; want requests spread over several minutes", h)
	}
	for _, m := range []string{fakeslack.MethodAuthTest, fakeslack.MethodConversationsHistory, fakeslack.MethodConversationsReplies,
		fakeslack.MethodConversationsMembers, fakeslack.MethodConversationsInfo, fakeslack.MethodUsersInfo, fakeslack.MethodBotsInfo} {
		if got[m].Last60Minutes == 0 {
			t.Errorf("premise: the mix sent no %s; recorded %v", m, got)
		}
	}
	// The figures equal the fake's own counters, which count every
	// request whatever it answered.
	for m, f := range got {
		if n := s.Fake.Count(m); f.Last60Minutes != n {
			t.Errorf("%s: %d recorded; the fake's counter is %d", m, f.Last60Minutes, n)
		}
	}
}

func TestAccounting_WindowRollsAfter60Minutes(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 1})
	first := recordedFigures(t, s)
	if first[fakeslack.MethodAuthTest].Last60Minutes != 1 {
		t.Fatalf("premise: first cycle recorded %v; want one auth.test", first)
	}

	// A steady cycle 20 minutes in: no auth.test, no full poster
	// refresh, but history again.
	s.Clock.Advance(20 * time.Minute)
	s.Cycle(t)
	wantFiguresEqualTheFake(t, s, "20 minutes in")

	// 61 minutes after the first cycle: its minute has left the window.
	s.Clock.Advance(41 * time.Minute)
	got := wantFiguresEqualTheFake(t, s, "61 minutes in")
	if _, ok := got[fakeslack.MethodAuthTest]; ok {
		t.Errorf("auth.test, sent only in the first cycle 61 minutes ago, is still recorded: %v", got)
	}
	if h, all := got[fakeslack.MethodConversationsHistory], s.Fake.Count(fakeslack.MethodConversationsHistory); h.Last60Minutes == 0 || h.Last60Minutes >= all {
		t.Errorf("conversations.history %+v 61 minutes in, of %d sent; want only the second cycle's requests", h, all)
	}
	// A cycle now prunes the old minutes and adds its own.
	s.Cycle(t)
	wantFiguresEqualTheFake(t, s, "a cycle 61 minutes in")

	// Two hours with no traffic: nothing is left.
	s.Clock.Advance(2 * time.Hour)
	if got := recordedFigures(t, s); len(got) != 0 {
		t.Errorf("figures two quiet hours later = %v; want none", got)
	}
}

func TestAccounting_CountsSurviveARestart(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 2})
	before := wantFiguresEqualTheFake(t, s, "before the restart")
	s.Restart(t)
	if after := recordedFigures(t, s); !maps.Equal(after, before) {
		t.Errorf("figures after the restart = %v; want unchanged %v", after, before)
	}
	// The restarted connector authenticates again: its auth.test adds to
	// the stored count.
	s.Clock.Advance(time.Minute)
	s.Cycle(t)
	got := wantFiguresEqualTheFake(t, s, "a cycle after the restart")
	if got[fakeslack.MethodAuthTest].Last60Minutes != 2 {
		t.Errorf("auth.test recorded %d times over two starts; want 2", got[fakeslack.MethodAuthTest].Last60Minutes)
	}
}

func TestAccounting_NeverPerConversation(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 1})
	got := wantFiguresEqualTheFake(t, s, "after one cycle")
	// Both channels were read: their history requests sum into one
	// figure.
	perChannel := map[string]int{}
	for _, q := range s.Fake.Requests() {
		if q.Method == fakeslack.MethodConversationsHistory {
			perChannel[q.Channel]++
		}
	}
	if len(perChannel) != len(allowlisted) || got[fakeslack.MethodConversationsHistory].Last60Minutes != perChannel[fakeslack.ChannelPublic]+perChannel[fakeslack.ChannelPrivate] {
		t.Errorf("conversations.history recorded %+v; want one figure summing the channels' %v", got[fakeslack.MethodConversationsHistory], perChannel)
	}

	raw, err := json.Marshal(s.AdminStatus(t))
	if err != nil {
		t.Fatalf("marshal admin status: %v", err)
	}
	testkit.AssertNoSecrets(t, "admin status", raw, s.FakeToken, s.Secrets.AdminSecret)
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
	if keys := slices.Sorted(maps.Keys(entry)); !slices.Equal(keys, slices.Sorted(slices.Values(testkit.ConnectorKeysSlackSucceededAdmin))) {
		t.Errorf("connector keys %v; want %v (no instance-level request_counts)", keys, testkit.ConnectorKeysSlackSucceededAdmin)
	}
	var credentials []map[string]json.RawMessage
	if err := json.Unmarshal(entry[testkit.ConnectorFieldCredentials], &credentials); err != nil || len(credentials) != 1 {
		t.Fatalf("admin status needs one Credential: count %d, err %v", len(credentials), err)
	}
	credential := credentials[0]
	if keys := slices.Sorted(maps.Keys(credential)); !slices.Equal(keys, slices.Sorted(slices.Values(testkit.CredentialKeys))) {
		t.Errorf("Credential keys %v; want %v", keys, testkit.CredentialKeys)
	}
	var key string
	if err := json.Unmarshal(credential[testkit.CredentialFieldKey], &key); err != nil || key != s.Config.Slack.TokenKey {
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
	if len(st.Conversations) != len(allowlisted) {
		t.Fatalf("admin status rows %d; want %d", len(st.Conversations), len(allowlisted))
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
		s := loadSlack(t, testkit.SlackOptions{Cycles: 1, NoRescan: noRescan})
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
