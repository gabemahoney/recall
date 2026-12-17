package slackconn_test

// Scope: auth and rate-limit recovery end to end, in-process through the
// testkit Slack harness against
// the fake Slack Web API, on the test clock:
//
//   - a token the fake revokes: the instance's state becomes auth (the
//     ingest path not operational with the fixed reason naming the
//     instance and no conversation); the cycles that follow send the
//     fake nothing at all until ingest.AuthRetryInterval has passed
//     since the failure, then exactly one auth.test; a retry before the
//     secrets file changes still fails, and a retry after it is rewritten
//     with a wrong-shaped value fails before any request (the file is
//     re-read at each retry, not cached); once a new token the fake
//     accepts is written, the next retry succeeds with no restart, the
//     state leaves auth, polling resumes from the stored cursors and the
//     message posted during the outage is stored once, none duplicated;
//   - content ingested before the revocation stays lexically findable
//     throughout;
//   - the membership snapshot time stops advancing while blocked: once
//     membership_max_age (the default) has passed, the bot that is a
//     member no longer sees the conversation (caller-scoped status: zero
//     visible conversations) while admin still reads every row, and it
//     sees it again after the recovery;
//   - a 429 during the backfill: the instance immediately shows the limit
//     and the conversation step returns without waiting for its hold;
//     recovery after the deadline lets the backfill complete with
//     fetched equal to stored and no duplicate, the rate-limited flag
//     cleared by the first cycle with no limit;
//   - Slack's `ratelimited` code on an HTTP 200 for one conversation:
//     that conversation's error, and the instance shown rate limited
//     (the ingest path still operational) until a cycle meets no limit;
//   - independent Reader retries, accepted-token reuse, transient recovery,
//     auth-hold waits, all-failed latching and ordered Reader failover;
//   - three-key duplicate promotion at cycle boundaries, earlier-key
//     recovery and same-token rolling caps across ownership handoffs;
//   - full admission windows after recovery, promotion, identity change or
//     forgotten ownership, independent of shortened client creation waits.
//
// Not here: the client's own Retry-After timing and pacing
// (client_test.go); the runner's generic 5-minute cadence with a
// scripted connector (internal/connector); the wrong shapes at start
// (access_test.go); status on the surfaces
// (test/acceptance/cross_surface_status_test.go).

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// countsDelta returns the fake's per-method counts now minus before,
// keeping only the methods that moved.
func countsDelta(before, now map[string]int) map[string]int {
	out := map[string]int{}
	for m, n := range now {
		if d := n - before[m]; d != 0 {
			out[m] = d
		}
	}
	return out
}

// botView returns the accepted bot's caller block in status (its
// visible-conversation count) and the number of rows admin reads.
func botView(t *testing.T, s *testkit.SlackHarness) (botVisible, adminRows int) {
	t.Helper()
	st := s.Status(t, core.DeclareCaller(pid(t, fakeslack.UserBot)))
	if st.Caller == nil || st.Caller.State != availability.CallerAccepted || st.Caller.CallerPoster == nil {
		t.Fatalf("bot %s caller block %+v; want accepted", pid(t, fakeslack.UserBot), st.Caller)
	}
	return st.Caller.VisibleConversations, len(s.AdminStatus(t).Conversations)
}

func TestRecovery_RevokedTokenWaitsAndResumesAfterRotation(t *testing.T) {
	t.Parallel()
	const posted fakeslack.MessageKey = "public-posted-during-auth-outage"
	s := loadSlack(t, testkit.SlackOptions{Cycles: 2})
	healthy := s.Clock.Now()
	wantFoundOnce(t, s, fakeslack.ChannelPublic, fakeslack.MsgThreadRecent)
	if bot, rows := botView(t, s); bot != 1 || rows != 1 {
		t.Fatalf("premise: bot sees %d conversations, admin %d rows; want 1 each", bot, rows)
	}

	// The revocation: the first request of the next cycle is refused.
	s.Fake.RevokeNamedToken(t, testkit.SecretsTokenKey)
	s.Clock.Advance(time.Minute)
	rep := s.Cycle(t)
	if errClass(rep.InstanceError) != ingest.ClassAuth || !rep.Aborted || rep.State != string(ingest.ClassAuth) {
		t.Fatalf("cycle after the revocation: error %v, aborted %v, state %q; want an aborted auth cycle", rep.InstanceError, rep.Aborted, rep.State)
	}
	failedAt := s.Clock.Now()
	st := s.AdminStatus(t)
	if st.Ingest.State != availability.StateNotOperational || st.Ingest.Reason != testkit.ConnectorReasonAuth(s.InstanceName) {
		t.Errorf("ingest path %+v; want not operational with %q", st.Ingest, testkit.ConnectorReasonAuth(s.InstanceName))
	}
	for _, ch := range allowlisted {
		if strings.Contains(st.Ingest.Reason, ch) {
			t.Errorf("ingest reason %q names conversation %s", st.Ingest.Reason, ch)
		}
	}
	snapAt := snapshot(t, s, fakeslack.ChannelPublic).LastSuccessfulAt
	s.Fake.Post(t, fakeslack.Message{Key: posted, Channel: fakeslack.ChannelPublic, User: fakeslack.UserDisplay,
		Text: fakeslack.TokenPublic + " " + fakeslack.MessageToken(posted)})

	// Blocked: no request of any kind until the retry interval has
	// passed since the failure; indexed data stays findable; the
	// snapshot time holds still.
	counts := s.Fake.Counts()
	for s.Clock.Now().Sub(failedAt) < ingest.AuthRetryInterval-time.Minute {
		s.Clock.Advance(time.Minute)
		rep := s.Cycle(t)
		if !rep.AuthWaiting || errClass(rep.InstanceError) != ingest.ClassAuth {
			t.Errorf("cycle %v after the failure: waiting %v, error %v; want waiting on auth", s.Clock.Now().Sub(failedAt), rep.AuthWaiting, rep.InstanceError)
		}
		if d := countsDelta(counts, s.Fake.Counts()); len(d) != 0 {
			t.Errorf("cycle %v after the failure sent %v; want nothing while blocked", s.Clock.Now().Sub(failedAt), d)
		}
		wantFoundOnce(t, s, fakeslack.ChannelPublic, fakeslack.MsgThreadRecent)
	}
	if h, _ := s.Health(t); h.State != string(ingest.ClassAuth) {
		t.Errorf("health while blocked %+v; want auth", h)
	}
	if got := snapshot(t, s, fakeslack.ChannelPublic); !got.LastSuccessfulAt.Equal(snapAt) || got.LastAttemptOK {
		t.Errorf("snapshot while blocked: last success %v (was %v), last attempt ok %v; want unchanged and failing", got.LastSuccessfulAt, snapAt, got.LastAttemptOK)
	}

	// The retry interval has passed: one auth.test, still refused (the
	// file still holds the revoked token).
	s.Clock.Advance(time.Minute)
	rep = s.Cycle(t)
	if !rep.AuthRetried || errClass(rep.InstanceError) != ingest.ClassAuth {
		t.Errorf("retry with the revoked token: retried %v, error %v; want a failed retry", rep.AuthRetried, rep.InstanceError)
	}
	if d := countsDelta(counts, s.Fake.Counts()); !maps.Equal(d, map[string]int{fakeslack.MethodAuthTest: 1}) {
		t.Errorf("retry sent %v; want one auth.test", d)
	}

	// The file is re-read at the retry: a wrong-shaped value now fails
	// before any request, naming the token key.
	wrong := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenUser)
	s.RotateReaderToken(t, testkit.SecretsTokenKey, wrong)
	counts = s.Fake.Counts()
	s.Clock.Advance(ingest.AuthRetryInterval)
	rep = s.Cycle(t)
	h, _ := s.Health(t)
	testkit.AssertNoSecrets(t, "wrong-shaped retry", []byte(fmt.Sprintf("%+v %+v", h, rep)), wrong, s.ReaderTokens[testkit.SecretsTokenKey])
	if t.Failed() {
		t.FailNow()
	}
	if !rep.AuthRetried || errClass(rep.InstanceError) != ingest.ClassAuth || !strings.Contains(h.ErrorDetail, strconv.Quote(testkit.SecretsTokenKey)) {
		t.Errorf("retry with a wrong-shaped value: retried %v, error %v, health detail %q; want auth naming the token key", rep.AuthRetried, rep.InstanceError, h.ErrorDetail)
	}
	if d := countsDelta(counts, s.Fake.Counts()); len(d) != 0 {
		t.Errorf("retry with a wrong-shaped value sent %v; want nothing", d)
	}

	// A new token the fake accepts, written to the file: no retry before
	// the interval has passed since the last attempt.
	fresh := testkit.NewSlackBotToken(t)
	s.Fake.AcceptBotToken(t, fakeslack.Token{Name: "rotated", Value: fresh.Reveal(), TeamID: fakeslack.TeamID, UserID: fakeslack.UserBot})
	s.RotateReaderToken(t, testkit.SecretsTokenKey, fresh)
	lastAttempt := s.Clock.Now()
	counts = s.Fake.Counts()
	if rep := s.Cycle(t); !rep.AuthWaiting || len(countsDelta(counts, s.Fake.Counts())) != 0 {
		t.Errorf("cycle right after the rotation: waiting %v, sent %v; want waiting, nothing sent", rep.AuthWaiting, countsDelta(counts, s.Fake.Counts()))
	}

	// Past membership_max_age with no successful snapshot: the bot that
	// is a member no longer sees the conversation; admin still reads it.
	if s.Clock.Now().Sub(healthy) <= config.DefaultMembershipMaxAge {
		s.Clock.Advance(config.DefaultMembershipMaxAge - s.Clock.Now().Sub(healthy) + time.Minute)
	}
	if bot, rows := botView(t, s); bot != 0 || rows != 1 {
		t.Errorf("with stale membership: bot sees %d conversations, admin %d rows; want 0 and 1", bot, rows)
	}

	// The retry succeeds with no restart.
	if wait := ingest.AuthRetryInterval - s.Clock.Now().Sub(lastAttempt); wait > 0 {
		s.Clock.Advance(wait)
	}
	rep, reqs := cycleRequests(t, s)
	if !rep.AuthRetried || rep.InstanceError != nil || rep.State != testkit.ConnectorStateOK {
		t.Fatalf("retry with the new token: retried %v, error %v, state %q; want a successful cycle", rep.AuthRetried, rep.InstanceError, rep.State)
	}
	authTests := slices.DeleteFunc(slices.Clone(reqs), func(q fakeslack.Request) bool { return q.Method != fakeslack.MethodAuthTest })
	if len(reqs) == 0 || reqs[0].Method != fakeslack.MethodAuthTest || len(authTests) != 1 ||
		!slices.ContainsFunc(reqs, func(q fakeslack.Request) bool { return q.Method == fakeslack.MethodConversationsHistory }) {
		t.Errorf("recovery cycle: first request %v, %d auth.test; want one auth.test first, then polling", reqs[:min(len(reqs), 1)], len(authTests))
	}
	if st := s.AdminStatus(t); st.Ingest.State != availability.StateOperational {
		t.Errorf("ingest path after the recovery %+v; want operational", st.Ingest)
	}

	// Polling resumed from the stored cursors: the outage's message is
	// stored once, nothing duplicated, fetched equals stored.
	want := wantStored(t, s, fakeslack.ChannelPublic, 0)
	want[extID(fakeslack.ChannelPublic, s.Fake.MustTS(t, posted))] = fakeslack.Message{Key: posted}
	wantFetchedEqualsStored(t, s, fakeslack.ChannelPublic, want)
	wantFoundOnce(t, s, fakeslack.ChannelPublic, posted)
	if bot, _ := botView(t, s); bot != 1 {
		t.Errorf("after the recovery the bot sees %d conversations; want 1 again", bot)
	}
}

func TestRecovery_RateLimitDuringBackfill(t *testing.T) {
	t.Parallel()
	const retryAfter = 3600
	cases := []struct {
		name string
		// before is the number of backfill cycles run before the 429 is
		// armed.
		before int
		// midState is the state shown when the limit is observed: rate
		// limited when nothing outranks it; a backfill already recorded
		// outranks rate_limited, and the flag still shows the limit.
		midState string
	}{
		{"first cycle", 0, string(ingest.ClassRateLimited)},
		{"mid-backfill", 1, testkit.ConnectorStateBackfilling},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			type midRead struct {
				health core.ConnectorHealth
				entry  availability.ConnectorStatus
			}
			var (
				s   *testkit.SlackHarness
				mid []midRead
			)
			o := multiCycleOptions()
			o.Client = func(cfg *slackconn.ClientConfig) {
				// The runner is told before the routing decision returns.
				cfg.OnRateLimited = func(*ingest.Error) {
					h, _ := s.Health(t)
					st := s.AdminStatus(t)
					var e availability.ConnectorStatus
					if len(st.Connectors) == 1 {
						e = st.Connectors[0]
					}
					mid = append(mid, midRead{health: h, entry: e})
				}
			}
			s = loadSlack(t, o)
			s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
			s.Cycles(t, tc.before)
			s.Fake.RateLimitNext(t, fakeslack.MethodConversationsHistory, 1, retryAfter)
			rep := s.Cycle(t)
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{mid, rep})

			if len(mid) != 1 {
				t.Fatalf("%d rate-limit reports; want 1", len(mid))
			}
			if m := mid[0]; m.health.State != tc.midState || !m.health.RateLimited || m.entry.State != tc.midState || !m.entry.RateLimited {
				t.Errorf("at the limit: health %q flagged %v, admin status %q flagged %v; want %q flagged",
					m.health.State, m.health.RateLimited, m.entry.State, m.entry.RateLimited, tc.midState)
			}
			if rep.InstanceError != nil || !rep.RateLimited {
				t.Errorf("limited cycle: error %v, rate limited %v; want no error, rate limited", rep.InstanceError, rep.RateLimited)
			}
			var limitedAt time.Time
			for _, q := range s.Fake.Requests() {
				if q.Method != fakeslack.MethodConversationsHistory {
					continue
				}
				if q.Status == http.StatusTooManyRequests {
					limitedAt = q.At
				} else if !limitedAt.IsZero() {
					t.Error("history retried in the cycle that encountered the hold")
				}
			}
			if limitedAt.IsZero() {
				t.Fatalf("premise: no 429 in the fake's log")
			}
			deadline := s.Connector.ReaderClient(testkit.SecretsTokenKey).HoldUntil(fakeslack.MethodConversationsHistory)
			if !deadline.Equal(limitedAt.Add(retryAfter*time.Second)) || !s.Clock.Now().Before(deadline) {
				t.Fatal("conversation step waited out its hold or lost the actual deadline")
			}
			if len(rep.ConversationErrors) == 0 {
				t.Fatal("single-Reader history hold did not fail a conversation step")
			}

			s.Clock.Advance(deadline.Sub(s.Clock.Now()))
			backfillAll(t, s, 60, nil)
			h := health(t, s)
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{h})
			if h.RateLimited || h.State != testkit.ConnectorStateOK {
				t.Errorf("after the backfill: health %q flagged %v; want ok, flag cleared", h.State, h.RateLimited)
			}
			for _, ch := range allowlisted {
				wantFetchedEqualsStored(t, s, ch, wantStored(t, s, ch, 0))
			}
		})
	}
}

func TestRecovery_RatelimitedCodeForOneConversationMarksTheInstance(t *testing.T) {
	t.Parallel()
	observedLimits := 0
	s := loadSlack(t, testkit.SlackOptions{Client: func(cc *slackconn.ClientConfig) {
		cc.OnRateLimited = func(*ingest.Error) { observedLimits++ }
	}})
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
	s.Cycle(t)
	for _, ch := range allowlisted {
		if st, ok := s.IngestState(t, ch); !ok || !st.BackfillComplete {
			t.Fatalf("premise: %s state %+v (recorded %v); want the backfill complete after one cycle", ch, st, ok)
		}
	}
	retryAfter := "3600"
	s.Fake.SetTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodConversationsHistory, fakeslack.ChannelPrivate, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
	rep := s.Cycle(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep, s.Connector.CredentialReports()})
	if observedLimits != 1 {
		t.Fatal("actual ratelimited answer must notify the observer once")
	}

	var ie *ingest.Error
	if err := rep.ConversationErrors[fakeslack.ChannelPrivate]; !errors.As(err, &ie) || ie.Class != ingest.ClassRateLimited {
		t.Errorf("private channel cycle error = %v; want rate_limited", err)
	}
	if err := rep.ConversationErrors[fakeslack.ChannelPublic]; err != nil || rep.InstanceError != nil || !rep.RateLimited {
		t.Errorf("public channel error %v, instance error %v, rate limited %v; want none, none, rate limited", err, rep.InstanceError, rep.RateLimited)
	}
	if priv, _ := s.IngestState(t, fakeslack.ChannelPrivate); priv.LastErrorClass != string(ingest.ClassRateLimited) {
		t.Errorf("private channel last error %q; want rate_limited (the failure stays the conversation's)", priv.LastErrorClass)
	}
	reqs := s.Fake.Requests()
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
	for _, q := range reqs {
		if q.Status == http.StatusTooManyRequests {
			t.Fatalf("premise: a 429 in the fake's log (%+v); want the code on an HTTP 200 only", q)
		}
	}
	h := health(t, s)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{h})
	if h.State != string(ingest.ClassRateLimited) || !h.RateLimited || !h.LastSuccessfulCycleAt.Equal(rep.Started.Truncate(time.Second)) {
		t.Errorf("health %+v; want rate_limited, flagged, the cycle successful", h)
	}
	st := s.AdminStatus(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{st})
	if len(st.Connectors) != 1 || st.Connectors[0].State != string(ingest.ClassRateLimited) || !st.Connectors[0].RateLimited {
		t.Errorf("admin status connectors %+v; want one, rate_limited and flagged", st.Connectors)
	}
	if st.Ingest.State != availability.StateOperational {
		t.Errorf("ingest path %+v; want operational", st.Ingest)
	}

	deadline := s.Connector.ReaderClient(testkit.SecretsTokenKey).HoldUntil(fakeslack.MethodConversationsHistory)
	if !s.Clock.Now().Before(deadline) {
		t.Fatal("conversation hold was waited out")
	}
	s.Fake.ClearTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodConversationsHistory, fakeslack.ChannelPrivate)
	before := s.Fake.Counts()
	rep = s.Cycle(t)
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{rep, s.Connector.CredentialReports(), s.Fake.Counts()})
	// A held conversation's returned error still marks the runner's cycle.
	// It does not represent another actual API limit for the client observer.
	if !rep.RateLimited || rep.InstanceError != nil || len(rep.ConversationErrors) != len(allowlisted) || observedLimits != 1 {
		t.Fatal("next cycle must retain the hold errors without a new API-limit observation")
	}
	for _, ch := range allowlisted {
		if ingest.ClassOf(rep.ConversationErrors[ch]) != ingest.ClassRateLimited {
			t.Error("live history hold must block every conversation using that Reader method")
		}
	}
	if s.Fake.Counts()[fakeslack.MethodConversationsHistory] != before[fakeslack.MethodConversationsHistory] || s.Fake.Counts()[fakeslack.MethodConversationsMembers] <= before[fakeslack.MethodConversationsMembers] {
		t.Error("held history sent a request or prevented unheld membership progress")
	}
	wantReaderReports(t, s, []ingest.CredentialReport{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateRateLimited, NativePosterID: fakeslack.UserBot}})
	if !health(t, s).RateLimited {
		t.Error("returned rate_limited conversation errors must mark runner health")
	}
	// Start with the inherited hold, then let it expire within this cycle.
	// No API limit was met in this cycle and none remains at its end.
	startErr := s.Connector.StartCycle(t.Context())
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{startErr})
	if startErr != nil {
		t.Fatal("accepted Reader did not start a cycle with a history hold")
	}
	s.Clock.Advance(deadline.Sub(s.Clock.Now()))
	endErr := s.Connector.EndCycle(t.Context())
	endReports := s.Connector.CredentialReports()
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{endErr, endReports})
	if endErr != nil || observedLimits != 1 || !s.Connector.ReaderClient(testkit.SecretsTokenKey).HoldUntil(fakeslack.MethodConversationsHistory).IsZero() {
		t.Fatal("premise: cycle must end without a new API limit or a remaining history hold")
	}
	want := []ingest.CredentialReport{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot}}
	if !slices.Equal(endReports, want) {
		t.Fatalf("cycle-end Reader reports = %+v; want %+v after inherited hold expiry without a new limit", endReports, want)
	}
	if rep := s.Cycle(t); rep.RateLimited || len(rep.ConversationErrors) != 0 {
		t.Error("cycle after actual hold expiry did not recover")
	}
	if h := health(t, s); h.State != testkit.ConnectorStateOK || h.RateLimited {
		t.Error("next cycle must have ok health and a cleared rate-limit flag")
	}
}

func TestRecovery_ReaderRetryBoundaryWithHealthyPeer(t *testing.T) {
	t.Parallel()
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: []testkit.SlackReaderOptions{
		{Key: first, UserID: fakeslack.UserDMBotPublic, NoToken: true},
		{Key: peer, UserID: fakeslack.UserDMBotPrivate},
	}})
	attempt := s.Clock.Now()
	if rep := s.Cycle(t); rep.InstanceError != nil || rep.Aborted {
		t.Fatal("missing Reader stopped a healthy peer")
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateAuth},
		{Credential: peer, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
	})
	st := s.AdminStatus(t)
	testkit.AssertNoSecrets(t, "degraded status", []byte(fmt.Sprintf("%+v", st)), s.ReaderTokens[first], s.ReaderTokens[peer])
	if t.Failed() {
		t.FailNow()
	}
	if st.Ingest.State != availability.StateOperational || len(st.Connectors) != 1 || st.Connectors[0].State != availability.ConnectorStateDegraded {
		t.Error("healthy peer must keep ingest operational with degraded connector health")
	}
	s.RotateReaderToken(t, first, s.ReaderTokens[first])
	before := s.Fake.TokenCount(peer, fakeslack.MethodConversationsHistory)
	s.Clock.Advance(attempt.Add(ingest.AuthRetryInterval - time.Nanosecond).Sub(s.Clock.Now()))
	if rep := s.Cycle(t); rep.InstanceError != nil {
		t.Fatal("waiting Reader stopped its healthy peer")
	}
	if s.Fake.TokenCount(first, fakeslack.MethodAuthTest) != 0 || s.Fake.TokenCount(peer, fakeslack.MethodConversationsHistory) <= before {
		t.Error("retry boundary sent early auth or stopped healthy conversation progress")
	}
	if err := s.Connector.Reauthenticate(t.Context()); err != nil || s.Fake.TokenCount(first, fakeslack.MethodAuthTest) != 0 {
		t.Error("Reauthenticate must succeed with a peer and leave a not-yet-due Reader idle")
	}
	s.Clock.Advance(time.Nanosecond)
	if err := s.Connector.Reauthenticate(t.Context()); err != nil {
		t.Fatal("due Reader did not recover")
	}
	if s.Fake.TokenCount(first, fakeslack.MethodAuthTest) != 1 || s.Fake.TokenCount(peer, fakeslack.MethodAuthTest) != 1 {
		t.Error("boundary must authenticate only the due Reader once")
	}
	// Both accepted tokens remain cached even if their file entries change.
	wrong := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenUser)
	s.RotateReaderToken(t, first, wrong)
	s.RemoveReaderToken(t, peer)
	if rep := s.Cycle(t); rep.InstanceError != nil {
		t.Fatal("accepted credentials were reloaded unnecessarily")
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPublic},
		{Credential: peer, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
	}, wrong)
	if s.Fake.TokenCount(first, fakeslack.MethodAuthTest) != 1 || s.Fake.TokenCount(peer, fakeslack.MethodAuthTest) != 1 {
		t.Error("accepted tokens were authenticated again")
	}
}

func TestRecovery_TransientReaderFailureRecoversAtTheNextBoundary(t *testing.T) {
	t.Parallel()
	for _, method := range []string{fakeslack.MethodAuthTest, fakeslack.MethodUsersConversations} {
		t.Run("healthy_peer/"+method, func(t *testing.T) {
			t.Parallel()
			const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			scenario := fakeslack.BotScenario()
			s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: []testkit.SlackReaderOptions{
				{Key: first, UserID: fakeslack.UserDMBotPublic}, {Key: peer, UserID: fakeslack.UserDMBotPrivate},
			}})
			s.Fake.TokenFaultNext(t, first, method, "", 1, fakeslack.TokenFault{Status: http.StatusServiceUnavailable, Error: "service_unavailable"})
			if rep := s.Cycle(t); rep.InstanceError != nil {
				t.Fatal("transient Reader failure stopped a healthy peer")
			}
			id := ""
			if method != fakeslack.MethodAuthTest {
				id = fakeslack.UserDMBotPublic
			}
			wantReaderReports(t, s, []ingest.CredentialReport{
				{Credential: first, State: ingest.CredentialStateSourceUnavailable, NativePosterID: id},
				{Credential: peer, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
			})
			before := s.Fake.TokenCounts(first)
			if err := s.Connector.Reauthenticate(t.Context()); err != nil || !maps.Equal(before, s.Fake.TokenCounts(first)) {
				t.Error("transient Reader retried within the failed cycle")
			}
			if rep := s.Cycle(t); rep.InstanceError != nil {
				t.Fatal("next cycle did not recover")
			}
			wantAuth := 1
			if method == fakeslack.MethodAuthTest {
				wantAuth++
			}
			if s.Fake.TokenCount(first, fakeslack.MethodAuthTest) != wantAuth || s.Fake.TokenCount(peer, fakeslack.MethodAuthTest) != 1 {
				t.Error("transient recovery did not distinguish accepted and unaccepted tokens")
			}
			wantReaderReports(t, s, []ingest.CredentialReport{
				{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPublic},
				{Credential: peer, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
			})
		})
	}
	for _, tc := range []struct {
		name                 string
		readers, failedTries int
		bindingFailure       bool
	}{
		{"auth_503", 1, 1, false},
		{"tenant_binding", 1, 1, true},
		{"several_readers_repeated_503", 2, 2, false},
	} {
		t.Run("auth_blocked/"+tc.name, func(t *testing.T) {
			t.Parallel()
			readers := []testkit.SlackReaderOptions{
				{Key: testkit.SecretsTokenKey, UserID: fakeslack.UserDMBotPublic, NoToken: true},
				{Key: testkit.SecretsTokenKeyOther, UserID: fakeslack.UserDMBotPrivate, NoToken: true},
			}[:tc.readers]
			scenario := fakeslack.BotScenario()
			s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: readers})
			if rep := s.Cycle(t); ingest.ClassOf(rep.InstanceError) != ingest.ClassAuth || !rep.Aborted || rep.AuthRetried || rep.AuthWaiting || s.Fake.Total() != 0 {
				t.Fatal("premise: missing credentials must block the runner before sending any request")
			}
			want := make([]ingest.CredentialReport, len(readers))
			for i, r := range readers {
				want[i] = ingest.CredentialReport{Credential: r.Key, State: ingest.CredentialStateAuth}
				s.RotateReaderToken(t, r.Key, s.ReaderTokens[r.Key])
				if !tc.bindingFailure {
					s.Fake.TokenFaultNext(t, r.Key, fakeslack.MethodAuthTest, "", tc.failedTries, fakeslack.TokenFault{Status: http.StatusServiceUnavailable, Error: "service_unavailable"})
				}
			}
			wantReaderReports(t, s, want)
			class := ingest.ClassSourceUnavailable
			bindCalls := 0
			if tc.bindingFailure {
				class = ingest.ClassInternal
				s.Connector.UseTenantBinder(func(ctx context.Context, candidate string) (string, error) {
					bindCalls++
					if bindCalls <= tc.failedTries*len(readers) {
						return "", errors.New("injected transient binding failure")
					}
					return s.Instance().BindTenant(ctx, candidate)
				})
			}
			s.Clock.Advance(ingest.AuthRetryInterval)
			for attempt := 1; attempt <= tc.failedTries; attempt++ {
				rep := s.Cycle(t)
				if !rep.AuthRetried || !rep.AuthWaiting || !rep.Aborted || ingest.ClassOf(rep.InstanceError) != class {
					t.Fatalf("retry %d: retried=%v waiting=%v aborted=%v class=%v; want a failed transient retry", attempt, rep.AuthRetried, rep.AuthWaiting, rep.Aborted, ingest.ClassOf(rep.InstanceError))
				}
				for i, r := range readers {
					want[i].State = ingest.CredentialState(class)
					auths := attempt
					if tc.bindingFailure {
						auths = 1
					}
					if !maps.Equal(s.Fake.TokenCounts(r.Key), map[string]int{fakeslack.MethodAuthTest: auths}) {
						t.Fatalf("retry %d for %s must send exactly %d auth requests and no reads", attempt, r.Key, auths)
					}
				}
				if tc.bindingFailure && bindCalls != attempt*len(readers) {
					t.Fatalf("retry %d made %d binding calls", attempt, bindCalls)
				}
				wantReaderReports(t, s, want)
				// Neither an immediate call nor a call just before the next
				// boundary may retry or postpone the scheduled retry. Repeat
				// these checks after each failure to require a fresh interval.
				before, bindings := s.Fake.Counts(), bindCalls
				deadline := rep.Started.Add(ingest.AuthRetryInterval)
				for _, at := range []time.Time{s.Clock.Now(), deadline.Add(-time.Nanosecond)} {
					s.Clock.Advance(at.Sub(s.Clock.Now()))
					if err := s.Connector.Reauthenticate(t.Context()); ingest.ClassOf(err) != class {
						t.Fatal("early Reauthenticate did not preserve the failed state")
					}
					waiting := s.Cycle(t)
					if waiting.AuthRetried || !waiting.AuthWaiting || !waiting.Aborted || ingest.ClassOf(waiting.InstanceError) != class || bindCalls != bindings || !maps.Equal(before, s.Fake.Counts()) {
						t.Fatal("early retry changed requests, binding or the runner auth wait")
					}
				}
				wantReaderReports(t, s, want)
				s.Clock.Advance(time.Nanosecond)
			}
			// Only the runner drives recovery; no rebuild or manual StartCycle
			// can release the auth wait and hide the original deadlock.
			rep := s.Cycle(t)
			if !rep.AuthRetried || rep.AuthWaiting || rep.Aborted || rep.InstanceError != nil {
				t.Fatalf("due recovery: retried=%v waiting=%v aborted=%v class=%v; want successful ingest", rep.AuthRetried, rep.AuthWaiting, rep.Aborted, ingest.ClassOf(rep.InstanceError))
			}
			secrets := make([]testkit.TestSecret, 0, len(readers))
			for i, r := range readers {
				want[i] = ingest.CredentialReport{Credential: r.Key, State: ingest.CredentialStateOK, NativePosterID: r.UserID}
				auths := tc.failedTries + 1
				if tc.bindingFailure {
					auths = 1
				}
				if s.Fake.TokenCount(r.Key, fakeslack.MethodAuthTest) != auths || s.Fake.TokenCount(r.Key, fakeslack.MethodUsersConversations) == 0 {
					t.Errorf("recovered %s must authenticate %d times in total and resume listing", r.Key, auths)
				}
				secrets = append(secrets, s.ReaderTokens[r.Key])
			}
			if tc.bindingFailure && bindCalls != (tc.failedTries+1)*len(readers) {
				t.Error("binding recovery did not retry each unfinished binding exactly once")
			}
			wantReaderReports(t, s, want)
			st := s.AdminStatus(t)
			testkit.AssertNoSecrets(t, "recovered status", []byte(fmt.Sprintf("%+v", st)), secrets...)
			if t.Failed() {
				t.FailNow()
			}
			if st.Ingest.State != availability.StateOperational || s.StoredCount(t, fakeslack.ChannelPublic) == 0 || len(s.Lexical(t, fakeslack.TokenPublic, 10)) == 0 {
				t.Error("recovery did not restore operational ingest and queryable stored messages")
			}
		})
	}
}

func TestRecovery_AllFailedClassAndDetailLatch(t *testing.T) {
	t.Parallel()
	const first, second = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	for _, tc := range []struct {
		name, firstCode, secondCode string
		class                       ingest.ErrorClass
		chosen                      string
	}{
		{"one Reader", "ekm_access_denied", "", ingest.ClassAuth, first},
		{"all credential failures", "team_access_not_granted", "invalid_auth", ingest.ClassAuth, first},
		{"transient outranks credential", "invalid_auth", "service_unavailable", ingest.ClassSourceUnavailable, second},
		{"first transient wins", "invalid_arguments", "service_unavailable", ingest.ClassInternal, first},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			readers := []testkit.SlackReaderOptions{{Key: first}}
			if tc.secondCode != "" {
				readers = append(readers, testkit.SlackReaderOptions{Key: second})
			}
			s := loadSlack(t, testkit.SlackOptions{Readers: readers})
			s.Fake.SetTokenFault(t, first, fakeslack.MethodAuthTest, "", fakeslack.TokenFault{Error: tc.firstCode})
			if tc.secondCode != "" {
				s.Fake.SetTokenFault(t, second, fakeslack.MethodAuthTest, "", fakeslack.TokenFault{Error: tc.secondCode})
			}
			err := s.Connector.StartCycle(t.Context())
			var failure *ingest.Error
			if !errors.As(err, &failure) || failure.Class != tc.class {
				t.Fatalf("all-failed class = %v; want %v", ingest.ClassOf(err), tc.class)
			}
			code := tc.firstCode
			if tc.chosen == second {
				code = tc.secondCode
			}
			wantDetail := fakeslack.MethodAuthTest + ": " + code
			if tc.class == ingest.ClassAuth {
				wantDetail = fmt.Sprintf("Slack refused the token in secrets-file key %q (%s: %s)", tc.chosen, fakeslack.MethodAuthTest, code)
			}
			if failure.Detail != wantDetail {
				t.Error("all-failed detail did not come from the first qualifying Reader")
			}
			before := s.Fake.Total()
			_, listingErr := s.Connector.Conversations(t.Context())
			_, membershipErr := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
			result, fetchErr := s.Connector.Fetch(t.Context(), fakeslack.ChannelPublic, "")
			endErr := s.Connector.EndCycle(t.Context())
			for _, later := range []error{listingErr, membershipErr, fetchErr, endErr} {
				if later != err {
					t.Error("later cycle method did not return the latched failure")
				}
			}
			if !reflect.DeepEqual(result, ingest.FetchResult{}) || s.Fake.Total() != before || before != len(readers) {
				t.Error("all-failed cycle sent later requests or advanced fetch state")
			}
		})
	}
}

func TestRecovery_ThreeKeyDuplicatePromotionAndEarlierRecovery(t *testing.T) {
	t.Parallel()
	const first, second, third = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther, "reader_third"
	s := loadSlack(t, testkit.SlackOptions{Readers: []testkit.SlackReaderOptions{{Key: first}, {Key: second}, {Key: third}}})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal(err)
	}
	authenticatedAt := s.Clock.Now()
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot},
		{Credential: second, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
		{Credential: third, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
	})
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{second, third} {
		if !maps.Equal(s.Fake.TokenCounts(key), map[string]int{fakeslack.MethodAuthTest: 1}) {
			t.Error("duplicate sent a non-auth request")
		}
	}
	for i, key := range []string{first, second} {
		s.Fake.RevokeNamedToken(t, key)
		_, err := s.Connector.Conversations(t.Context())
		if ingest.ClassOf(err) != ingest.ClassAuth {
			t.Fatal("duplicates incorrectly kept the instance usable")
		}
		before := s.Fake.Total()
		_, memberErr := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
		if memberErr != err || s.Connector.EndCycle(t.Context()) != err || s.Fake.Total() != before {
			t.Error("duplicate was promoted away from a cycle/Reauthenticate boundary")
		}
		promotedAt := s.Clock.Now()
		if i == 0 {
			err = s.Connector.Reauthenticate(t.Context())
		} else {
			err = s.Connector.StartCycle(t.Context())
		}
		if err != nil {
			t.Fatal("boundary did not promote the next accepted duplicate")
		}
		promoted := []string{second, third}[i]
		if _, err := s.Connector.Conversations(t.Context()); err != nil {
			t.Fatal(err)
		}
		reqs := s.Fake.Requests()[before:]
		if len(reqs) != 1 || reqs[0].TokenName != promoted || reqs[0].Method != fakeslack.MethodUsersConversations || !reqs[0].At.Equal(promotedAt.Add(slackconn.RateWindow)) {
			t.Errorf("promotion requests = %+v; want the promoted Reader's first listing at its full-window boundary", reqs)
		}
		want := []ingest.CredentialReport{
			{Credential: first, State: ingest.CredentialStateAuth, NativePosterID: fakeslack.UserBot},
			{Credential: second, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot},
			{Credential: third, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: second},
		}
		if i == 1 {
			want[1].State = ingest.CredentialStateAuth
			want[2].State, want[2].DuplicateOf = ingest.CredentialStateOK, ""
		}
		wantReaderReports(t, s, want)
	}
	// An earlier key recovering takes priority again. All due failures are
	// attempted, even though the first recovery already makes the instance usable.
	fresh := testkit.NewSlackBotToken(t)
	s.Fake.AcceptBotToken(t, fakeslack.Token{Name: "first_recovered", Value: fresh.Reveal(), TeamID: fakeslack.TeamID, UserID: fakeslack.UserBot})
	s.RotateReaderToken(t, first, fresh)
	s.Clock.Advance(authenticatedAt.Add(ingest.AuthRetryInterval).Sub(s.Clock.Now()))
	before := len(s.Fake.Requests())
	if err := s.Connector.Reauthenticate(t.Context()); err != nil {
		t.Fatal("earlier key did not recover")
	}
	reqs := s.Fake.Requests()[before:]
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
	if len(reqs) != 2 || reqs[0].TokenName != "first_recovered" || reqs[1].TokenName != second || reqs[0].Method != fakeslack.MethodAuthTest || reqs[1].Method != fakeslack.MethodAuthTest {
		t.Errorf("due Reader authentication order = %+v", reqs)
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot},
		{Credential: second, State: ingest.CredentialStateAuth, NativePosterID: fakeslack.UserBot},
		{Credential: third, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
	}, fresh)
	before = s.Fake.Total()
	recoveredAt := s.Clock.Now()
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal(err)
	}
	reqs = s.Fake.Requests()[before:]
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
	if len(reqs) != 1 || reqs[0].TokenName != "first_recovered" || !reqs[0].At.Equal(recoveredAt.Add(slackconn.RateWindow)) {
		t.Errorf("recovered priority requests = %+v", reqs)
	}
	if got := s.Connector.ReaderClient(first).Counts(); got[fakeslack.MethodAuthTest] != 2 || got[fakeslack.MethodUsersConversations] != 3 {
		t.Errorf("reauthentication reset request history: %v", got)
	}
}

func TestRecovery_SameTokenHandoffPreservesRollingWindow(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		failure   ingest.ErrorClass
		startWait time.Duration
	}{
		{name: "initially_missing"},
		{name: "credential_recovery", failure: ingest.ClassAuth, startWait: time.Millisecond},
		{name: "transient_recovery", failure: ingest.ClassSourceUnavailable, startWait: time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const first, second = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			const method = slackconn.MethodUsersConversations
			token := testkit.NewSlackBotToken(t)
			s := loadSlack(t, testkit.SlackOptions{Readers: []testkit.SlackReaderOptions{
				{Key: first, AcceptedToken: token, NoToken: tc.failure == ""},
				{Key: second, AcceptedToken: token},
			}, Client: func(cfg *slackconn.ClientConfig) { cfg.StartWait = tc.startWait }})
			started := s.Clock.Now()
			clients := []*slackconn.Client{s.Connector.ReaderClient(first), s.Connector.ReaderClient(second)}
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("initial startup failed")
			}
			firstListings := 0
			var hold time.Time
			if tc.failure != "" {
				// Retain an unrelated method hold while ownership moves twice.
				retryAfter := "3600"
				s.Fake.TokenFaultNext(t, first, slackconn.MethodConversationsHistory, fakeslack.ChannelPublic, 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
				if err := clients[0].Call(t.Context(), slackconn.MethodConversationsHistory, url.Values{"channel": {fakeslack.ChannelPublic}}, nil); ingest.ClassOf(err) != ingest.ClassRateLimited {
					t.Fatal("premise: method hold was not established")
				}
				hold = clients[0].HoldUntil(slackconn.MethodConversationsHistory)
				fault := fakeslack.TokenFault{Error: "invalid_auth"}
				if tc.failure == ingest.ClassSourceUnavailable {
					fault = fakeslack.TokenFault{Status: http.StatusServiceUnavailable, Error: "service_unavailable"}
				}
				s.Fake.TokenFaultNext(t, first, method, "", 1, fault)
				_, failure := s.Connector.Conversations(t.Context())
				if ingest.ClassOf(failure) != tc.failure {
					t.Fatal("premise: earlier owner did not fail")
				}
				firstListings++
				before := s.Fake.Total()
				if s.Connector.EndCycle(t.Context()) != failure || s.Fake.Total() != before {
					t.Fatal("loss of every usable Reader did not latch the failure")
				}
				// An immediate reauthentication skips the failed earlier key and
				// promotes the already accepted duplicate at this boundary.
				if err := s.Connector.Reauthenticate(t.Context()); err != nil {
					t.Fatal("later Reader was not promoted")
				}
			}
			// Let promotion/creation finish, and make credential recovery due.
			s.Clock.Advance(started.Add(ingest.AuthRetryInterval).Sub(s.Clock.Now()))
			tier, ok := slackconn.TierOf(method)
			if !ok {
				t.Fatal("missing listing tier")
			}
			for range tier.Cap() {
				if _, err := s.Connector.Conversations(t.Context()); err != nil {
					t.Fatal("later Reader listing failed")
				}
			}
			// The fake labels both aliases with the first registered name;
			// client counters independently establish which key really sent.
			if clients[0].Counts()[method] != firstListings || clients[1].Counts()[method] != tier.Cap() {
				t.Fatal("premise: later Reader did not fill its own method window")
			}
			if tc.failure == "" {
				s.RotateReaderToken(t, first, token)
			}
			s.Connector.TakeRequestCounts()
			s.Clock.Advance(time.Second)
			admittedAt := s.Clock.Now()
			run := s.Connector.StartCycle
			if tc.failure == ingest.ClassAuth {
				run = s.Connector.Reauthenticate
			}
			if err := run(t.Context()); err != nil || !s.Clock.Now().Equal(admittedAt) {
				t.Fatal("earlier Reader admission failed or waited before any read")
			}
			state := ingest.CredentialStateOK
			if !hold.IsZero() {
				state = ingest.CredentialStateRateLimited
				if !clients[0].HoldUntil(slackconn.MethodConversationsHistory).Equal(hold) {
					t.Fatal("handoff lost the earlier Reader's method hold")
				}
			}
			wantReaderReports(t, s, []ingest.CredentialReport{
				{Credential: first, State: state, NativePosterID: fakeslack.UserBot},
				{Credential: second, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
			}, token)
			for _, count := range s.Connector.TakeRequestCounts() {
				if count.Method != slackconn.MethodAuthTest {
					t.Fatal("admission counted an unsent non-auth request")
				}
			}
			deadline := admittedAt.Add(slackconn.RateWindow)
			s.Clock.Advance(deadline.Add(-time.Nanosecond).Sub(s.Clock.Now()))
			before := s.Fake.Total()
			// Rechecking the same owner must neither send nor postpone its wait.
			for _, recheck := range []func(context.Context) error{s.Connector.StartCycle, s.Connector.Reauthenticate} {
				if err := recheck(t.Context()); err != nil || s.Fake.Total() != before || !s.Clock.Now().Equal(deadline.Add(-time.Nanosecond)) {
					t.Fatal("same-owner recheck sent a request or moved the clock")
				}
			}
			if len(s.Connector.TakeRequestCounts()) != 0 {
				t.Fatal("same-owner recheck counted an unsent request")
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("earlier Reader made no progress after handoff")
			}
			reqs := s.Fake.Requests()
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
			if len(reqs) != before+1 || reqs[before].Method != method || !reqs[before].At.Equal(deadline) {
				t.Fatal("recovered Reader did not send exactly at admission plus a full window")
			}
			wantCounts := []ingest.RequestCount{{Credential: first, Method: method, Minute: deadline.UTC().Truncate(time.Minute), Count: 1}}
			if !slices.Equal(s.Connector.TakeRequestCounts(), wantCounts) {
				t.Fatal("recovered request was not counted once under its sending key and minute")
			}
			var times []time.Time
			for _, request := range reqs {
				if request.Method == method {
					if request.TokenName != first {
						t.Fatal("listing did not use the shared accepted token")
					}
					times = append(times, request.At)
				}
			}
			maximum := testkit.MaxInRollingWindow(times, slackconn.RateWindow)
			if maximum != tier.Cap() || len(times) != firstListings+tier.Cap()+1 {
				t.Fatalf("combined rolling listings = %d, total = %d; want cap %d and total %d", maximum, len(times), tier.Cap(), firstListings+tier.Cap()+1)
			}
			if clients[0] != s.Connector.ReaderClient(first) || clients[1] != s.Connector.ReaderClient(second) || clients[0].Counts()[method] != firstListings+1 || clients[1].Counts()[method] != tier.Cap() {
				t.Fatal("handoff replaced a client or reset its independent history")
			}
			if !hold.IsZero() {
				before := s.Fake.Total()
				_, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPublic, "")
				if ingest.ClassOf(err) != ingest.ClassRateLimited || s.Fake.Total() != before || !clients[0].HoldUntil(slackconn.MethodConversationsHistory).Equal(hold) || clients[0].Counts()[slackconn.MethodConversationsHistory] != 1 || len(s.Connector.TakeRequestCounts()) != 0 {
					t.Fatal("recovered Reader sent through or lost its existing method hold")
				}
			}
			t.Logf("combined rolling listings %d; cap %d; recovery wait %s", maximum, tier.Cap(), reqs[before].At.Sub(admittedAt))
		})
	}
}

func TestRecovery_HandoffWaitDoesNotDependOnOldSends(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, identity string
		oldListing     bool
		wait           time.Duration
	}{
		{"absent", fakeslack.UserBot, false, slackconn.RateWindow},
		{"stale", fakeslack.UserBot, true, slackconn.RateWindow},
		{"unrelated_identity", fakeslack.UserDMBotPrivate, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const first, second = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			scenario := fakeslack.BotScenario()
			s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: []testkit.SlackReaderOptions{
				{Key: first, UserID: tc.identity, NoToken: true}, {Key: second},
			}, Client: func(cfg *slackconn.ClientConfig) { cfg.StartWait = time.Millisecond }})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("initial startup failed")
			}
			if tc.oldListing {
				if _, err := s.Connector.Conversations(t.Context()); err != nil {
					t.Fatal("old owner's listing failed")
				}
			}
			s.Clock.Advance(ingest.AuthRetryInterval)
			s.RotateReaderToken(t, first, s.ReaderTokens[first])
			s.Connector.TakeRequestCounts()
			admittedAt := s.Clock.Now()
			if err := s.Connector.Reauthenticate(t.Context()); err != nil {
				t.Fatal("earlier Reader did not recover")
			}
			before := s.Fake.Total()
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("recovered Reader did not list")
			}
			reqs := s.Fake.Requests()[before:]
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
			if len(reqs) == 0 || reqs[0].TokenName != first || !reqs[0].At.Equal(admittedAt.Add(tc.wait)) || !s.Clock.Now().Equal(admittedAt.Add(tc.wait)) {
				t.Fatal("admission wait depended on old sends or an unrelated identity")
			}
		})
	}
}

func TestRecovery_AuthHeldHandoffWaitsAfterAuthentication(t *testing.T) {
	t.Parallel()
	const first, second = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	token := testkit.NewSlackBotToken(t)
	s := loadSlack(t, testkit.SlackOptions{Readers: []testkit.SlackReaderOptions{
		{Key: first, AcceptedToken: token}, {Key: second, AcceptedToken: token},
	}, Client: func(cfg *slackconn.ClientConfig) { cfg.StartWait = time.Millisecond }})
	clients := []*slackconn.Client{s.Connector.ReaderClient(first), s.Connector.ReaderClient(second)}
	retryAfter := strconv.FormatInt(int64(2*slackconn.RateWindow/time.Second), 10)
	s.Fake.TokenFaultNext(t, first, slackconn.MethodAuthTest, "", 1, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("auth-held Reader stopped peer startup")
	}
	deadline := clients[0].HoldUntil(slackconn.MethodAuthTest)
	if _, err := s.Connector.Conversations(t.Context()); err != nil || !s.Clock.Now().Before(deadline) {
		t.Fatal("healthy peer did not list before the auth hold expired")
	}
	s.Connector.TakeRequestCounts()
	before, failedAt := s.Fake.Total(), s.Clock.Now()
	// A one-shot refusal fails the sending key, leaving the same token valid
	// for the held peer. Recovery happens inside this discovery call.
	s.Fake.TokenFaultNext(t, first, slackconn.MethodUsersConversations, "", 1, fakeslack.TokenFault{Error: "invalid_auth"})
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal("discovery did not recover the held Reader")
	}
	reqs := s.Fake.Requests()[before:]
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
	wantMethods := []string{slackconn.MethodUsersConversations, slackconn.MethodAuthTest, slackconn.MethodUsersConversations}
	wantTimes := []time.Time{failedAt, deadline, deadline.Add(slackconn.RateWindow)}
	if len(reqs) != len(wantMethods) {
		t.Fatalf("recovery sent %d requests; want %d", len(reqs), len(wantMethods))
	}
	for i, q := range reqs {
		if q.Method != wantMethods[i] || q.TokenName != first || !q.At.Equal(wantTimes[i]) {
			t.Fatalf("recovery request %d lost the auth deadline or separate handoff window", i)
		}
	}
	for i, key := range []string{first, second} {
		if s.Connector.ReaderClient(key) != clients[i] || !maps.Equal(clients[i].Counts(), map[string]int{slackconn.MethodAuthTest: 2 - i, slackconn.MethodUsersConversations: 1 + i}) {
			t.Fatal("held-auth recovery replaced a client or lost per-key request history")
		}
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateRateLimited, NativePosterID: fakeslack.UserBot},
		{Credential: second, State: ingest.CredentialStateAuth, NativePosterID: fakeslack.UserBot},
	}, token)
}

func TestRecovery_ForgottenOwnerStillWaitsOnFirstAuthentication(t *testing.T) {
	t.Parallel()
	const first, second = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: []testkit.SlackReaderOptions{
		{Key: first, NoToken: true}, {Key: second},
	}, Client: func(cfg *slackconn.ClientConfig) { cfg.StartWait = time.Millisecond }})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("initial startup failed")
	}
	// Three successive identities exceed the two configured keys. No Reader
	// remembers the first identity after the later key changes twice.
	name := second
	for i, identity := range []string{fakeslack.UserDMBotPublic, fakeslack.UserDMBotPrivate} {
		fresh := testkit.NewSlackBotToken(t)
		next := fmt.Sprintf("rotated_%d", i)
		s.Fake.RotateToken(t, name, fakeslack.Token{Name: next, Value: fresh.Reveal(), TeamID: fakeslack.TeamID, UserID: identity})
		s.RotateReaderToken(t, second, fresh)
		if _, err := s.Connector.Conversations(t.Context()); ingest.ClassOf(err) != ingest.ClassAuth {
			t.Fatal("rotated credential did not fail the old owner")
		}
		s.Clock.Advance(ingest.AuthRetryInterval)
		if err := s.Connector.StartCycle(t.Context()); err != nil {
			t.Fatal("changed identity was not admitted")
		}
		name = next
	}
	// This key has never authenticated, so neither duplicate promotion nor
	// an explicit identity change can supply its missing historical wait.
	s.RotateReaderToken(t, first, s.ReaderTokens[first])
	s.Clock.Advance(ingest.AuthRetryInterval)
	s.Connector.TakeRequestCounts()
	admittedAt := s.Clock.Now()
	if err := s.Connector.Reauthenticate(t.Context()); err != nil {
		t.Fatal("forgotten identity did not recover under the earlier key")
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot},
		{Credential: second, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
	})
	s.Clock.Advance(slackconn.RateWindow - time.Nanosecond)
	before := s.Fake.Total()
	if err := s.Connector.StartCycle(t.Context()); err != nil || s.Fake.Total() != before {
		t.Fatal("retained owners did not survive repeated evaluation")
	}
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal("forgotten identity did not make progress")
	}
	reqs := s.Fake.Requests()[before:]
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{reqs})
	if len(reqs) == 0 || reqs[0].TokenName != first || !reqs[0].At.Equal(admittedAt.Add(slackconn.RateWindow)) || !s.Clock.Now().Equal(admittedAt.Add(slackconn.RateWindow)) {
		t.Fatal("forgotten ownership bypassed the full wait or retained owners acquired a new one")
	}
}

func TestRecovery_IdentityChangeAddsFullStartWindow(t *testing.T) {
	t.Parallel()
	const key = testkit.SecretsTokenKey
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: []testkit.SlackReaderOptions{{Key: key, UserID: fakeslack.UserDMBotPublic}}})
	started := s.Clock.Now()
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal(err)
	}
	fresh := testkit.NewSlackBotToken(t)
	s.Fake.RotateToken(t, key, fakeslack.Token{Name: "changed_identity", Value: fresh.Reveal(), TeamID: fakeslack.TeamID, UserID: fakeslack.UserDMBotPrivate})
	s.RotateReaderToken(t, key, fresh)
	if _, err := s.Connector.Conversations(t.Context()); ingest.ClassOf(err) != ingest.ClassAuth {
		t.Fatal("revoked token did not fail discovery")
	}
	s.Clock.Advance(started.Add(ingest.AuthRetryInterval).Sub(s.Clock.Now()))
	before := s.Connector.ReaderClient(key).Counts()
	if err := s.Connector.Reauthenticate(t.Context()); err != nil {
		t.Fatal("identity-changing reauthentication failed")
	}
	changedAt := s.Clock.Now()
	first := s.Fake.Total()
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal(err)
	}
	reqs := s.Fake.Requests()[first:]
	if len(reqs) == 0 || !reqs[0].At.Equal(changedAt.Add(slackconn.RateWindow)) {
		t.Error("identity change did not defer the first permitted request by a full window")
	}
	after := s.Connector.ReaderClient(key).Counts()
	if after[fakeslack.MethodAuthTest] != before[fakeslack.MethodAuthTest]+1 || after[fakeslack.MethodUsersConversations] != before[fakeslack.MethodUsersConversations]+len(reqs) {
		t.Error("identity change reset request histories")
	}
	wantReaderReports(t, s, []ingest.CredentialReport{{Credential: key, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate}}, fresh)
}

func TestRecovery_ChosenReaderFailsOverInRendezvousOrder(t *testing.T) {
	t.Parallel()
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	// Independent ranks are recorded in ReaderRoutingStableAcrossRebuilds.
	for _, tc := range []struct {
		name, channel, chosen, replacement, code string
	}{
		{"public auth", fakeslack.ChannelPublic, first, peer, "invalid_auth"},
		{"DM auth", fakeslack.DMBotToBot, peer, first, "invalid_auth"},
		{"public hold", fakeslack.ChannelPublic, first, peer, fakeslack.ErrRateLimited},
		{"DM hold", fakeslack.DMBotToBot, peer, first, fakeslack.ErrRateLimited},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			scenario := fakeslack.BotScenario()
			s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: testkit.SlackDMRosterReaders(), NoRescan: true})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("startup failed")
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("listing failed")
			}
			retryAfter := "3600"
			s.Fake.SetTokenFault(t, tc.chosen, fakeslack.MethodConversationsHistory, tc.channel, fakeslack.TokenFault{Error: tc.code, RetryAfter: &retryAfter})
			before := s.Fake.Total()
			result, err := s.Connector.Fetch(t.Context(), tc.channel, "")
			reqs := s.Fake.Requests()[before:]
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{result, err, reqs, s.Connector.CredentialReports()})
			if err != nil || len(result.Messages) == 0 || result.Cursor == "" {
				t.Fatal("eligible peer did not finish the failed Reader's Fetch")
			}
			var routed []string
			for _, q := range reqs {
				if q.Channel == tc.channel && q.Method == fakeslack.MethodConversationsHistory {
					routed = append(routed, q.TokenName)
				}
			}
			if len(routed) < 2 || routed[0] != tc.chosen {
				t.Fatal("Fetch did not attempt the independently ranked first Reader")
			}
			for _, key := range routed[1:] {
				if key != tc.replacement {
					t.Error("Fetch did not retain the replacement Reader")
				}
			}
			if tc.code == fakeslack.ErrRateLimited && !s.Clock.Now().Before(s.Connector.ReaderClient(tc.chosen).HoldUntil(fakeslack.MethodConversationsHistory)) {
				t.Error("conversation failover waited out a method hold")
			}
			before = s.Fake.Total()
			// Start another history step; a pending replies step uses a
			// different method and may legitimately use the original Reader.
			if _, err := s.Connector.Fetch(t.Context(), tc.channel, ""); err != nil {
				t.Fatal("later Fetch could not skip the held or failed Reader")
			}
			for _, q := range s.Fake.Requests()[before:] {
				if q.Channel == tc.channel && q.TokenName != tc.replacement {
					t.Error("later conversation call reused the held or failed Reader")
				}
			}
			want := []ingest.CredentialReport{
				{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPublic},
				{Credential: peer, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
			}
			for i := range want {
				if want[i].Credential == tc.chosen {
					want[i].State = ingest.CredentialStateAuth
					if tc.code == fakeslack.ErrRateLimited {
						want[i].State = ingest.CredentialStateRateLimited
					}
				}
			}
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Connector.CredentialReports()})
			wantReaderReports(t, s, want)
			if err := s.Connector.EndCycle(t.Context()); err != nil {
				t.Error("healthy peer did not keep the instance available")
			}
		})
	}
}

func TestRecovery_ThreeReadersFailOverInRankOrder(t *testing.T) {
	t.Parallel()
	const top, next, last = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther, "reader_third"
	// Independently evaluated FNV-1a64(subject + NUL + key), descending:
	// ChannelPublic: top 878dd0d942e89ee5, next 326427bac8494dec, last 2dc157b0ddda9751.
	// UserDisplay:   top 94e3602b67b4e4cb, next 6b93b8df87dc654e, last 296d962eaabcb3f7.
	// Configuring last first makes configuration-order fallback choose wrongly.
	for _, tc := range []struct{ name, method, channel string }{
		{"conversation", fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic},
		{"lookup", fakeslack.MethodUsersInfo, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			scenario := fakeslack.BotScenario()
			readers := append([]testkit.SlackReaderOptions{{Key: last, UserID: fakeslack.UserBot}}, testkit.SlackDMRosterReaders()...)
			s := loadSlack(t, testkit.SlackOptions{
				Readers: readers,
				// One member page keeps this about selection, not paging.
				Fake: fakeslack.Options{Scenario: &scenario, PageSize: len(fakeslack.BotPublicMembers)},
			})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("startup failed")
			}
			convs, err := s.Connector.Conversations(t.Context())
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, s.Connector.CredentialReports()})
			if err != nil {
				t.Fatal("listing failed")
			}
			// All three identities must be usable at once, not duplicate keys.
			wantReaderReports(t, s, []ingest.CredentialReport{
				{Credential: last, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot},
				{Credential: top, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPublic},
				{Credential: next, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
			})
			members := slices.Clone(fakeslack.BotPublicMembers)
			slices.Sort(members)
			var want any = ingest.MembershipReport{Members: members, Complete: true}
			if tc.channel == "" {
				want = []ingest.PosterReport{{ID: fakeslack.UserDisplay, Name: fakeslack.DisplayUserDisplayName, IsBot: ingest.FlagFalse, Gone: ingest.FlagFalse}}
			}
			checkRead := func(wantKeys []string) {
				t.Helper()
				before := s.Fake.Total()
				var got any
				var err error
				if tc.channel == "" {
					// Force the public lookup each time instead of reading its cache.
					got, err = s.Connector.Posters(t.Context(), ingest.PosterRequest{IDs: []string{fakeslack.UserDisplay}, All: true})
				} else {
					got, err = s.Connector.Membership(t.Context(), tc.channel)
				}
				reqs := s.Fake.Requests()[before:]
				testkit.RequireSlackNoSecrets(t, s, "history observations", []any{got, err, reqs})
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("read = %+v, %v; want %+v, nil", got, err, want)
				}
				var keys []string
				for _, q := range reqs {
					if q.Method != tc.method || q.Channel != tc.channel || q.Cursor != "" || tc.channel == "" && q.User != fakeslack.UserDisplay {
						t.Fatalf("unexpected request during selection: %+v", q)
					}
					keys = append(keys, q.TokenName)
				}
				if !slices.Equal(keys, wantKeys) {
					t.Fatalf("Reader request order = %v; want %v", keys, wantKeys)
				}
			}
			checkRead([]string{top})
			ranked := []string{top, next, last}
			retryAfter := "3600"
			for i, key := range ranked[:2] {
				s.Fake.SetTokenFault(t, key, tc.method, tc.channel, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
				// First failover has two healthy replacements: next must beat last.
				checkRead(ranked[i : i+2])
				// A new invocation skips every already-held higher-ranked Reader.
				checkRead(ranked[i+1 : i+2])
				for _, held := range ranked[:i+1] {
					if until := s.Connector.ReaderClient(held).HoldUntil(tc.method); until.IsZero() || !s.Clock.Now().Before(until) {
						t.Fatal("healthy replacement waited out a higher-ranked Reader's hold")
					}
				}
			}
		})
	}
}

func TestRecovery_AuthHeldReaderDoesNotDelayHealthyPeer(t *testing.T) {
	t.Parallel()
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	sc := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc}})
	retryAfter := "3600"
	s.Fake.TokenFaultNext(t, first, fakeslack.MethodAuthTest, "", 1, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("auth hold prevented healthy peer startup")
	}
	deadline := s.Connector.ReaderClient(first).HoldUntil(fakeslack.MethodAuthTest)
	convs, err := s.Connector.Conversations(t.Context())
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, s.Connector.CredentialReports()})
	if err != nil || len(convs) != len(fakeslack.BotSecondConversations) || !s.Clock.Now().Before(deadline) {
		t.Fatal("healthy peer discovery waited for an unaccepted auth-held Reader")
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateRateLimited},
		{Credential: peer, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
	})
	before := s.Fake.Total()
	if err := s.Connector.Reauthenticate(t.Context()); err != nil || s.Fake.Total() != before || !s.Clock.Now().Before(deadline) {
		t.Fatal("Reauthenticate retried or waited for an auth-held Reader despite a usable peer")
	}
	if s.Fake.TokenCount(first, fakeslack.MethodUsersConversations) != 0 {
		t.Fatal("unaccepted auth-held Reader was used for discovery")
	}

	// Discovery loses the last usable Reader and must resume this same call
	// after the other Reader's auth hold, without a new cycle or rebuild.
	s.Fake.RevokeNamedToken(t, peer)
	convs, err = s.Connector.Conversations(t.Context())
	reqs := s.Fake.Requests()
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{convs, err, reqs, s.Connector.CredentialReports()})
	if err != nil || len(convs) != len(fakeslack.BotFirstConversations) || !s.Clock.Now().Equal(deadline) {
		t.Fatal("discovery did not recover the auth-held Reader at its deadline")
	}
	var auth []fakeslack.Request
	for _, q := range reqs {
		if q.Method == fakeslack.MethodAuthTest {
			auth = append(auth, q)
		}
	}
	if len(auth) != 3 || auth[0].TokenName != first || auth[1].TokenName != peer || auth[2].TokenName != first || !auth[2].At.Equal(deadline) {
		t.Fatal("auth attempts lost configuration order or retried before the hold expired")
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateRateLimited, NativePosterID: fakeslack.UserDMBotPublic},
		{Credential: peer, State: ingest.CredentialStateAuth, NativePosterID: fakeslack.UserDMBotPrivate},
	})
}

func TestRecovery_AllAuthHeldRechecksEarliestDeadline(t *testing.T) {
	t.Parallel()
	for _, reauthenticate := range []bool{false, true} {
		t.Run(fmt.Sprintf("reauthenticate=%v", reauthenticate), func(t *testing.T) {
			t.Parallel()
			const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			sc := fakeslack.BotScenario()
			s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc}})
			long, short := "600", "120"
			s.Fake.TokenFaultNext(t, first, fakeslack.MethodAuthTest, "", 1, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &long})
			s.Fake.TokenFaultNext(t, peer, fakeslack.MethodAuthTest, "", 2, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &short})
			start := s.Clock.Now()
			run := s.Connector.StartCycle
			if reauthenticate {
				run = s.Connector.Reauthenticate
			}
			err := run(t.Context())
			reqs := s.Fake.Requests()
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{err, reqs, s.Connector.CredentialReports()})
			if err != nil {
				t.Fatal("auth holds alone failed the instance")
			}
			wantKeys := []string{first, peer, peer, peer}
			wantTimes := []time.Time{start.Add(slackconn.RateWindow), start.Add(slackconn.RateWindow), start.Add(slackconn.RateWindow + 120*time.Second), start.Add(slackconn.RateWindow + 240*time.Second)}
			if len(reqs) != len(wantKeys) {
				t.Fatalf("auth attempts = %d; want %d", len(reqs), len(wantKeys))
			}
			for i, q := range reqs {
				if q.Method != fakeslack.MethodAuthTest || q.TokenName != wantKeys[i] || !q.At.Equal(wantTimes[i]) {
					t.Errorf("auth attempt %d did not use the earliest Reader at its renewed deadline", i)
				}
			}
			if !slices.Equal(s.Clock.Sleeps(), []time.Duration{slackconn.RateWindow, 120 * time.Second, 120 * time.Second}) {
				t.Fatal("hold recovery waited for a later Reader or busy-looped")
			}
			wantReaderReports(t, s, []ingest.CredentialReport{
				{Credential: first, State: ingest.CredentialStateRateLimited},
				{Credential: peer, State: ingest.CredentialStateRateLimited, NativePosterID: fakeslack.UserDMBotPrivate},
			})
			if _, err := s.Connector.Conversations(t.Context()); err != nil || s.Fake.TokenCount(first, fakeslack.MethodUsersConversations) != 0 || s.Fake.TokenCount(peer, fakeslack.MethodUsersConversations) == 0 {
				t.Fatal("recovered Reader did not resume discovery while the other auth remained held")
			}
		})
	}
}

func TestRecovery_ConversationHoldExhaustion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code string
		want ingest.ErrorClass
	}{
		{fakeslack.ErrRateLimited, ingest.ClassRateLimited},
		{"not_in_channel", ingest.ClassConversationUnavailable},
		{"invalid_auth", ingest.ClassConversationUnavailable},
	} {
		t.Run(tc.code, func(t *testing.T) {
			t.Parallel()
			const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			sc := fakeslack.BotScenario()
			s := loadSlack(t, testkit.SlackOptions{Readers: testkit.SlackDMRosterReaders(), Fake: fakeslack.Options{Scenario: &sc}, NoRescan: true})
			if err := s.Connector.StartCycle(t.Context()); err != nil {
				t.Fatal("startup failed")
			}
			if _, err := s.Connector.Conversations(t.Context()); err != nil {
				t.Fatal("listing failed")
			}
			retryAfter := "3600"
			s.Fake.SetTokenFault(t, first, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic, fakeslack.TokenFault{Error: tc.code, RetryAfter: &retryAfter})
			s.Fake.SetTokenFault(t, peer, fakeslack.MethodConversationsMembers, fakeslack.ChannelPublic, fakeslack.TokenFault{Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
			before, now := s.Fake.Total(), s.Clock.Now()
			members, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic)
			reqs := s.Fake.Requests()[before:]
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{members, err, reqs, s.Connector.CredentialReports()})
			if ingest.ClassOf(err) != tc.want || !reflect.DeepEqual(members, ingest.MembershipReport{}) || !s.Clock.Now().Equal(now) {
				t.Fatal("conversation exhaustion changed class, returned partial evidence or waited for a hold")
			}
			if len(reqs) != 2 || reqs[0].TokenName != first || reqs[1].TokenName != peer {
				t.Fatal("membership did not exhaust Readers in the independently known public-channel order")
			}
			before = s.Fake.Total()
			if _, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic); ingest.ClassOf(err) != tc.want || s.Fake.Total() != before {
				t.Fatal("repeated exhausted call sent through a hold, retried a failure or lost complete-listing provenance")
			}
			// An accepted Reader with members held can still read history.
			result, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPublic, "")
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{result, err})
			if err != nil || len(result.Messages) == 0 {
				t.Fatal("method hold prevented an accepted Reader's unheld history method")
			}
			if err := s.Connector.EndCycle(t.Context()); err != nil {
				t.Fatal("conversation exhaustion failed a still-usable instance")
			}
		})
	}
}

func TestRecovery_FailureAndDuplicateOutrankMethodHolds(t *testing.T) {
	t.Parallel()
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	s := loadSlack(t, testkit.SlackOptions{Readers: []testkit.SlackReaderOptions{{Key: first}, {Key: peer}}})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("startup failed")
	}
	retryAfter := "3600"
	for _, key := range []string{first, peer} {
		s.Fake.TokenFaultNext(t, key, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic, 1, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
		err := s.Connector.ReaderClient(key).Call(t.Context(), fakeslack.MethodConversationsHistory, url.Values{"channel": {fakeslack.ChannelPublic}}, nil)
		if ingest.ClassOf(err) != ingest.ClassRateLimited {
			t.Fatal("premise: method hold was not established")
		}
	}
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Connector.CredentialReports()})
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateRateLimited, NativePosterID: fakeslack.UserBot},
		{Credential: peer, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
	})
	s.Fake.RevokeNamedToken(t, first)
	before, now := s.Fake.Total(), s.Clock.Now()
	_, failure := s.Connector.Conversations(t.Context())
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{failure, s.Connector.CredentialReports()})
	if ingest.ClassOf(failure) != ingest.ClassAuth || s.Fake.Total() != before+1 || !s.Clock.Now().Equal(now) {
		t.Fatal("no-usable failure waited on an unrelated method hold or promoted a duplicate mid-call")
	}
	before = s.Fake.Total()
	if _, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic); err != failure {
		t.Error("Membership did not preserve the selected instance failure")
	}
	if err := s.Connector.EndCycle(t.Context()); err != failure || s.Fake.Total() != before {
		t.Error("EndCycle did not latch the instance failure without another request")
	}
	testkit.RequireSlackNoSecrets(t, s, "history observations", []any{s.Connector.CredentialReports()})
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateAuth, NativePosterID: fakeslack.UserBot},
		{Credential: peer, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
	})
}

func TestRecovery_InstanceHoldCancellation(t *testing.T) {
	t.Parallel()
	for _, method := range []string{fakeslack.MethodAuthTest, fakeslack.MethodUsersConversations} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{NoRescan: true})
			run := s.Connector.StartCycle
			var before map[string]convRecord
			if method == fakeslack.MethodUsersConversations {
				if rep := s.Cycle(t); rep.InstanceError != nil {
					t.Fatal("premise: initial discovery failed")
				}
				before = convRecords(s.Conversations(t))
				run = func(ctx context.Context) error { return s.Runner.Cycle(ctx).InstanceError }
			}
			retryAfter := "3600"
			s.Fake.TokenFaultNext(t, testkit.SecretsTokenKey, method, "", 1, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &retryAfter})
			holdStart := s.Clock.Now()
			if method == fakeslack.MethodAuthTest {
				holdStart = holdStart.Add(slackconn.RateWindow)
			}
			deadline := holdStart.Add(time.Hour)
			ctx, cancel := context.WithCancel(t.Context())
			reached, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			s.Clock.ObserveAdvances(func(at time.Time) {
				if at.Equal(deadline) {
					close(reached)
					<-release
				}
			})
			// The observer only signals. Cancellation is driven by the test
			// goroutine while the hold sleep is still on the operation's stack.
			var result error
			t.Cleanup(func() {
				cancel()
				unblock()
				select {
				case <-finished:
				case <-time.After(time.Minute):
					t.Error("cancelled operation did not finish before cleanup")
				}
				s.Clock.ObserveAdvances(nil)
			})
			go func() {
				defer close(finished)
				result = run(ctx)
			}()
			select {
			case <-reached:
			case <-finished:
				t.Fatal("operation returned without entering its required hold wait")
			case <-time.After(time.Minute):
				t.Fatal("operation did not reach the hold wait")
			}
			requestsAtWait := s.Fake.Total()
			cancel()
			unblock()
			select {
			case <-finished:
			case <-time.After(time.Minute):
				t.Fatal("operation did not return after cancellation")
			}
			testkit.RequireSlackNoSecrets(t, s, "history observations", []any{result, s.Connector.CredentialReports()})
			if !errors.Is(result, context.Canceled) || ingest.ClassOf(result) != ingest.ClassSourceUnavailable || s.Fake.Total() != requestsAtWait {
				t.Fatal("cancelled hold retried a request or lost its cancellation result")
			}
			if before != nil && !reflect.DeepEqual(convRecords(s.Conversations(t)), before) {
				t.Error("cancelled listing changed stored inclusion or descriptors")
			}
		})
	}
}

func TestRecovery_ReconstructionAuthenticatesDespiteStoredAuthFailure(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			t.Parallel()
			const first, second = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			s := loadSlack(t, testkit.SlackOptions{Readers: []testkit.SlackReaderOptions{{Key: first, NoToken: true}, {Key: second, NoToken: true}}})
			if rep := s.Cycle(t); ingest.ClassOf(rep.InstanceError) != ingest.ClassAuth || s.Fake.Total() != 0 {
				t.Fatal("premise: missing credentials did not persist auth failure without sends")
			}
			for _, key := range []string{first, second} {
				s.RotateReaderToken(t, key, s.ReaderTokens[key])
			}
			if restart {
				s.Restart(t)
			} else {
				s.Rebuild(t)
			}
			if rep := s.Cycle(t); rep.InstanceError != nil || rep.AuthWaiting {
				t.Fatal("reconstruction retained the previous runner's auth wait")
			}
			reqs := s.Fake.Requests()
			if len(reqs) < 2 || reqs[0].Method != fakeslack.MethodAuthTest || reqs[0].TokenName != first || reqs[1].Method != fakeslack.MethodAuthTest || reqs[1].TokenName != second {
				t.Error("reconstruction did not authenticate every Reader first and in order")
			}
			wantReaderReports(t, s, []ingest.CredentialReport{
				{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot},
				{Credential: second, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
			})
		})
	}
}
