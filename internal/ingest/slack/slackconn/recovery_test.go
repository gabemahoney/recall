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
//   - a 429 during the backfill: while the client waits out Retry-After
//     the instance is already shown rate limited (health and admin
//     status read from inside the wait), the retried request goes out
//     no sooner than Retry-After, and the backfill then completes with
//     fetched equal to stored and no duplicate, the rate-limited flag
//     cleared by the first cycle with no limit;
//   - Slack's `ratelimited` code on an HTTP 200 for one conversation:
//     that conversation's error, and the instance shown rate limited
//     (the ingest path still operational) until a cycle meets no limit;
//   - independent Reader retries, accepted-token reuse, transient recovery,
//     all-failed latching and a chosen Reader's failure without failover;
//   - three-key duplicate promotion at cycle boundaries, earlier-key
//     recovery, and the full start window after promotion or identity change.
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
	"reflect"
	"slices"
	"strconv"
	"strings"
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
	if !rep.AuthRetried || errClass(rep.InstanceError) != ingest.ClassAuth || !strings.Contains(h.ErrorDetail, strconv.Quote(testkit.SecretsTokenKey)) {
		t.Errorf("retry with a wrong-shaped value: retried %v, error %v, health detail %q; want auth naming the token key", rep.AuthRetried, rep.InstanceError, h.ErrorDetail)
	}
	if d := countsDelta(counts, s.Fake.Counts()); len(d) != 0 {
		t.Errorf("retry with a wrong-shaped value sent %v; want nothing", d)
	}
	testkit.AssertNoSecrets(t, "health detail", []byte(h.ErrorDetail), wrong, s.ReaderTokens[testkit.SecretsTokenKey])
	if rep.InstanceError != nil {
		testkit.AssertNoSecrets(t, "retry error", []byte(rep.InstanceError.Error()), wrong, s.ReaderTokens[testkit.SecretsTokenKey])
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
	const retryAfter = 60
	cases := []struct {
		name string
		// before is the number of backfill cycles run before the 429 is
		// armed.
		before int
		// midState is the state shown while the client waits: rate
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
				// Called by the client before it waits out Retry-After,
				// after the runner has been told.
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

			if len(mid) != 1 {
				t.Fatalf("%d rate-limit reports; want 1", len(mid))
			}
			if m := mid[0]; m.health.State != tc.midState || !m.health.RateLimited || m.entry.State != tc.midState || !m.entry.RateLimited {
				t.Errorf("while waiting: health %q flagged %v, admin status %q flagged %v; want %q flagged",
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
					if gap := q.At.Sub(limitedAt); gap < retryAfter*time.Second {
						t.Errorf("history retried %v after the 429; want at least Retry-After %ds", gap, retryAfter)
					}
					break
				}
			}
			if limitedAt.IsZero() {
				t.Fatalf("premise: no 429 in the fake's log")
			}

			backfillAll(t, s, 60, nil)
			h := health(t, s)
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
	s := loadSlack(t, testkit.SlackOptions{})
	s.Fake.AddMember(t, fakeslack.ChannelPrivate, fakeslack.UserBot)
	s.Cycle(t)
	for _, ch := range allowlisted {
		if st, ok := s.IngestState(t, ch); !ok || !st.BackfillComplete {
			t.Fatalf("premise: %s state %+v (recorded %v); want the backfill complete after one cycle", ch, st, ok)
		}
	}
	s.Fake.SetConversationError(t, slackconn.MethodConversationsHistory, fakeslack.ChannelPrivate, fakeslack.ErrRateLimited)
	rep := s.Cycle(t)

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
	for _, q := range s.Fake.Requests() {
		if q.Status == http.StatusTooManyRequests {
			t.Fatalf("premise: a 429 in the fake's log (%+v); want the code on an HTTP 200 only", q)
		}
	}
	h := health(t, s)
	if h.State != string(ingest.ClassRateLimited) || !h.RateLimited || !h.LastSuccessfulCycleAt.Equal(rep.Started.Truncate(time.Second)) {
		t.Errorf("health %+v; want rate_limited, flagged, the cycle successful", h)
	}
	st := s.AdminStatus(t)
	if len(st.Connectors) != 1 || st.Connectors[0].State != string(ingest.ClassRateLimited) || !st.Connectors[0].RateLimited {
		t.Errorf("admin status connectors %+v; want one, rate_limited and flagged", st.Connectors)
	}
	if st.Ingest.State != availability.StateOperational {
		t.Errorf("ingest path %+v; want operational", st.Ingest)
	}

	s.Fake.ClearConversationError(t, slackconn.MethodConversationsHistory, fakeslack.ChannelPrivate)
	if rep := s.Cycle(t); rep.RateLimited || len(rep.ConversationErrors) != 0 {
		t.Errorf("next cycle: rate limited %v, errors %v; want neither", rep.RateLimited, rep.ConversationErrors)
	}
	if h := health(t, s); h.State != testkit.ConnectorStateOK || h.RateLimited {
		t.Errorf("next cycle: health %q flagged %v; want ok, flag cleared", h.State, h.RateLimited)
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
	if len(reqs) != 2 || reqs[0].TokenName != "first_recovered" || reqs[1].TokenName != second || reqs[0].Method != fakeslack.MethodAuthTest || reqs[1].Method != fakeslack.MethodAuthTest {
		t.Errorf("due Reader authentication order = %+v", reqs)
	}
	wantReaderReports(t, s, []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot},
		{Credential: second, State: ingest.CredentialStateAuth, NativePosterID: fakeslack.UserBot},
		{Credential: third, State: ingest.CredentialStateDuplicate, NativePosterID: fakeslack.UserBot, DuplicateOf: first},
	}, fresh)
	before = s.Fake.Total()
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reqs := s.Fake.Requests()[before:]; len(reqs) != 1 || reqs[0].TokenName != "first_recovered" {
		t.Errorf("recovered priority requests = %+v", reqs)
	}
	if got := s.Connector.ReaderClient(first).Counts(); got[fakeslack.MethodAuthTest] != 2 || got[fakeslack.MethodUsersConversations] != 3 {
		t.Errorf("reauthentication reset request history: %v", got)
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

func TestRecovery_ChosenReaderFailureDoesNotFailOverTheFetch(t *testing.T) {
	t.Parallel()
	const first, peer = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
	scenario := fakeslack.BotScenario()
	s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: []testkit.SlackReaderOptions{
		{Key: first, UserID: fakeslack.UserDMBotPublic}, {Key: peer, UserID: fakeslack.UserDMBotPrivate},
	}})
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Connector.Membership(t.Context(), fakeslack.ChannelPublic); err != nil {
		t.Fatal(err)
	}
	requests := s.Fake.Requests()
	chosen := requests[len(requests)-1].TokenName
	s.Fake.SetTokenFault(t, chosen, fakeslack.MethodConversationsHistory, fakeslack.ChannelPublic, fakeslack.TokenFault{Error: "invalid_auth"})
	before := len(requests)
	result, err := s.Connector.Fetch(t.Context(), fakeslack.ChannelPublic, "")
	if ingest.ClassOf(err) != ingest.ClassConversationUnavailable || !reflect.DeepEqual(result, ingest.FetchResult{}) {
		t.Error("failed chosen Reader advanced the cursor/marks or failed the entire instance")
	}
	requests = s.Fake.Requests()[before:]
	if len(requests) != 1 || requests[0].TokenName != chosen || requests[0].Method != fakeslack.MethodConversationsHistory {
		t.Errorf("failed fetch requests = %+v; want only the chosen Reader's attempt", requests)
	}
	if err := s.Connector.EndCycle(t.Context()); err != nil {
		t.Error("usable peer did not keep the instance available")
	}
	want := []ingest.CredentialReport{
		{Credential: first, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPublic},
		{Credential: peer, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
	}
	for i := range want {
		if want[i].Credential == chosen {
			want[i].State = ingest.CredentialStateAuth
		}
	}
	wantReaderReports(t, s, want)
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
