package slackconn_test

// Scope: auth and rate-limit recovery end to end (SR-4.3 auth, SR-5.2,
// Epic 19 AC 4), in-process through the testkit Slack harness against
// the fake Slack Web API, on the test clock:
//
//   - a token the fake revokes: the instance's state becomes auth (the
//     ingest path not operational with the fixed reason naming the
//     instance and no conversation); the cycles that follow send the
//     fake nothing at all until connector.AuthRetryInterval has passed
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
//     (the ingest path still operational) until a cycle meets no limit.
//
// Not here: the client's own Retry-After timing and pacing
// (client_test.go); the runner's generic 5-minute cadence with a
// scripted connector (internal/connector); the wrong shapes at start
// (access_test.go); status on the surfaces
// (test/acceptance/cross_surface_status_test.go).

import (
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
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
	if bot, rows := botView(t, s); bot != 1 || rows != len(allowlisted) {
		t.Fatalf("premise: bot sees %d conversations, admin %d rows; want 1 and %d", bot, rows, len(allowlisted))
	}

	// The revocation: the first request of the next cycle is refused.
	s.Fake.RevokeToken(t)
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
	for s.Clock.Now().Sub(failedAt) < connector.AuthRetryInterval-time.Minute {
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
	wrong := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenBot)
	s.RotateToken(t, wrong)
	counts = s.Fake.Counts()
	s.Clock.Advance(connector.AuthRetryInterval)
	rep = s.Cycle(t)
	h, _ := s.Health(t)
	if !rep.AuthRetried || errClass(rep.InstanceError) != ingest.ClassAuth || !strings.Contains(h.ErrorDetail, strconv.Quote(s.Config.Slack.TokenKey)) {
		t.Errorf("retry with a wrong-shaped value: retried %v, error %v, health detail %q; want auth naming the token key", rep.AuthRetried, rep.InstanceError, h.ErrorDetail)
	}
	if d := countsDelta(counts, s.Fake.Counts()); len(d) != 0 {
		t.Errorf("retry with a wrong-shaped value sent %v; want nothing", d)
	}
	testkit.AssertNoSecrets(t, "health detail", []byte(h.ErrorDetail), wrong, s.FakeToken)
	if rep.InstanceError != nil {
		testkit.AssertNoSecrets(t, "retry error", []byte(rep.InstanceError.Error()), wrong, s.FakeToken)
	}

	// A new token the fake accepts, written to the file: no retry before
	// the interval has passed since the last attempt.
	fresh := testkit.NewSlackUserToken(t)
	s.Fake.AcceptToken(t, fresh.Reveal())
	s.RotateToken(t, fresh)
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
	if bot, rows := botView(t, s); bot != 0 || rows != len(allowlisted) {
		t.Errorf("with stale membership: bot sees %d conversations, admin %d rows; want 0 and %d", bot, rows, len(allowlisted))
	}

	// The retry succeeds with no restart.
	if wait := connector.AuthRetryInterval - s.Clock.Now().Sub(lastAttempt); wait > 0 {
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
	s := loadSlack(t, testkit.SlackOptions{Cycles: 1})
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
