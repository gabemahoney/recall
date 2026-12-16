package connector_test

// Scope: the cycle runner's recovery rules and its
// request accounting, driven with the testkit scripted fake connector
// (with its optional re-auth, rate-limit, condition and request-count
// hooks) and test clock over a real store:
//
//   - an auth failure from any call stops the rest of the cycle and
//     blocks the instance: failed snapshot attempts with the rows
//     unchanged, indexed data still queryable, the ingest path not
//     operational, and no connector cycle method called while it waits;
//   - re-authentication at most once per ingest.AuthRetryInterval
//     (both sides of the interval pinned), through
//     ingest.Reauthenticator or, without it, a full cycle; a retry that
//     succeeds resumes from the stored cursors with nothing duplicated,
//     one that fails waits again showing that attempt's class;
//   - the rate-limited mark set mid-cycle by the connector's report, or
//     by one conversation's rate_limited failure, and cleared by the
//     first unlimited cycle, a rate-limited page moving no cursor, and
//     the health state precedence with the flag always kept;
//     a refused mark retried by the cycle's next report, and at most one
//     mark written per cycle, also under concurrent reports;
//   - a connector's cycle condition, which does not fail the cycle;
//   - Credential reports sampled after the final connector call, kept
//     during auth-only waits and mid-cycle marks, and degraded health;
//     Tenant bindings retained through cycle health writes and marks;
//   - request counts kept distinct per Credential and method, recorded
//     at the end of every cycle (auth waits and
//     ended contexts included) and when Run returns, a refused write kept
//     for the next flush, and counts the store would never accept dropped
//     (logged once, with no value) so they never hold back valid ones.
//   - Cutover Purge interruption and completion-gap recovery ahead of
//     authentication/source work, and durable retry after internal failures,
//     without membership writes from the failure-cleanup paths.
//
// Not here: the isolation of the other error classes (runner_test.go),
// the accounting window and the rate-limit row in the store
// (internal/store/connector_requests_test.go), and the Slack connector's
// hooks end to end (internal/ingest/slack/slackconn).

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// authFailure is a ClassAuth failure whose detail names where the
// credentials come from, as a connector's does.
func authFailure(detail string) *ingest.Error {
	return &ingest.Error{Class: ingest.ClassAuth, Detail: detail}
}

// seedTwoConversations scripts conversations A and B, each with one
// member and one message (IDs 1 and 2) whose text holds
// ContractTextTokenOriginal.
func seedTwoConversations(f *testkit.FakeConnector) {
	f.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
	f.SetMembership(convA, ingest.MembershipReport{Members: []string{userA}, Complete: true})
	f.SetMembership(convB, ingest.MembershipReport{Members: []string{userB}, Complete: true})
	f.Append(
		testkit.FakeNewMessage(convA, testkit.ContractMessageID(1), userA, testkit.ContractMessageText),
		testkit.FakeNewMessage(convB, testkit.ContractMessageID(2), userB, testkit.ContractMessageText),
	)
}

// caughtUp runs a first good cycle of an instance seeded by
// seedTwoConversations, then scripts one new message in each
// conversation, clears the call log and moves the clock a minute on. It
// returns the good cycle's time.
func caughtUp(t *testing.T, rig *testkit.ConnectorRig, r *connector.Runner, f *testkit.FakeConnector) time.Time {
	t.Helper()
	at := rig.Clock.Now()
	if rep := r.Cycle(context.Background()); rep.State != core.ConnectorStateOK || rep.InstanceError != nil {
		t.Fatalf("first cycle: state %q, error %v; want ok", rep.State, rep.InstanceError)
	}
	appendMessages(f, convA, userA, 3, 1)
	appendMessages(f, convB, userB, 4, 1)
	f.TakeCalls()
	rig.Clock.Advance(time.Minute)
	return at
}

// fullCycleCalls is the call log of a cycle of an instance seeded by
// seedTwoConversations whose conversations are polled from position pos.
func fullCycleCalls(pos int) []testkit.FakeCall {
	return []testkit.FakeCall{callStart, callConvs, callMember(convA), callMember(convB), callAll(userA, userB),
		callFetch(convA, pos), callFetch(convB, pos), callEnd}
}

// ingestPath judges the instance's recorded health as status does
// (availability.AggregateConnectors over an otherwise operational
// status), at the rig clock's time.
func ingestPath(t *testing.T, rig *testkit.ConnectorRig, ci *core.ConnectorInstance) availability.PathStatus {
	t.Helper()
	h, ok, err := ci.Health(context.Background())
	if err != nil {
		t.Fatalf("Health: %v", err)
	}
	rec := availability.ConnectorHealthRecord{Name: ci.Name(), Recorded: ok, State: h.State,
		LastSuccessfulCycleAt: h.LastSuccessfulCycleAt, RateLimited: h.RateLimited}
	s := availability.Status{Ingest: availability.PathStatus{State: availability.StateOperational}}
	return availability.AggregateConnectors(s, availability.ConnectorProbeResult{Records: []availability.ConnectorHealthRecord{rec}, Now: rig.Clock.Now()}).Ingest
}

var operational = availability.PathStatus{State: availability.StateOperational}

var callCredentials = testkit.FakeCall{Op: testkit.FakeOpCredentialReports}

func recordedCredentials(t *testing.T, rig *testkit.ConnectorRig, instance string) []store.ConnectorCredential {
	t.Helper()
	snapshots, err := rig.Handle.Store.ListConnectorStatusSnapshots(context.Background())
	if err != nil {
		t.Fatalf("ListConnectorStatusSnapshots: %v", err)
	}
	for _, snapshot := range snapshots {
		if snapshot.Instance == instance {
			return snapshot.Credentials
		}
	}
	t.Fatalf("no status snapshot for %s", instance)
	return nil
}

func assertRecordedCredentials(t *testing.T, rig *testkit.ConnectorRig, want []store.ConnectorCredential) {
	t.Helper()
	if got := recordedCredentials(t, rig, testkit.ContractInstance); !reflect.DeepEqual(got, want) {
		t.Fatalf("recorded Credentials = %+v, want %+v", got, want)
	}
}

// Finalization must precede both sampling and the health write, including
// aborted listings whose EndCycle can discover a more serious failure.
func TestCycle_CredentialReportsFollowTheFinalConnectorCall(t *testing.T) {
	sourceDown := ingest.NewError(ingest.ClassSourceUnavailable, "test: source down")
	auth := authFailure("test: credentials refused at finalization")
	full := fullCycleCalls(1)
	full = append([]testkit.FakeCall{callStart, callView}, full[1:]...)
	cases := []struct {
		name      string
		fail      testkit.FakeOp
		selectErr bool
		syncErr   bool
		endAuth   bool
		calls     []testkit.FakeCall
		state     string
	}{
		{name: "completed cycle", calls: full, state: core.ConnectorStateDegraded},
		{name: "failed start", fail: testkit.FakeOpStartCycle, calls: []testkit.FakeCall{callStart}, state: string(ingest.ClassSourceUnavailable)},
		{name: "failed listing", fail: testkit.FakeOpConversations, calls: []testkit.FakeCall{callStart, callView, callConvs, callEnd}, state: string(ingest.ClassSourceUnavailable)},
		{name: "failed selection read", selectErr: true, calls: []testkit.FakeCall{callStart, callEnd}, state: string(ingest.ClassInternal)},
		{name: "failed core listing", syncErr: true, calls: []testkit.FakeCall{callStart, callView, callConvs, callEnd}, state: string(ingest.ClassMalformedSource)},
		{name: "failed posters", fail: testkit.FakeOpPosters, calls: full, state: string(ingest.ClassSourceUnavailable)},
		{name: "failed end", fail: testkit.FakeOpEndCycle, calls: full, state: string(ingest.ClassSourceUnavailable)},
		{name: "failed listing then auth at end", fail: testkit.FakeOpConversations, endAuth: true,
			calls: []testkit.FakeCall{callStart, callView, callConvs, callEnd}, state: string(ingest.ClassAuth)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			initial := ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}
			fake := testkit.NewFakeSelectingConnector(testkit.WithFakeCredentialReports(initial))
			seedTwoConversations(fake.FakeConnector)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
			if _, err := fake.BindTenant(t.Context(), "cycle-tenant"); err != nil {
				t.Fatal(err)
			}
			tenant := &store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: "cycle-tenant", BoundAt: rig.Clock.Now()}
			goodAt := caughtUp(t, rig, r, fake.FakeConnector)
			before := health(t, r.Instance())
			prior := recordedCredentials(t, rig, testkit.ContractInstance)
			final := []ingest.CredentialReport{
				{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateMissingScope, NativePosterID: userA, NeededScope: "channels:history"},
				{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK, NativePosterID: userB},
			}
			want := []store.ConnectorCredential{
				{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateMissingScope, PosterID: testkit.ContractPosterID, NeededScope: "channels:history"},
				{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK, PosterID: testkit.ContractPosterIDOther},
			}
			if tc.fail != "" {
				fake.SetError(tc.fail, "", sourceDown)
			}
			if tc.endAuth {
				fake.SetError(testkit.FakeOpEndCycle, "", auth)
			}
			if tc.selectErr {
				execSQL(t, rig, `ALTER TABLE memberships RENAME TO memberships_hidden_by_test`)
			}
			if tc.syncErr {
				fake.SetConversations(testkit.FakeConversation(""))
			}
			last := tc.calls[len(tc.calls)-1].Op
			fake.SetCallHook(func(c testkit.FakeCall) {
				if c.Op != last {
					return
				}
				if tc.selectErr {
					execSQL(t, rig, `ALTER TABLE memberships_hidden_by_test RENAME TO memberships`)
				}
				assertRecordedCredentials(t, rig, prior)
				if got := recordedTenant(t, rig, testkit.ContractInstance); !reflect.DeepEqual(got, tenant) {
					t.Fatal("Tenant changed before cycle finalization")
				}
				if got := health(t, r.Instance()); !reflect.DeepEqual(got, before) {
					t.Fatalf("health written before finalization: %+v, want %+v", got, before)
				}
				fake.SetCredentialReports(final...)
			})
			rep := r.Cycle(context.Background())
			assertRecordedCredentials(t, rig, want)
			if got := recordedTenant(t, rig, testkit.ContractInstance); !reflect.DeepEqual(got, tenant) {
				t.Fatal("cycle health write changed the Tenant")
			}
			wantCalls := append(append([]testkit.FakeCall(nil), tc.calls...), callCredentials)
			if got := fake.TakeCalls(); !reflect.DeepEqual(got, wantCalls) {
				t.Fatalf("calls = %+v, want %+v", got, wantCalls)
			}
			if !rep.CredentialsTaken || !reflect.DeepEqual(rep.Credentials, final) {
				t.Fatalf("cycle reports = %+v (taken %v), want %+v", rep.Credentials, rep.CredentialsTaken, final)
			}
			h := health(t, r.Instance())
			wantSuccess := goodAt
			if tc.state == core.ConnectorStateDegraded {
				wantSuccess = rig.Clock.Now()
				if rep.InstanceError != nil || h.ErrorDetail != "" {
					t.Fatalf("degraded cycle: error %v, detail %q; want neither", rep.InstanceError, h.ErrorDetail)
				}
			} else if rep.InstanceError == nil {
				t.Fatal("failed cycle has no instance error")
			}
			if h.State != tc.state || rep.State != tc.state || !h.LastSuccessfulCycleAt.Equal(wantSuccess) {
				t.Fatalf("health = %+v, report state = %q; want %q, last success %v", h, rep.State, tc.state, wantSuccess)
			}
		})
	}
}

// assertSnapshots fails unless every conversation in failed has a
// failed snapshot attempt made now (stored to the second) with class,
// every other one of A and B a successful attempt, and both keep their
// one membership row.
func assertSnapshots(t *testing.T, rig *testkit.ConnectorRig, ci *core.ConnectorInstance, failed []string, class ingest.ErrorClass) {
	t.Helper()
	now := rig.Clock.Now().Truncate(time.Second)
	isFailed := map[string]bool{}
	for _, c := range failed {
		isFailed[c] = true
	}
	for conv, member := range map[string]string{convA: userA, convB: userB} {
		snap, ok, err := ci.MembershipSnapshot(context.Background(), conv)
		if err != nil || !ok {
			t.Fatalf("snapshot of %s: ok %v, err %v", conv, ok, err)
		}
		if isFailed[conv] {
			if snap.LastAttemptOK || snap.LastErrorClass != string(class) || !snap.LastAttemptAt.Equal(now) {
				t.Fatalf("snapshot of %s = %+v, want a failed attempt with %q at %v", conv, snap, class, now)
			}
		} else if !snap.LastAttemptOK {
			t.Fatalf("snapshot of %s = %+v, want ok", conv, snap)
		}
		if got := testkit.MemberRows(t, ci, conv); !reflect.DeepEqual(got, map[string]bool{member: true}) {
			t.Fatalf("rows of %s = %v, want the stored row unchanged", conv, got)
		}
	}
}

// assertQueryable fails unless the instance holds want items and the
// seeded text is found lexically.
func assertQueryable(t *testing.T, rig *testkit.ConnectorRig, want int64) {
	t.Helper()
	if n := countItems(t, rig, testkit.ContractInstance); n != want {
		t.Fatalf("stored items = %d, want %d", n, want)
	}
	hits, err := rig.Handle.Store.LexicalSearch(context.Background(), testkit.ContractTextTokenOriginal, store.ListFilter{Source: testkit.ContractInstance}, 0)
	if err != nil || len(hits) != 2 {
		t.Fatalf("lexical hits = %d (err %v), want the 2 seeded messages", len(hits), err)
	}
}

// TestCycle_AuthFailureStopsTheRestOfTheCycle: a ClassAuth failure from
// any call (instance-wide or one conversation's, also after an earlier
// instance-wide failure of another class) is the cycle's instance error
// and ends its work: no further membership, poster, poll or backfill
// call (the call log pins it; EndCycle still closes the cycle), the
// conversations not refreshed get a failed snapshot attempt with their
// rows unchanged, health is auth with the connector's detail and no new
// successful cycle, the ingest path is not operational, what was stored
// stays queryable, and the next cycle calls nothing. Another instance
// is untouched.
func TestCycle_AuthFailureStopsTheRestOfTheCycle(t *testing.T) {
	head := []testkit.FakeCall{callStart, callConvs, callMember(convA), callMember(convB), callAll(userA, userB)}
	with := func(calls ...testkit.FakeCall) []testkit.FakeCall {
		return append(append([]testkit.FakeCall(nil), head...), calls...)
	}
	cases := []struct {
		name   string
		inject func(f *testkit.FakeConnector, cause error)
		calls  []testkit.FakeCall
		// failed are the conversations whose snapshot attempt failed.
		failed []string
		// items stored once the cycle ends; the cursors move only when
		// the new messages are stored.
		items int64
	}{
		{"StartCycle", func(f *testkit.FakeConnector, e error) { f.SetError(testkit.FakeOpStartCycle, "", e) },
			[]testkit.FakeCall{callStart}, []string{convA, convB}, 2},
		{"Conversations", func(f *testkit.FakeConnector, e error) { f.SetError(testkit.FakeOpConversations, "", e) },
			[]testkit.FakeCall{callStart, callConvs, callEnd}, []string{convA, convB}, 2},
		{"Membership of the first conversation", func(f *testkit.FakeConnector, e error) { f.SetError(testkit.FakeOpMembership, convA, e) },
			[]testkit.FakeCall{callStart, callConvs, callMember(convA), callEnd}, []string{convA, convB}, 2},
		{"Posters", func(f *testkit.FakeConnector, e error) { f.SetError(testkit.FakeOpPosters, "", e) },
			with(callEnd), nil, 2},
		{"Fetch of the first conversation", func(f *testkit.FakeConnector, e error) { f.SetError(testkit.FakeOpFetch, convA, e) },
			with(callFetch(convA, 1), callEnd), nil, 2},
		{"Fetch after an instance-wide failure of another class", func(f *testkit.FakeConnector, e error) {
			f.SetError(testkit.FakeOpPosters, "", ingest.NewError(ingest.ClassSourceUnavailable, "test: posters down"))
			f.SetError(testkit.FakeOpFetch, convA, e)
		}, with(callFetch(convA, 1), callEnd), nil, 2},
		{"EndCycle: the work already done stands", func(f *testkit.FakeConnector, e error) { f.SetError(testkit.FakeOpEndCycle, "", e) },
			fullCycleCalls(1), nil, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rig := testkit.NewConnectorRig(t)
			failing, healthy := testkit.NewFakeConnector(), testkit.NewFakeConnector()
			seedTwoConversations(failing)
			seedTwoConversations(healthy)
			settings := connector.Settings{BackfillBudget: time.Hour}
			r := newRunner(t, rig, testkit.ContractInstance, failing, settings)
			rOK := newRunner(t, rig, testkit.ContractInstanceOther, healthy, settings)
			ci := r.Instance()
			goodAt := caughtUp(t, rig, r, failing)
			r2 := rOK.Cycle(ctx)
			appendMessages(healthy, convA, userA, 3, 1)
			appendMessages(healthy, convB, userB, 4, 1)

			cause := authFailure("test: credentials refused")
			tc.inject(failing, cause)
			reps := connector.CycleAll(ctx, r, rOK)
			rep := reps[0]

			if got := failing.TakeCalls(); !reflect.DeepEqual(got, tc.calls) {
				t.Fatalf("calls\n got: %+v\nwant: %+v", got, tc.calls)
			}
			if !errors.Is(rep.InstanceError, cause) || !rep.Aborted || rep.AuthWaiting || rep.State != string(ingest.ClassAuth) {
				t.Fatalf("report: error %v, aborted %v, waiting %v, state %q; want the auth failure, aborted, not waiting, auth",
					rep.InstanceError, rep.Aborted, rep.AuthWaiting, rep.State)
			}
			h := health(t, ci)
			if h.State != string(ingest.ClassAuth) || h.ErrorDetail != cause.HealthDetail() || !h.LastSuccessfulCycleAt.Equal(goodAt) {
				t.Fatalf("health = %+v, want auth with %q and the last success still at %v", h, cause.HealthDetail(), goodAt)
			}
			assertSnapshots(t, rig, ci, tc.failed, ingest.ClassAuth)
			assertQueryable(t, rig, tc.items)
			if tc.items == 2 {
				for _, conv := range []string{convA, convB} {
					if st := ingestState(t, ci, conv); st.Cursor != testkit.FakeCursor(1) {
						t.Fatalf("cursor of %s = %q, want it left at %q", conv, st.Cursor, testkit.FakeCursor(1))
					}
				}
			}
			if got, want := ingestPath(t, rig, ci), (availability.PathStatus{State: availability.StateNotOperational,
				Reason: availability.FormatConnectorAuthReason(testkit.ContractInstance)}); got != want {
				t.Fatalf("ingest path = %+v, want %+v", got, want)
			}

			// The other instance carried on.
			if reps[1].State != core.ConnectorStateOK || reps[1].InstanceError != nil || r2.State != core.ConnectorStateOK ||
				countItems(t, rig, testkit.ContractInstanceOther) != 4 {
				t.Fatalf("other instance: state %q, items %d; want ok with 4", reps[1].State, countItems(t, rig, testkit.ContractInstanceOther))
			}

			// Blocked: the next cycle calls nothing.
			if rep := r.Cycle(ctx); !rep.AuthWaiting || len(failing.TakeCalls()) != 0 {
				t.Fatalf("next cycle: waiting %v; want it waiting with no connector call", rep.AuthWaiting)
			}
		})
	}
}

// authStep is one cycle of an instance blocked on auth since base: the
// clock is moved to base+at (and before runs) before the cycle.
type authStep struct {
	name        string
	at          time.Duration
	before      func()
	calls       []testkit.FakeCall
	state       string
	detail      string
	waiting     bool
	retried     bool
	credentials []store.ConnectorCredential // nil: this case does not script reports
}

// runAuthSteps runs steps on an instance blocked since base and checks
// each cycle's calls, report and health. While the instance waits it
// also checks the failed snapshot attempts (rows unchanged), the stored
// data and the ingest path; once a cycle completes it checks that the
// new messages were stored exactly once from the stored cursors and the
// ingest path is operational again. goodAt is the last successful cycle
// before the block.
func runAuthSteps(t *testing.T, rig *testkit.ConnectorRig, r *connector.Runner, f *testkit.FakeConnector, base, goodAt time.Time, steps []authStep) {
	t.Helper()
	ctx := context.Background()
	ci := r.Instance()
	for _, s := range steps {
		rig.Clock.Advance(base.Add(s.at).Sub(rig.Clock.Now()))
		if s.before != nil {
			s.before()
		}
		rep := r.Cycle(ctx)
		if got := f.TakeCalls(); !reflect.DeepEqual(got, s.calls) {
			t.Fatalf("%s: calls\n got: %+v\nwant: %+v", s.name, got, s.calls)
		}
		h := health(t, ci)
		if s.credentials != nil {
			assertRecordedCredentials(t, rig, s.credentials)
			if rep.CredentialsTaken != (len(s.calls) > 0) {
				t.Fatalf("%s: reports taken = %v; want sampling exactly when a connector call ran", s.name, rep.CredentialsTaken)
			}
		}
		if rep.AuthWaiting != s.waiting || rep.AuthRetried != s.retried || rep.State != s.state || h.State != s.state || h.ErrorDetail != s.detail {
			t.Fatalf("%s: report waiting %v, retried %v, state %q; health (%q, %q); want waiting %v, retried %v, state %q with %q",
				s.name, rep.AuthWaiting, rep.AuthRetried, rep.State, h.State, h.ErrorDetail, s.waiting, s.retried, s.state, s.detail)
		}
		if s.state != core.ConnectorStateOK {
			if !h.LastSuccessfulCycleAt.Equal(goodAt) {
				t.Fatalf("%s: last successful cycle %v, want %v", s.name, h.LastSuccessfulCycleAt, goodAt)
			}
			if s.waiting {
				assertSnapshots(t, rig, ci, []string{convA, convB}, ingest.ErrorClass(s.state))
			}
			assertQueryable(t, rig, 2)
			if got := ingestPath(t, rig, ci); got.State != availability.StateNotOperational {
				t.Fatalf("%s: ingest path %+v, want not operational", s.name, got)
			}
			continue
		}
		if rep.Messages[core.MessageCreated] != 2 || rep.Messages[core.MessageUnchanged] != 0 || !h.LastSuccessfulCycleAt.Equal(rig.Clock.Now()) {
			t.Fatalf("%s: outcomes %v, last success %v; want the 2 new messages created once, stamped now", s.name, rep.Messages, h.LastSuccessfulCycleAt)
		}
		assertSnapshots(t, rig, ci, nil, "")
		assertQueryable(t, rig, 4)
		if got := ingestPath(t, rig, ci); got != operational {
			t.Fatalf("%s: ingest path %+v, want operational", s.name, got)
		}
		return
	}
	t.Fatalf("no step recovered")
}

// TestCycle_AuthRetryAtMostOncePerInterval: an instance blocked on auth
// calls nothing until ingest.AuthRetryInterval has passed on the core clock
// since the last attempt (one nanosecond earlier still nothing), then
// calls Reauthenticate exactly once. A refused retry waits a whole
// interval again and health shows that attempt's class and detail,
// whatever it is; a retry that succeeds runs the cycle at once from the
// stored cursors.
func TestCycle_AuthRetryAtMostOncePerInterval(t *testing.T) {
	const every = ingest.AuthRetryInterval
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeReauthConnector()
	seedTwoConversations(fake.FakeConnector)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	goodAt := caughtUp(t, rig, r, fake.FakeConnector)

	first := authFailure("test: credentials refused")
	initial := ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth}
	attempt := ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateMissingScope, NeededScope: "channels:history"}
	recovered := ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}
	fake.SetCredentialReports(initial)
	fake.SetError(testkit.FakeOpStartCycle, "", first)
	base := rig.Clock.Now()
	r.Cycle(context.Background())
	initialRows := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth}}
	refusedRows := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateMissingScope, NeededScope: "channels:history"}}
	downRows := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateSourceUnavailable}}
	recoveredRows := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}}
	assertRecordedCredentials(t, rig, initialRows)
	fake.TakeCalls()
	// A call-free wait must ignore even a changed reporter. A successful
	// reauthentication must likewise wait for EndCycle's final report.
	fake.SetCredentialReports(recovered)
	fake.SetCallHook(func(c testkit.FakeCall) {
		switch c.Op {
		case testkit.FakeOpReauthenticate:
			fake.SetCredentialReports(attempt)
		case testkit.FakeOpEndCycle:
			fake.SetCredentialReports(recovered)
		}
	})
	fake.SetError(testkit.FakeOpStartCycle, "", nil) // the source would now accept: only a retry may find out
	refused := authFailure("test: credentials refused again")
	fake.SetError(testkit.FakeOpReauthenticate, "", refused)
	down := ingest.NewError(ingest.ClassSourceUnavailable, "test: source down")
	reauth := []testkit.FakeCall{{Op: testkit.FakeOpReauthenticate}}
	refusedCalls := append(append([]testkit.FakeCall(nil), reauth...), callCredentials)
	auth := string(ingest.ClassAuth)

	runAuthSteps(t, rig, r, fake.FakeConnector, base, goodAt, []authStep{
		{name: "at once: waits, calls nothing", at: 0, state: auth, detail: first.HealthDetail(), waiting: true, credentials: initialRows},
		{name: "just before the interval", at: every - time.Nanosecond, state: auth, detail: first.HealthDetail(), waiting: true, credentials: initialRows},
		{name: "at the interval: one retry, refused", at: every, calls: refusedCalls, state: auth, detail: refused.HealthDetail(), waiting: true, retried: true, credentials: refusedRows},
		{name: "a refused retry waits a whole interval again", at: 2*every - time.Nanosecond, state: auth, detail: refused.HealthDetail(), waiting: true, credentials: refusedRows},
		{name: "a retry failing with another class shows that class", at: 2 * every,
			before: func() {
				fake.SetError(testkit.FakeOpReauthenticate, "", down)
				attempt = ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateSourceUnavailable}
			},
			calls: refusedCalls, state: string(ingest.ClassSourceUnavailable), detail: down.HealthDetail(), waiting: true, retried: true, credentials: downRows},
		{name: "still waiting on that class", at: 3*every - time.Nanosecond, state: string(ingest.ClassSourceUnavailable), detail: down.HealthDetail(), waiting: true, credentials: downRows},
		{name: "the retry succeeds: the cycle runs at once from the stored cursors", at: 3 * every,
			before: func() { fake.SetError(testkit.FakeOpReauthenticate, "", nil) },
			calls:  append(append(reauth, fullCycleCalls(1)...), callCredentials), state: core.ConnectorStateOK, retried: true, credentials: recoveredRows},
	})

	// Recovered: the next cycle is an ordinary one, with no retry.
	if rep := r.Cycle(context.Background()); rep.AuthRetried || rep.AuthWaiting || !reflect.DeepEqual(fake.TakeCalls(), append(fullCycleCalls(2), callCredentials)) {
		t.Fatalf("cycle after recovery: retried %v, waiting %v; want an ordinary full cycle", rep.AuthRetried, rep.AuthWaiting)
	}
}

// TestCycle_AuthRetryWithoutReauthenticatorIsAFullCycle: for a connector
// without ingest.Reauthenticator the retry, at the same pace, is a full
// cycle; one that meets auth again blocks for another interval, and one
// that succeeds stores what arrived meanwhile once.
func TestCycle_AuthRetryWithoutReauthenticatorIsAFullCycle(t *testing.T) {
	const every = ingest.AuthRetryInterval
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	seedTwoConversations(fake)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	goodAt := caughtUp(t, rig, r, fake)

	cause := authFailure("test: credentials refused")
	final := ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth}
	fake.SetCallHook(func(c testkit.FakeCall) {
		if c.Op == testkit.FakeOpEndCycle {
			fake.SetCredentialReports(final)
		}
	})
	fake.SetError(testkit.FakeOpMembership, convA, cause)
	base := rig.Clock.Now()
	r.Cycle(context.Background())
	authRows := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth}}
	assertRecordedCredentials(t, rig, authRows)
	fake.TakeCalls()
	auth := string(ingest.ClassAuth)

	runAuthSteps(t, rig, r, fake, base, goodAt, []authStep{
		{name: "just before the interval", at: every - time.Nanosecond, state: auth, detail: cause.HealthDetail(), waiting: true, credentials: authRows},
		{name: "at the interval: a full cycle, refused again", at: every,
			calls: []testkit.FakeCall{callStart, callConvs, callMember(convA), callEnd, callCredentials}, state: auth, detail: cause.HealthDetail(), retried: true, credentials: authRows},
		{name: "blocked for another interval", at: 2*every - time.Nanosecond, state: auth, detail: cause.HealthDetail(), waiting: true, credentials: authRows},
		{name: "the full-cycle retry succeeds", at: 2 * every,
			before: func() {
				fake.SetError(testkit.FakeOpMembership, convA, nil)
				final = ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}
			},
			calls: append(fullCycleCalls(1), callCredentials), state: core.ConnectorStateOK, retried: true,
			credentials: []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}}},
	})
}

// TestCycle_RateLimitIsMarkedAtOnceAndClearedByAnUnlimitedCycle: the
// connector's first rate-limit report of a cycle records the limit in
// health at once (state rate_limited with the limit's detail, the flag
// set, the last successful cycle unchanged), so status shows it while
// the connector waits. The cycle still succeeds and the ingest path
// stays operational; a cycle that meets a limit again keeps it, and the
// first cycle with none clears both state and flag. Marks keep the prior
// Credentials and Tenant; final health replaces only the Credentials.
func TestCycle_RateLimitIsMarkedAtOnceAndClearedByAnUnlimitedCycle(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector(testkit.WithFakeCredentialReports(ingest.CredentialReport{
		Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, NativePosterID: userA,
	}))
	seedTwoConversations(fake)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	ci := r.Instance()
	if _, err := fake.BindTenant(t.Context(), "rate-limit-tenant"); err != nil {
		t.Fatal(err)
	}
	tenant := &store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: "rate-limit-tenant", BoundAt: rig.Clock.Now()}
	goodAt := caughtUp(t, rig, r, fake)

	// A real pending refusal must survive the immediate MarkRateLimited write,
	// not merely a terminal marker. This non-opted-in runner leaves it alone.
	observeRunnerPurge(t, rig)
	if _, err := ci.EnsurePurge(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := ci.SyncConversations(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	purge, err := ci.FixPurge(t.Context(), nil)
	if err != nil || purge.State != core.ConnectorPurgePending || purge.RefusedPopulationSize != 2 {
		t.Fatalf("seed refusal: %+v %v", purge, err)
	}
	if err := ci.SyncConversations(t.Context(), []ingest.Conversation{testkit.FakeConversation(convA), testkit.FakeConversation(convB)}); err != nil {
		t.Fatal(err)
	}
	checkPurge := func() {
		if runnerPurge(t, ci) != purge {
			t.Fatal("rate-limit health write changed pending refusal")
		}
		requirePurgeRefs(t, rig, true, convA, convB)
		requirePurgeRefs(t, rig, false)
	}

	limit := &ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: 30 * time.Second}
	var mid *core.ConnectorHealth
	var prior []store.ConnectorCredential
	observed := 0
	fake.SetCallHook(func(c testkit.FakeCall) {
		if (c.Op == testkit.FakeOpMembership && c.ConversationID == convB) || c.Op == testkit.FakeOpEndCycle {
			checkPurge()
			assertRecordedCredentials(t, rig, prior)
			if got := recordedTenant(t, rig, testkit.ContractInstance); !reflect.DeepEqual(got, tenant) {
				t.Fatal("mid-cycle rate-limit mark changed the Tenant")
			}
			observed++
		}
		if c.Op == testkit.FakeOpMembership && c.ConversationID == convB {
			h := health(t, ci)
			mid = &h
		}
	})
	limited := core.ConnectorHealth{Instance: testkit.ContractInstance, State: string(ingest.ClassRateLimited),
		ErrorDetail: limit.HealthDetail(), RateLimited: true}
	steps := []struct {
		name    string
		limit   *ingest.Error
		wantMid *core.ConnectorHealth // health during the cycle, after A's membership read
		want    core.ConnectorHealth  // times filled in below
	}{
		{"limited mid-cycle", limit, &limited, limited},
		{"limited again: kept", limit, &limited, limited},
		{"no limit: cleared", nil, nil, core.ConnectorHealth{Instance: testkit.ContractInstance, State: core.ConnectorStateOK}},
	}
	lastOK := goodAt
	for _, s := range steps {
		prior = recordedCredentials(t, rig, testkit.ContractInstance)
		observed = 0
		report := ingest.CredentialReport{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateRateLimited, NativePosterID: userB}
		row := store.ConnectorCredential{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateRateLimited, PosterID: testkit.ContractPosterIDOther}
		if s.limit == nil {
			report = ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}
			row = store.ConnectorCredential{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}
		}
		fake.SetCredentialReports(report)
		fake.SetRateLimit(testkit.FakeOpMembership, convA, s.limit)
		mid = nil
		before := health(t, ci)
		rep := r.Cycle(ctx)
		if observed != 2 {
			t.Fatalf("%s: report-preservation observations = %d, want after the mark and before finalization", s.name, observed)
		}
		assertRecordedCredentials(t, rig, []store.ConnectorCredential{row})
		checkPurge()
		if got := recordedTenant(t, rig, testkit.ContractInstance); !reflect.DeepEqual(got, tenant) {
			t.Fatal("final health after rate-limit mark changed the Tenant")
		}
		if s.wantMid != nil {
			if mid == nil {
				t.Fatalf("%s: no mid-cycle read", s.name)
			}
			want := *s.wantMid
			want.LastSuccessfulCycleAt, want.LastFullPosterRefreshAt = lastOK, before.LastFullPosterRefreshAt
			if !reflect.DeepEqual(*mid, want) {
				t.Fatalf("%s: health mid-cycle = %+v, want %+v", s.name, *mid, want)
			}
		} else if mid != nil && mid.RateLimited != before.RateLimited {
			t.Fatalf("%s: health mid-cycle %+v changed the flag with no limit met", s.name, *mid)
		}
		lastOK = rig.Clock.Now()
		want := s.want
		want.LastSuccessfulCycleAt, want.LastFullPosterRefreshAt = lastOK, lastOK
		if got := health(t, ci); !reflect.DeepEqual(got, want) || rep.State != want.State || rep.RateLimited != want.RateLimited {
			t.Fatalf("%s: health after the cycle = %+v (report state %q, limited %v), want %+v", s.name, got, rep.State, rep.RateLimited, want)
		}
		if got := ingestPath(t, rig, ci); got != operational {
			t.Fatalf("%s: ingest path %+v, want operational", s.name, got)
		}
		rig.Clock.Advance(time.Minute)
	}
	rig.Restart(t)
	observeRunnerPurge(t, rig)
	ci = rig.Instance(t, testkit.ContractInstance)
	checkPurge()
}

// TestCycle_ConversationRateLimitedFailureMarksTheInstanceAtOnce: a
// rate_limited failure of one conversation's call, with no rate-limit
// report from the connector, marks the instance at once through the
// same mid-cycle mark as a report: by the other conversation's next
// call health shows rate_limited with the limit's detail and the flag,
// the last successful cycle unchanged. The failure stays that
// conversation's, the cycle succeeds, and the first cycle with no limit
// clears state and flag.
func TestCycle_ConversationRateLimitedFailureMarksTheInstanceAtOnce(t *testing.T) {
	for _, op := range []testkit.FakeOp{testkit.FakeOpMembership, testkit.FakeOpFetch} {
		t.Run(string(op), func(t *testing.T) {
			ctx := context.Background()
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector()
			seedTwoConversations(fake)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
			ci := r.Instance()
			goodAt := caughtUp(t, rig, r, fake)

			limit := &ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: 30 * time.Second}
			fake.SetError(op, convA, limit)
			var mid *core.ConnectorHealth
			fake.SetCallHook(func(c testkit.FakeCall) {
				if c.Op == op && c.ConversationID == convB {
					h := health(t, ci)
					mid = &h
				}
			})
			rep := r.Cycle(ctx)
			fake.SetCallHook(nil)
			want := core.ConnectorHealth{Instance: testkit.ContractInstance, State: string(ingest.ClassRateLimited),
				ErrorDetail: limit.HealthDetail(), RateLimited: true, LastSuccessfulCycleAt: goodAt, LastFullPosterRefreshAt: goodAt}
			if mid == nil || !reflect.DeepEqual(*mid, want) {
				t.Fatalf("health at B's call = %+v, want %+v (marked before the cycle ends)", mid, want)
			}
			if !errors.Is(rep.ConversationErrors[convA], limit) || rep.ConversationErrors[convB] != nil || rep.InstanceError != nil || !rep.RateLimited {
				t.Fatalf("report: errors %v, instance error %v, limited %v; want A's failure only, limited", rep.ConversationErrors, rep.InstanceError, rep.RateLimited)
			}
			want.LastSuccessfulCycleAt, want.LastFullPosterRefreshAt = rig.Clock.Now(), rig.Clock.Now()
			if got := health(t, ci); !reflect.DeepEqual(got, want) {
				t.Fatalf("health after the cycle = %+v, want %+v", got, want)
			}
			if got := ingestPath(t, rig, ci); got != operational {
				t.Fatalf("ingest path %+v, want operational", got)
			}

			fake.SetError(op, convA, nil)
			rig.Clock.Advance(time.Minute)
			rep = r.Cycle(ctx)
			if h := health(t, ci); h.State != core.ConnectorStateOK || h.RateLimited || h.ErrorDetail != "" || rep.RateLimited {
				t.Fatalf("next cycle: health %+v, report limited %v; want ok, unlimited", h, rep.RateLimited)
			}
		})
	}
}

// TestCycle_RateLimitedFetchMovesNoCursor: a Fetch that fails
// rate_limited stores nothing and leaves that conversation's cursor, so
// the next cycle fetches the same data again (once); the other
// conversation carries on. The failure stays that conversation's error
// and, with or without a rate-limit report, marks the instance rate
// limited (state rate_limited with the limit's detail) in a cycle that
// still succeeds; the next, unlimited cycle clears it.
func TestCycle_RateLimitedFetchMovesNoCursor(t *testing.T) {
	cases := []struct {
		name     string
		reported bool
	}{
		{"reported, then failed", true},
		{"failed with no report", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector()
			seedTwoConversations(fake)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
			ci := r.Instance()
			caughtUp(t, rig, r, fake)

			limit := &ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: time.Minute}
			fake.SetError(testkit.FakeOpFetch, convA, limit)
			if tc.reported {
				fake.SetRateLimit(testkit.FakeOpFetch, convA, limit)
			}
			rep := r.Cycle(ctx)
			h := health(t, ci)
			if !errors.Is(rep.ConversationErrors[convA], limit) || rep.InstanceError != nil || h.State != string(ingest.ClassRateLimited) ||
				h.ErrorDetail != "retry after 1m0s" || !h.RateLimited || !rep.RateLimited || !h.LastSuccessfulCycleAt.Equal(rig.Clock.Now()) {
				t.Fatalf("report: A's error %v, instance error %v, limited %v; health %+v; want A rate limited, state %q with %q, flag set, a successful cycle",
					rep.ConversationErrors[convA], rep.InstanceError, rep.RateLimited, h, ingest.ClassRateLimited, "retry after 1m0s")
			}
			if a, b := ingestState(t, ci, convA), ingestState(t, ci, convB); a.Cursor != testkit.FakeCursor(1) || a.LastErrorClass != string(ingest.ClassRateLimited) ||
				b.Cursor != testkit.FakeCursor(2) {
				t.Fatalf("cursors A %q (error %q), B %q; want A left at %q, B moved on to %q",
					a.Cursor, a.LastErrorClass, b.Cursor, testkit.FakeCursor(1), testkit.FakeCursor(2))
			}
			if n := countItems(t, rig, testkit.ContractInstance); n != 3 {
				t.Fatalf("stored items = %d, want 3 (only B's new message)", n)
			}

			fake.SetError(testkit.FakeOpFetch, convA, nil)
			fake.SetRateLimit(testkit.FakeOpFetch, convA, nil)
			fake.TakeCalls()
			rep = r.Cycle(ctx)
			var fetchA []testkit.FakeCall
			for _, c := range fake.TakeCalls() {
				if c.Op == testkit.FakeOpFetch && c.ConversationID == convA {
					fetchA = append(fetchA, c)
				}
			}
			if !reflect.DeepEqual(fetchA, []testkit.FakeCall{callFetch(convA, 1)}) || rep.Messages[core.MessageCreated] != 1 || rep.Messages[core.MessageUnchanged] != 0 {
				t.Fatalf("next cycle: fetches of A %+v, outcomes %v; want one from %q creating A's message once", fetchA, rep.Messages, testkit.FakeCursor(1))
			}
			if h := health(t, ci); h.State != core.ConnectorStateOK || h.RateLimited || countItems(t, rig, testkit.ContractInstance) != 4 {
				t.Fatalf("next cycle: health %+v, items %d; want ok, unlimited, 4", h, countItems(t, rig, testkit.ContractInstance))
			}
		})
	}
}

// TestCycle_HealthStatePrecedenceKeepsTheRateLimitFlag pins the state a
// cycle records: an instance-wide failure, then degraded, then backfilling,
// then the connector's cycle condition, then rate_limited, then ok. The
// rate-limited flag is the cycle's whatever the state. While
// backfilling outranks a condition, the condition's detail is the
// health detail and the report still carries the condition; once no
// conversation backfills, the condition is the state. A condition is
// not a failure: the cycle is stamped successful and the ingest path
// stays operational. An instance-wide rate_limited failure marks the
// instance like a report.
func TestCycle_HealthStatePrecedenceKeepsTheRateLimitFlag(t *testing.T) {
	failure := ingest.NewError(ingest.ClassSourceUnavailable, "test: source down")
	condition := ingest.NewError(ingest.ClassConversationUnavailable, "test: a configured conversation is unavailable")
	limit := &ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: 30 * time.Second}
	postersLimited := &ingest.Error{Class: ingest.ClassRateLimited, Detail: "test: posters limited"}
	partial := []ingest.CredentialReport{
		{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth},
		{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK},
	}
	cases := []struct {
		name                         string
		failure, condition, reported *ingest.Error
		postersErr                   *ingest.Error
		backfilling                  bool
		want                         *ingest.Error // the state's class and detail; nil: wantState and wantDetail
		wantState, wantDetail        string
		wantFlag, wantSuccess        bool
		credentials                  []ingest.CredentialReport
		noReporter                   bool
	}{
		{name: "an instance-wide failure outranks everything", failure: failure, condition: condition, reported: limit, backfilling: true,
			want: failure, wantFlag: true, credentials: partial},
		{name: "degraded outranks backfill condition and rate limit", condition: condition, reported: limit, backfilling: true,
			wantState: core.ConnectorStateDegraded, wantFlag: true, wantSuccess: true, credentials: partial},
		{name: "degraded alone", wantState: core.ConnectorStateDegraded, wantSuccess: true, credentials: partial},
		{name: "all Credentials failing with the connector's instance error", failure: authFailure("test: no usable reader"), reported: limit,
			want: authFailure("test: no usable reader"), wantFlag: true, credentials: []ingest.CredentialReport{
				{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth},
				{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateMissingScope, NeededScope: "channels:history"},
			}},
		{name: "rate-limited and duplicate Credentials are not Failing", reported: limit, want: limit, wantFlag: true, wantSuccess: true,
			credentials: []ingest.CredentialReport{
				{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateRateLimited},
				{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateDuplicate, DuplicateOf: testkit.SecretsTokenKey},
			}},
		{name: "a request counter without a CredentialReporter", wantState: core.ConnectorStateOK, wantSuccess: true,
			credentials: partial, noReporter: true},
		{name: "backfilling outranks the condition and the limit, keeping the condition's detail", condition: condition, reported: limit,
			backfilling: true, wantState: core.ConnectorStateBackfilling, wantDetail: condition.HealthDetail(), wantFlag: true, wantSuccess: true},
		{name: "with no conversation backfilling the condition outranks the limit", condition: condition, reported: limit,
			want: condition, wantFlag: true, wantSuccess: true},
		{name: "the condition alone", condition: condition, want: condition, wantSuccess: true},
		{name: "backfilling outranks the limit", reported: limit, backfilling: true,
			wantState: core.ConnectorStateBackfilling, wantFlag: true, wantSuccess: true},
		{name: "the limit alone", reported: limit, want: limit, wantFlag: true, wantSuccess: true},
		{name: "an instance-wide rate_limited failure", postersErr: postersLimited, want: postersLimited, wantFlag: true},
		{name: "nothing", wantState: core.ConnectorStateOK, wantSuccess: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector()
			fake.SetConversations(testkit.FakeConversation(convA))
			appendMessages(fake, convA, userA, 1, 1)
			if tc.failure != nil {
				fake.SetError(testkit.FakeOpEndCycle, "", tc.failure)
			}
			if tc.postersErr != nil {
				fake.SetError(testkit.FakeOpPosters, "", tc.postersErr)
			}
			fake.SetCondition(tc.condition)
			fake.SetRateLimit(testkit.FakeOpMembership, convA, tc.reported)
			if tc.credentials != nil {
				fake.SetCredentialReports(tc.credentials...)
			}
			budget := time.Hour
			if tc.backfilling {
				budget = 0
			}
			var conn ingest.Connector = fake
			if tc.noReporter {
				conn = struct {
					ingest.Connector
					ingest.RequestCounter
				}{fake, fake}
			}
			r := newRunner(t, rig, testkit.ContractInstance, conn, connector.Settings{BackfillBudget: budget})
			if err := r.Instance().RecordHealth(context.Background(), core.HealthReport{
				State: string(ingest.ClassInternal), Detail: "test: previous cycle failed",
			}); err != nil {
				t.Fatal(err)
			}
			rep := r.Cycle(context.Background())

			wantState, wantDetail := tc.wantState, tc.wantDetail
			if tc.want != nil {
				wantState, wantDetail = string(ingest.ClassOf(tc.want)), tc.want.HealthDetail()
			}
			h := health(t, r.Instance())
			if h.State != wantState || h.ErrorDetail != wantDetail || h.RateLimited != tc.wantFlag || rep.State != wantState || rep.RateLimited != tc.wantFlag {
				t.Fatalf("health (%q, %q, limited %v), report (%q, limited %v); want (%q, %q, limited %v)",
					h.State, h.ErrorDetail, h.RateLimited, rep.State, rep.RateLimited, wantState, wantDetail, tc.wantFlag)
			}
			wantStamp := time.Time{}
			if tc.wantSuccess {
				wantStamp = rig.Clock.Now()
			}
			if !h.LastSuccessfulCycleAt.Equal(wantStamp) {
				t.Fatalf("last success = %v, want %v", h.LastSuccessfulCycleAt, wantStamp)
			}
			if tc.noReporter && rep.CredentialsTaken {
				t.Fatal("connector without CredentialReporter had reports sampled")
			}
			if tc.noReporter {
				if _, binds := conn.(ingest.TenantBinder); binds {
					t.Fatal("legacy connector unexpectedly implements TenantBinder")
				}
				if len(fake.TakeTenantBindings()) != 0 || recordedTenant(t, rig, testkit.ContractInstance) != nil {
					t.Fatal("connector without TenantBinder bound a Tenant")
				}
			}
			if tc.condition != nil && (!errors.Is(rep.Condition, tc.condition) || (tc.failure == nil && rep.InstanceError != nil)) {
				t.Fatalf("report condition %v, instance error %v; want the condition, not as a failure", rep.Condition, rep.InstanceError)
			}
			if got := ingestPath(t, rig, r.Instance()); (got == operational) != tc.wantSuccess {
				t.Fatalf("ingest path %+v, want operational = %v", got, tc.wantSuccess)
			}
			if wantState == core.ConnectorStateDegraded {
				fake.SetCredentialReports(ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK})
				fake.SetCondition(nil)
				fake.SetRateLimit(testkit.FakeOpMembership, convA, nil)
				rig.Clock.Advance(time.Minute)
				r.Cycle(context.Background())
				wantRecovered := core.ConnectorStateOK
				if tc.backfilling {
					wantRecovered = core.ConnectorStateBackfilling
				}
				if got := health(t, r.Instance()); got.State != wantRecovered || got.ErrorDetail != "" || got.RateLimited || !got.LastSuccessfulCycleAt.Equal(rig.Clock.Now()) {
					t.Fatalf("recovered health = %+v, want %s without detail or limit, stamped now", got, wantRecovered)
				}
				assertRecordedCredentials(t, rig, []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}})
			}
		})
	}
}

// TestCycle_MidCycleRateLimitKeepsAStateThatOutranksIt: the mark a
// rate-limit report writes mid-cycle sets the flag and turns no health
// or ok into rate_limited with the limit's detail; any other recorded
// state (an error, a condition, backfilling) is kept with its detail.
// The last successful cycle is left as it was.
func TestCycle_MidCycleRateLimitKeepsAStateThatOutranksIt(t *testing.T) {
	limit := &ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: 30 * time.Second}
	failure := ingest.NewError(ingest.ClassSourceUnavailable, "test: source down")
	condition := ingest.NewError(ingest.ClassConversationUnavailable, "test: a configured conversation is unavailable")
	cases := []struct {
		name       string
		prior      func(f *testkit.FakeConnector) // nil: no cycle before
		budget     time.Duration
		wantState  string
		wantDetail string
	}{
		{"no health yet", nil, time.Hour, string(ingest.ClassRateLimited), limit.HealthDetail()},
		{"ok", func(*testkit.FakeConnector) {}, time.Hour, string(ingest.ClassRateLimited), limit.HealthDetail()},
		{"backfilling", func(*testkit.FakeConnector) {}, 0, core.ConnectorStateBackfilling, ""},
		{"an error state", func(f *testkit.FakeConnector) { f.SetError(testkit.FakeOpEndCycle, "", failure) },
			time.Hour, string(ingest.ClassSourceUnavailable), failure.HealthDetail()},
		{"a condition", func(f *testkit.FakeConnector) { f.SetCondition(condition) },
			time.Hour, string(ingest.ClassConversationUnavailable), condition.HealthDetail()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector()
			fake.SetConversations(testkit.FakeConversation(convA))
			appendMessages(fake, convA, userA, 1, 1)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: tc.budget})
			ci := r.Instance()
			var before core.ConnectorHealth
			if tc.prior != nil {
				tc.prior(fake)
				r.Cycle(ctx)
				before = health(t, ci)
				rig.Clock.Advance(time.Minute)
			}

			var mid *core.ConnectorHealth
			fake.SetCallHook(func(c testkit.FakeCall) {
				if c.Op == testkit.FakeOpPosters {
					h := health(t, ci)
					mid = &h
				}
			})
			fake.SetRateLimit(testkit.FakeOpMembership, convA, limit)
			r.Cycle(ctx)
			if mid == nil {
				t.Fatalf("no mid-cycle read")
			}
			if mid.State != tc.wantState || mid.ErrorDetail != tc.wantDetail || !mid.RateLimited || !mid.LastSuccessfulCycleAt.Equal(before.LastSuccessfulCycleAt) {
				t.Fatalf("health mid-cycle = %+v, want (%q, %q), limited, last success %v", *mid, tc.wantState, tc.wantDetail, before.LastSuccessfulCycleAt)
			}
		})
	}
}

// execSQL runs one of a test's own statements (a trigger, a table) on
// the rig's database.
func execSQL(t *testing.T, rig *testkit.ConnectorRig, stmt string) {
	t.Helper()
	if _, err := rig.Handle.Store.DB().Exec(stmt); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

func TestCycle_PurgeInterruptedPrefixRecoversBeforeSource(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	records := observeRunnerPurge(t, rig)
	c := testkit.ContractConversationNativeExcluded
	seedPurgeConversations(t, rig, convA, convB, c)
	f := testkit.NewFakeExhaustiveConnector(testkit.WithFakeExhaustiveListing(true))
	f.SetConversations(testkit.FakeConversation(convA))
	r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waited := false
	rig.Handle.Store.SetTopicSleep(func(ctx context.Context, _ time.Duration) error {
		waited = true
		cancel() // after a real committed batch, outside the transaction
		return ctx.Err()
	})
	rep := r.Cycle(ctx)
	if !waited || !rep.Aborted || !errors.Is(rep.InstanceError, context.Canceled) {
		t.Fatalf("interruption: waited=%v report=%+v", waited, rep)
	}
	prefix := runnerPurge(t, r.Instance())
	if prefix.State != core.ConnectorPurgeRunning || prefix.ConversationCount != 2 || prefix.FixedAt.IsZero() || !prefix.CompletedAt.IsZero() {
		t.Fatalf("prefix: %+v", prefix)
	}
	requirePurgeRefs(t, rig, false, c)
	if countItems(t, rig, testkit.ContractInstance) != 2 {
		t.Fatal("interruption did not retain a partially purged population")
	}
	committed := 0
	for _, rec := range records.Records() {
		if rec.Kind == store.TopicTxConnectorPurge && rec.Committed {
			committed++
		}
	}
	if committed != 1 {
		t.Fatalf("committed prefix batches=%d, want 1", committed)
	}
	for _, call := range f.TakeCalls() {
		if call.Op == testkit.FakeOpMembership || call.Op == testkit.FakeOpFetch {
			t.Fatal("cancelled purge reached membership/read work")
		}
	}

	rig.Restart(t)
	observeRunnerPurge(t, rig)
	ci := rig.Instance(t, testkit.ContractInstance)
	if runnerPurge(t, ci) != prefix {
		t.Fatal("reopen lost original count/fix time")
	}
	requirePurgeRefs(t, rig, false, c)
	f = testkit.NewFakeExhaustiveConnector() // no exhaustive evidence in this process
	f.SetConversations(testkit.FakeConversation(convA))
	appendMessages(f.FakeConnector, convA, userA, 1, 1)
	selected := withPurgeSelection(f)
	observed := 0
	f.SetCallHook(func(call testkit.FakeCall) {
		if call.Op == testkit.FakeOpStartCycle || call.Op == testkit.FakeOpUseSelectionView || call.Op == testkit.FakeOpConversations {
			observed++
			p := runnerPurge(t, ci)
			if p.State != core.ConnectorPurgeDone || p.ConversationCount != prefix.ConversationCount || p.FixedAt != prefix.FixedAt {
				t.Fatalf("source before durable recovery: %+v", p)
			}
			requirePurgeRefs(t, rig, false)
			if _, ok := includedFlags(t, ci)[c]; ok {
				t.Fatal("unfinished conversation reached selection/source work")
			}
		}
	})
	requirePurgeCycleOK(t, newRunner(t, rig, testkit.ContractInstance, selected, connector.Settings{BackfillBudget: time.Hour}).Cycle(t.Context()))
	if observed != 3 {
		t.Fatalf("source order observations=%d, want StartCycle, selection and listing", observed)
	}
	views := selected.selector.TakeViews()
	if len(views) != 1 {
		t.Fatalf("selection views=%d", len(views))
	}
	for _, conv := range views[0].Conversations {
		if conv.ID != convA {
			t.Fatal("selection included a purged conversation")
		}
	}
}

// Prepare a durable running set through the production transitions. This is
// used only where the subject is the later auth/recovery branch, not fixing.
func fixRunnerPurge(t *testing.T, ci *core.ConnectorInstance, kept ...string) core.ConnectorPurge {
	t.Helper()
	if _, err := ci.EnsurePurge(t.Context()); err != nil {
		t.Fatal(err)
	}
	var convs []ingest.Conversation
	for _, id := range kept {
		convs = append(convs, testkit.FakeConversation(id))
	}
	if err := ci.SyncConversations(t.Context(), convs); err != nil {
		t.Fatal(err)
	}
	p, err := ci.FixPurge(t.Context(), kept)
	if err != nil || p.State != core.ConnectorPurgeRunning {
		t.Fatalf("fix running: %+v, %v", p, err)
	}
	return p
}

func TestCycle_PurgeRecoveryPrecedesLiveAuthWaitAndRetry(t *testing.T) {
	for _, due := range []bool{false, true} {
		t.Run(map[bool]string{false: "waiting", true: "reauthentication due"}[due], func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			observeRunnerPurge(t, rig)
			seedPurgeConversations(t, rig, convA, convB)
			f := testkit.NewFakeExhaustiveReauthConnector(testkit.WithFakeCredentialReports(ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateAuth}))
			f.SetConversations(testkit.FakeConversation(convA))
			appendMessages(f.FakeConnector, convA, userA, 1, 1)
			f.SetError(testkit.FakeOpStartCycle, "", authFailure("test auth"))
			r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
			if rep := r.Cycle(t.Context()); ingest.ClassOf(rep.InstanceError) != ingest.ClassAuth {
				t.Fatal("failed to enter authBlocked")
			}
			prefix := fixRunnerPurge(t, r.Instance(), convA)
			prior := recordedCredentials(t, rig, testkit.ContractInstance)
			f.TakeCalls()
			f.SetError(testkit.FakeOpStartCycle, "", nil)
			f.SetCredentialReports(ingest.CredentialReport{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK})
			if due {
				rig.Clock.Advance(ingest.AuthRetryInterval)
			}
			f.SetCallHook(func(call testkit.FakeCall) {
				if p := runnerPurge(t, r.Instance()); p.State != core.ConnectorPurgeDone || p.FixedAt != prefix.FixedAt {
					t.Fatalf("call %s preceded recovery: %+v", call.Op, p)
				}
			})
			rep := r.Cycle(t.Context()) // same live runner, no restart of authBlocked
			if p := runnerPurge(t, r.Instance()); p.State != core.ConnectorPurgeDone {
				t.Fatalf("auth branch skipped recovery: %+v", p)
			}
			if _, exists := includedFlags(t, r.Instance())[convB]; exists {
				t.Fatal("waitAuth resurrected a purged conversation")
			}
			if _, ok, err := r.Instance().MembershipSnapshot(t.Context(), convB); err != nil || ok {
				t.Fatalf("waitAuth recreated a purged snapshot: %v %v", ok, err)
			}
			calls := f.TakeCalls()
			if !due {
				if !rep.AuthWaiting || rep.AuthRetried || rep.CredentialsTaken || len(calls) != 0 {
					t.Fatalf("auth wait made calls or sampled reports: %+v, %+v", rep, calls)
				}
				assertRecordedCredentials(t, rig, prior)
			} else {
				requirePurgeCycleOK(t, rep)
				if !rep.AuthRetried || len(calls) == 0 || calls[0].Op != testkit.FakeOpReauthenticate {
					t.Fatalf("due branch did not reauthenticate: %+v", calls)
				}
			}
		})
	}
}

func TestCycle_PurgeStoreFailuresStopWorkAndRetry(t *testing.T) {
	for _, tc := range []struct {
		name, trigger              string
		running, complete, endAuth bool
	}{
		{name: "initialize", trigger: `BEFORE INSERT ON connector_purge_population`},
		{name: "fix", trigger: `BEFORE INSERT ON connector_purge_conversations`},
		{name: "refuse", trigger: `BEFORE UPDATE ON connector_purges WHEN NEW.refused_at IS NOT NULL`},
		{name: "delete", trigger: `BEFORE DELETE ON items`, running: true},
		{name: "delete then auth at EndCycle", trigger: `BEFORE DELETE ON items`, running: true, endAuth: true},
		{name: "completion gap", trigger: `BEFORE UPDATE ON connector_purges WHEN NEW.state = 'done'`, running: true, complete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			observeRunnerPurge(t, rig)
			seedPurgeConversations(t, rig, convA, convB)
			f := testkit.NewFakeExhaustiveConnector(testkit.WithFakeExhaustiveListing(true), testkit.WithFakeCredentialReports(ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}))
			f.SetConversations(testkit.FakeConversation(convA))
			appendMessages(f.FakeConnector, convA, userA, 1, 1)
			if tc.name == "refuse" {
				f.SetConversations(testkit.FakeConversation(testkit.ContractConversationNativeExcluded))
			}
			r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
			ci := r.Instance()
			beforeA, _, err := ci.MembershipSnapshot(t.Context(), convA)
			if err != nil {
				t.Fatal(err)
			}
			beforeB, _, err := ci.MembershipSnapshot(t.Context(), convB)
			if err != nil {
				t.Fatal(err)
			}
			prior := []store.ConnectorCredential{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}}
			if err := rig.Handle.Store.UpdateConnectorHealth(t.Context(), ci.Name(), store.HealthUpdate{State: "ok", ReplaceCredentials: true, Credentials: prior}); err != nil {
				t.Fatal(err)
			}
			execSQL(t, rig, `CREATE TRIGGER block_purge `+tc.trigger+` BEGIN SELECT RAISE(ABORT, 'test purge failure'); END`)
			f.SetCallHook(func(call testkit.FakeCall) {
				if call.Op == testkit.FakeOpEndCycle {
					f.SetCredentialReports(ingest.CredentialReport{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK})
				}
			})
			if tc.endAuth {
				f.SetError(testkit.FakeOpEndCycle, "", authFailure("test end auth"))
			}
			f.AddRequests(testkit.SecretsTokenKey, "purge-flush", rig.Clock.Now(), 1)
			rep := r.Cycle(t.Context())
			wantClass := ingest.ClassInternal
			if !rep.Aborted || rep.InstanceError == nil || ingest.ClassOf(rep.InstanceError) != wantClass || rep.State != string(wantClass) {
				t.Fatalf("failure report: %+v", rep)
			}
			if h := health(t, ci); h.State != string(wantClass) {
				t.Fatalf("purge failure health: %+v, want internal even after EndCycle auth", h)
			}
			calls := f.TakeCalls()
			for _, call := range calls {
				if call.Op == testkit.FakeOpMembership || call.Op == testkit.FakeOpPosters || call.Op == testkit.FakeOpFetch {
					t.Fatalf("purge failure continued with %s", call.Op)
				}
			}
			if got, ok, err := ci.MembershipSnapshot(t.Context(), convA); err != nil || !ok || got != beforeA {
				t.Fatal("purge abort changed a retained membership snapshot")
			}
			gotB, okB, err := ci.MembershipSnapshot(t.Context(), convB)
			if err != nil || okB == tc.complete || (!tc.complete && gotB != beforeB) {
				t.Fatal("purge cleanup changed or resurrected unfinished membership")
			}
			if tc.name == "initialize" {
				if _, exists, err := ci.Purge(t.Context()); err != nil || exists || len(calls) != 0 || rep.CredentialsTaken {
					t.Fatal("failed initialization left a record or called the connector")
				}
				assertRecordedCredentials(t, rig, prior)
			} else {
				assertRecordedCredentials(t, rig, []store.ConnectorCredential{{Credential: testkit.SecretsTokenKeyOther, State: ingest.CredentialStateOK}})
				if !rep.CredentialsTaken || len(calls) < 2 || calls[len(calls)-2].Op != testkit.FakeOpEndCycle || calls[len(calls)-1].Op != testkit.FakeOpCredentialReports {
					t.Fatal("purge abort did not sample after final connector call")
				}
			}
			assertStoredCounts(t, "purge failure", ci, map[requestCountKey]requestFigures{{testkit.SecretsTokenKey, "purge-flush"}: {1, 1}})
			var running core.ConnectorPurge
			if tc.running {
				running = runnerPurge(t, ci)
				if running.State != core.ConnectorPurgeRunning || running.ConversationCount != 1 {
					t.Fatalf("failure lost running purge: %+v", running)
				}
				if tc.complete {
					requirePurgeRefs(t, rig, false)
				} else {
					requirePurgeRefs(t, rig, false, convB)
				}
				// Recovery-only failure makes no source call, even with authBlocked.
				prior = recordedCredentials(t, rig, ci.Name())
				rep = r.Cycle(t.Context())
				if rep.State != string(ingest.ClassInternal) || rep.CredentialsTaken || len(f.TakeCalls()) != 0 || runnerPurge(t, ci) != running {
					t.Fatal("failed recovery called source, sampled reports or changed progress")
				}
				assertRecordedCredentials(t, rig, prior)
			}
			execSQL(t, rig, `DROP TRIGGER block_purge`)
			if tc.endAuth {
				// EndCycle auth must still be latched despite the preceding
				// internal report. Before retry is due, recover the purge and
				// then wait on auth without making another connector call.
				f.SetError(testkit.FakeOpEndCycle, "", nil)
				prior = recordedCredentials(t, rig, ci.Name())
				rep = r.Cycle(t.Context())
				if !rep.Aborted || !rep.AuthWaiting || rep.AuthRetried || rep.CredentialsTaken ||
					rep.InstanceError == nil || ingest.ClassOf(rep.InstanceError) != ingest.ClassAuth || rep.State != string(ingest.ClassAuth) {
					t.Fatalf("post-recovery auth wait: %+v", rep)
				}
				if calls := f.TakeCalls(); len(calls) != 0 {
					t.Fatalf("post-recovery auth wait called the connector: %+v", calls)
				}
				p := runnerPurge(t, ci)
				if p.State != core.ConnectorPurgeDone || p.ConversationCount != running.ConversationCount || p.FixedAt != running.FixedAt {
					t.Fatalf("auth wait preceded purge recovery: %+v", p)
				}
				requirePurgeRefs(t, rig, false)
				if _, ok, err := ci.MembershipSnapshot(t.Context(), convB); err != nil || ok {
					t.Fatalf("auth wait recreated the purged membership snapshot: exists=%v, error=%v", ok, err)
				}
				if h := health(t, ci); h.State != string(ingest.ClassAuth) {
					t.Fatalf("post-recovery auth health: %+v", h)
				}
				assertRecordedCredentials(t, rig, prior)
			}
			if tc.complete {
				// Reopen the separate done-commit gap. Recovery must complete it
				// before StartCycle, without executing a redundant delete batch.
				rig.Restart(t)
				recs := observeRunnerPurge(t, rig)
				ci = rig.Instance(t, testkit.ContractInstance)
				f = testkit.NewFakeExhaustiveConnector()
				f.SetConversations(testkit.FakeConversation(convA))
				appendMessages(f.FakeConnector, convA, userA, 1, 1)
				f.SetCallHook(func(call testkit.FakeCall) {
					if runnerPurge(t, ci).State != core.ConnectorPurgeDone {
						t.Fatalf("%s before gap recovery", call.Op)
					}
				})
				r = newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
				requirePurgeCycleOK(t, r.Cycle(t.Context()))
				for _, rec := range recs.Records() {
					if rec.Kind == store.TopicTxConnectorPurge {
						t.Fatal("empty unfinished set ran another deletion batch")
					}
				}
			} else {
				f.SetError(testkit.FakeOpEndCycle, "", nil)
				f.SetConversations(testkit.FakeConversation(convA))
				rig.Clock.Advance(ingest.AuthRetryInterval)
				rep = r.Cycle(t.Context())
				requirePurgeCycleOK(t, rep)
				if tc.endAuth && !rep.AuthRetried {
					t.Fatal("due cycle did not retry the latched authentication failure")
				}
			}
			p := runnerPurge(t, ci)
			if p.State != core.ConnectorPurgeDone || p.ConversationCount != 1 || (tc.running && p.FixedAt != running.FixedAt) {
				t.Fatalf("durable retry failed: %+v", p)
			}
			if countItems(t, rig, testkit.ContractInstance) != 1 {
				t.Fatal("retry did not purge only the missing population conversation")
			}
		})
	}
}

// TestCycle_RefusedRateLimitMarkIsRetriedByTheNextReport: when the
// store refuses the mark of a cycle's first rate-limit report, the
// refusal is logged and records nothing, and the cycle's next report
// writes the mark, so health shows the limit before the cycle ends.
func TestCycle_RefusedRateLimitMarkIsRetriedByTheNextReport(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	seedTwoConversations(fake)
	var log bytes.Buffer
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour}, connector.WithLog(&log))
	ci := r.Instance()
	goodAt := caughtUp(t, rig, r, fake)

	secret := testkit.NewAdminSecret(t)
	refusal := "test: rate-limit mark refused " + secret.Reveal()
	if _, err := rig.Handle.Store.DB().Exec(`CREATE TRIGGER test_refuse_rate_limit_mark BEFORE INSERT ON connector_rate_limits
		BEGIN SELECT RAISE(ABORT, '` + refusal + `'); END`); err != nil {
		t.Fatal("install refusing rate-limit trigger failed")
	}
	limit := &ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: 30 * time.Second}
	// Two reports: A's membership read, then B's.
	fake.SetRateLimit(testkit.FakeOpMembership, convA, limit)
	fake.SetRateLimit(testkit.FakeOpMembership, convB, limit)
	var afterRefusal, beforeEnd *core.ConnectorHealth
	fake.SetCallHook(func(c testkit.FakeCall) {
		switch {
		case c.Op == testkit.FakeOpMembership && c.ConversationID == convA:
			h := health(t, ci)
			afterRefusal = &h
			execSQL(t, rig, `DROP TRIGGER test_refuse_rate_limit_mark`)
		case c.Op == testkit.FakeOpEndCycle:
			h := health(t, ci)
			beforeEnd = &h
		}
	})
	r.Cycle(context.Background())

	if afterRefusal == nil || beforeEnd == nil {
		t.Fatal("want mid-cycle health reads after the refusal and before finalization")
	}
	testkit.AssertNoSecrets(t, "rate-limit refusal log", log.Bytes(), secret)
	testkit.AssertNoSecrets(t, "refused mark health detail", []byte(afterRefusal.ErrorDetail), secret)
	testkit.AssertNoSecrets(t, "retried mark health detail", []byte(beforeEnd.ErrorDetail), secret)
	if afterRefusal.State != core.ConnectorStateOK || afterRefusal.RateLimited {
		t.Fatal("health after the refused mark must remain ok and not limited (nothing recorded)")
	}
	if !strings.Contains(log.String(), "store.UpdateConnectorHealth: rate limit write failed") || !strings.Contains(log.String(), testkit.ContractInstance) ||
		strings.Contains(log.String(), "test: rate-limit mark refused") {
		t.Fatal("log must name the instance and fixed rate-limit write failure without the trigger detail")
	}
	if beforeEnd.State != string(ingest.ClassRateLimited) || beforeEnd.ErrorDetail != limit.HealthDetail() || !beforeEnd.RateLimited ||
		!beforeEnd.LastSuccessfulCycleAt.Equal(goodAt) {
		t.Fatal("second report's mark must record rate_limited with the retry detail and flag, keeping the last success")
	}
}

// rateLimitBurst is a FakeConnector that can also send many rate-limit
// reports at once from goroutines of its own, as a connector whose
// requests run concurrently does.
type rateLimitBurst struct {
	*testkit.FakeConnector
	report func(*ingest.Error)
}

func (b *rateLimitBurst) ObserveRateLimits(report func(*ingest.Error)) {
	b.report = report
	b.FakeConnector.ObserveRateLimits(report)
}

// burst sends n reports of limit concurrently and returns once all
// have returned.
func (b *rateLimitBurst) burst(n int, limit *ingest.Error) {
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() { b.report(limit) })
	}
	wg.Wait()
}

// countMarkWrites counts, from now on, every committed write of a
// rate-limited mark to the store (each insert of an instance's
// connector_rate_limits row, including one that finds the row already
// there), and returns a reader of the count.
func countMarkWrites(t *testing.T, rig *testkit.ConnectorRig) func() int {
	t.Helper()
	execSQL(t, rig, `CREATE TABLE test_rate_limit_writes (n INTEGER NOT NULL)`)
	execSQL(t, rig, `CREATE TRIGGER test_count_rate_limit_writes BEFORE INSERT ON connector_rate_limits
		BEGIN INSERT INTO test_rate_limit_writes (n) VALUES (1); END`)
	return func() int {
		t.Helper()
		var n int
		if err := rig.Handle.Store.DB().QueryRow(`SELECT COUNT(*) FROM test_rate_limit_writes`).Scan(&n); err != nil {
			t.Fatalf("count the mark writes: %v", err)
		}
		return n
	}
}

// TestCycle_RateLimitMarkIsWrittenAtMostOncePerCycle: however many rate
// limits a cycle reports, one after another or all at once, health is
// marked once during the cycle; the next cycle, already limited, marks
// it once again.
func TestCycle_RateLimitMarkIsWrittenAtMostOncePerCycle(t *testing.T) {
	limit := &ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: 30 * time.Second}
	cases := []struct {
		name string
		// burst, when set, is the number of reports sent at once during
		// the poster refresh; otherwise every call reports one.
		burst int
	}{
		{name: "a report from every call"},
		{name: "many reports at once", burst: 16},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			fake := &rateLimitBurst{FakeConnector: testkit.NewFakeConnector()}
			seedTwoConversations(fake.FakeConnector)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
			ci := r.Instance()
			caughtUp(t, rig, r, fake.FakeConnector)
			writes := countMarkWrites(t, rig)
			if tc.burst == 0 {
				for _, conv := range []string{convA, convB} {
					fake.SetRateLimit(testkit.FakeOpMembership, conv, limit)
					fake.SetRateLimit(testkit.FakeOpFetch, conv, limit)
				}
				fake.SetRateLimit(testkit.FakeOpPosters, "", limit)
			}

			for _, cycle := range []string{"first limited cycle", "next cycle, already limited"} {
				// The count is read at the cycle's start and just before
				// EndCycle; the end-of-cycle health write comes after.
				atStart, atEnd := -1, -1
				var limitedAtEnd bool
				fake.SetCallHook(func(c testkit.FakeCall) {
					switch c.Op {
					case testkit.FakeOpStartCycle:
						atStart = writes()
					case testkit.FakeOpPosters:
						if tc.burst > 0 {
							fake.burst(tc.burst, limit)
						}
					case testkit.FakeOpEndCycle:
						atEnd = writes()
						limitedAtEnd = health(t, ci).RateLimited
					}
				})
				r.Cycle(context.Background())
				if atStart < 0 || atEnd < 0 {
					t.Fatalf("%s: no reads at the cycle's start and end", cycle)
				}
				if got := atEnd - atStart; got != 1 || !limitedAtEnd {
					t.Fatalf("%s: %d mark writes during the cycle (limited %v), want exactly 1", cycle, got, limitedAtEnd)
				}
				rig.Clock.Advance(time.Minute)
			}
		})
	}
}

type requestCountKey struct{ credential, method string }
type requestFigures struct{ total, busiest int }

// storedCounts returns the instance's recorded request figures by
// Credential and method, at the core clock's time.
func storedCounts(t *testing.T, ci *core.ConnectorInstance) map[requestCountKey]requestFigures {
	t.Helper()
	sums, err := ci.RequestCounts(context.Background())
	if err != nil {
		t.Fatalf("RequestCounts: %v", err)
	}
	out := make(map[requestCountKey]requestFigures, len(sums))
	for _, s := range sums {
		key := requestCountKey{s.Credential, s.Method}
		if _, exists := out[key]; exists || s.Instance != ci.Name() {
			t.Fatalf("duplicate or wrong-instance summary: %+v", s)
		}
		out[key] = requestFigures{s.Last60Minutes, s.BusiestMinute}
	}
	return out
}

// assertStoredCounts compares the exact set of Credential/method figures.
func assertStoredCounts(t *testing.T, step string, ci *core.ConnectorInstance, want map[requestCountKey]requestFigures) {
	t.Helper()
	got := storedCounts(t, ci)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: recorded Credential/method figures %v, want %v", step, got, want)
	}
}

// refuseCountWrites makes the store refuse every request-count write
// until the returned function is called.
func refuseCountWrites(t *testing.T, rig *testkit.ConnectorRig) (heal func()) {
	t.Helper()
	db := rig.Handle.Store.DB()
	if _, err := db.Exec(`CREATE TRIGGER test_refuse_request_counts BEFORE INSERT ON connector_credential_request_counts
		BEGIN SELECT RAISE(ABORT, 'test: request counts refused'); END`); err != nil {
		t.Fatalf("install the refusing trigger: %v", err)
	}
	return func() {
		if _, err := db.Exec(`DROP TRIGGER test_refuse_request_counts`); err != nil {
			t.Fatalf("drop the refusing trigger: %v", err)
		}
	}
}

// TestCycle_RequestCountsAreRecordedAtTheEndOfEveryCycle: the counts a
// connector took are recorded per Credential/method at the end of every cycle,
// equal to what it counted; a write the store refuses is logged, kept
// and recorded with the next flush (summed into the same minute), apart
// from minutes that have left the window meanwhile, and each flush
// prunes the instance's minutes older than the window. A cycle that
// only waits on auth still records the requests its retry made.
func TestCycle_RequestCountsAreRecordedAtTheEndOfEveryCycle(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeReauthConnector(testkit.WithFakeRequestCounts(rig.Clock, testkit.SecretsTokenKey),
		testkit.WithFakeCredentialReports(ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK}))
	// The second Credential sends twice as many requests of each method
	// in the same minute, including failed calls and re-authentication.
	fake.SetCallHook(func(c testkit.FakeCall) {
		if c.Op != testkit.FakeOpCredentialReports { // Sampling sends no source request.
			fake.AddRequests(testkit.SecretsTokenKeyOther, string(c.Op), rig.Clock.Now(), 2)
		}
	})
	fake.SetConversations(testkit.FakeConversation(convA))
	appendMessages(fake.FakeConnector, convA, userA, 1, 1)
	var log bytes.Buffer
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour}, connector.WithLog(&log))
	ci := r.Instance()
	times := func(n, busiest int) map[requestCountKey]requestFigures {
		out := map[requestCountKey]requestFigures{}
		for _, op := range []testkit.FakeOp{testkit.FakeOpStartCycle, testkit.FakeOpConversations, testkit.FakeOpMembership,
			testkit.FakeOpPosters, testkit.FakeOpFetch, testkit.FakeOpEndCycle} {
			out[requestCountKey{testkit.SecretsTokenKey, string(op)}] = requestFigures{n, busiest}
			out[requestCountKey{testkit.SecretsTokenKeyOther, string(op)}] = requestFigures{2 * n, 2 * busiest}
		}
		return out
	}

	r.Cycle(ctx)
	assertStoredCounts(t, "first cycle", ci, times(1, 1))

	rig.Clock.Advance(time.Minute)
	heal := refuseCountWrites(t, rig)
	r.Cycle(ctx)
	assertStoredCounts(t, "refused write", ci, times(1, 1))
	if !strings.Contains(log.String(), testkit.ContractInstance) {
		t.Fatalf("log %q, want a line naming the instance for the refused write", log.String())
	}
	heal()
	r.Cycle(ctx) // the same minute: the held counts and these are summed
	assertStoredCounts(t, "retried with the next flush", ci, times(3, 2))

	// Held across the window's end: the old minute is dropped, and the
	// flush prunes the minutes recorded before the window.
	rig.Clock.Advance(time.Minute)
	heal = refuseCountWrites(t, rig)
	r.Cycle(ctx)
	rig.Clock.Advance(store.RequestWindowMinutes * time.Minute)
	heal()
	r.Cycle(ctx)
	assertStoredCounts(t, "held past the window", ci, times(1, 1))
	rows, err := rig.Handle.Store.RequestCounts(ctx, testkit.ContractInstance)
	if err != nil {
		t.Fatalf("Store.RequestCounts: %v", err)
	}
	for _, row := range rows {
		if !row.Minute.Equal(rig.Clock.Now().Truncate(time.Minute)) {
			t.Fatalf("stored minute rows %+v, want only the current minute's after the prune", rows)
		}
	}

	// Blocked on auth: the failing cycle's and the retry's requests are
	// recorded by those cycles.
	rig.Clock.Advance(time.Minute)
	fake.SetError(testkit.FakeOpStartCycle, "", authFailure("test: credentials refused"))
	fake.SetError(testkit.FakeOpReauthenticate, "", authFailure("test: credentials refused"))
	r.Cycle(ctx)
	want := times(1, 1)
	want[requestCountKey{testkit.SecretsTokenKey, string(testkit.FakeOpStartCycle)}] = requestFigures{2, 1}
	want[requestCountKey{testkit.SecretsTokenKeyOther, string(testkit.FakeOpStartCycle)}] = requestFigures{4, 2}
	assertStoredCounts(t, "auth failure", ci, want)
	rig.Clock.Advance(ingest.AuthRetryInterval)
	if rep := r.Cycle(ctx); !rep.AuthWaiting || !rep.AuthRetried {
		t.Fatalf("retry cycle: waiting %v, retried %v; want a refused retry", rep.AuthWaiting, rep.AuthRetried)
	}
	want[requestCountKey{testkit.SecretsTokenKey, string(testkit.FakeOpReauthenticate)}] = requestFigures{1, 1}
	want[requestCountKey{testkit.SecretsTokenKeyOther, string(testkit.FakeOpReauthenticate)}] = requestFigures{2, 2}
	assertStoredCounts(t, "refused retry", ci, want)
}

// TestCycle_RequestCountsTheStoreWouldRefuseAreDropped: request counts
// the store never accepts (unnamed/malformed Credentials, an empty or blank
// method, no minute, a count below 1) never hold back valid peers or later
// cycles. Each runner logs its first drop only, with no submitted values.
func TestCycle_RequestCountsTheStoreWouldRefuseAreDropped(t *testing.T) {
	const valid, zeroCount, negative, noMinute = "test.valid", "test.zero-count", "test.negative-count", "test.no-minute"
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	minute := rig.Clock.Now().UTC().Truncate(time.Minute)
	invalidCredentials := []string{"", " \t", "9" + testkit.SecretsTokenKey, testkit.SecretsTokenKey + ".bad"}
	for _, instance := range []string{testkit.ContractInstance, testkit.ContractInstanceOther} {
		t.Run(instance, func(t *testing.T) {
			fake := testkit.NewFakeConnector()
			var log bytes.Buffer
			r := newRunner(t, rig, instance, fake, connector.Settings{BackfillBudget: time.Hour}, connector.WithLog(&log))
			for i, cycle := range []string{"first mixed cycle", "second mixed cycle", "valid-only cycle"} {
				if i < 2 {
					for _, credential := range invalidCredentials {
						fake.AddRequests(credential, valid, minute, 7)
					}
					fake.AddRequests(testkit.SecretsTokenKey, "", minute, 2)
					fake.AddRequests(testkit.SecretsTokenKey, " \t", minute, 1)
					fake.AddRequests(testkit.SecretsTokenKey, zeroCount, minute, 0)
					fake.AddRequests(testkit.SecretsTokenKey, negative, minute, -1)
					fake.AddRequests(testkit.SecretsTokenKey, noMinute, time.Time{}, 4)
				}
				fake.AddRequests(testkit.SecretsTokenKey, valid, minute, 3)
				fake.AddRequests(testkit.SecretsTokenKeyOther, valid, minute, 5)
				r.Cycle(ctx) // the same minute: only the valid counts sum

				rows, err := rig.Handle.Store.RequestCounts(ctx, instance)
				if err != nil {
					t.Fatalf("%s: Store.RequestCounts: %v", cycle, err)
				}
				want := []store.RequestCount{
					{Credential: testkit.SecretsTokenKey, Method: valid, Minute: minute, Count: 3 * (i + 1)},
					{Credential: testkit.SecretsTokenKeyOther, Method: valid, Minute: minute, Count: 5 * (i + 1)},
				}
				if !reflect.DeepEqual(rows, want) {
					t.Fatalf("%s: stored rows %+v, want only %+v", cycle, rows, want)
				}
				lines := strings.Split(strings.TrimSuffix(log.String(), "\n"), "\n")
				if len(lines) != 1 || !strings.Contains(lines[0], instance) || !strings.Contains(lines[0], "dropped invalid request counts") {
					t.Fatalf("%s: log %q, want one invalid-count warning naming this runner's instance", cycle, log.String())
				}
			}
			for _, v := range append(invalidCredentials[1:], testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther,
				valid, zeroCount, negative, noMinute, minute.Format(time.RFC3339), minute.Format("15:04"),
				strconv.FormatInt(minute.Unix(), 10), "0001-01-01") {
				if strings.Contains(log.String(), v) || strings.Contains(log.String(), strconv.Quote(v)) {
					t.Fatal("invalid-count warning includes a submitted Credential, method or minute")
				}
			}
		})
	}
}

// TestRun_RecordsRequestCountsOnceTheContextHasEnded: a cycle whose
// context has already ended still records the requests it made, and
// Run records both a refused write and counts taken after the final cycle
// when it returns, on a context of its own. Both Credentials share a method
// and minute but retain their separate totals and busiest minutes.
func TestRun_RecordsRequestCountsOnceTheContextHasEnded(t *testing.T) {
	const extra = "test.extra"
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector(testkit.WithFakeRequestCounts(rig.Clock, testkit.SecretsTokenKey))
	fake.SetConversations(testkit.FakeConversation(convA))
	ended, cancelEnded := context.WithCancel(context.Background())
	cancelEnded()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cycles := 0
	var firstMinute map[string]int
	var beforeRefusal map[requestCountKey]requestFigures
	var heal func()
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour},
		connector.WithCycleHook(func(connector.CycleReport) {
			cycles++
			if cycles == 2 {
				firstMinute = fake.CountedRequests()
				beforeRefusal = storedCounts(t, rig.Instance(t, testkit.ContractInstance))
				// Held across a refused cycle flush, then retried at shutdown.
				fake.AddRequests(testkit.SecretsTokenKey, extra, rig.Clock.Now(), 3)
				fake.AddRequests(testkit.SecretsTokenKeyOther, extra, rig.Clock.Now(), 5)
				heal = refuseCountWrites(t, rig)
			}
			if cycles == 3 {
				assertStoredCounts(t, "refused final cycle flush", rig.Instance(t, testkit.ContractInstance), beforeRefusal)
				heal()
				// After this cycle's flush: only Run's own can record it.
				fake.AddRequests(testkit.SecretsTokenKey, extra, rig.Clock.Now(), 3)
				fake.AddRequests(testkit.SecretsTokenKeyOther, extra, rig.Clock.Now(), 5)
				cancel()
			}
		}))

	fake.AddRequests(testkit.SecretsTokenKey, extra, rig.Clock.Now(), 3)
	fake.AddRequests(testkit.SecretsTokenKeyOther, extra, rig.Clock.Now(), 5)
	r.Cycle(ended)
	counted := fake.CountedRequests()
	if len(counted) <= 1 {
		t.Fatalf("the cycle on an ended context made no request; nothing to record")
	}
	want := map[requestCountKey]requestFigures{
		{testkit.SecretsTokenKey, extra}:      {3, 3},
		{testkit.SecretsTokenKeyOther, extra}: {5, 5},
	}
	for method, n := range counted {
		if method != extra {
			want[requestCountKey{testkit.SecretsTokenKey, method}] = requestFigures{n, n}
		}
	}
	assertStoredCounts(t, "cycle on an ended context", r.Instance(), want)

	if err := r.Run(ctx, time.Minute); err != nil {
		t.Fatalf("Run = %v", err)
	}
	if cycles != 3 {
		t.Fatalf("cycles = %d, want the ended-context cycle and two Run cycles", cycles)
	}
	want[requestCountKey{testkit.SecretsTokenKey, extra}] = requestFigures{9, 6}
	want[requestCountKey{testkit.SecretsTokenKeyOther, extra}] = requestFigures{15, 10}
	for method, n := range fake.CountedRequests() {
		if method != extra {
			want[requestCountKey{testkit.SecretsTokenKey, method}] = requestFigures{n, max(firstMinute[method], n-firstMinute[method])}
		}
	}
	assertStoredCounts(t, "detached shutdown flush", r.Instance(), want)
}
