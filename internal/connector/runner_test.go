package connector_test

// Scope: the generic cycle runner, driven
// with the testkit scripted fake connector, test clock and ingest gate
// over a real store: the cycle order (asserted from the fake's call
// log), the poster refresh choice and request (with the optional
// changed-poster report merged in), the backfill budget, shared
// cursors and catch-up across a restart, a page that leaves the
// cursor unchanged, per-conversation and per-instance error isolation
// over every error class but auth (which stops the cycle:
// runner_recovery_test.go), failed and partial membership reads, a read
// that fails part-way, the ingest gate, ingest with no sidecar, the
// connector's own external-ID composition reaching the late-root re-key,
// a thread-tracking connector's read side and page marks (recorded
// only once every message of the page is stored), and the loop entry
// points, and the construction-time, instance-scoped Tenant callback.
// Cutover cases cover current listing evidence, immutable populations,
// retention/reappearance and independent loops; recovery is in
// runner_recovery_test.go, physical deletion bounds in internal/store.
//
// Not here: what a message does to the store (internal/core/
// connector_messages_test.go) and the poster and membership rules
// (internal/core/connector_posters_test.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	convA = testkit.ContractConversationNative
	convB = testkit.ContractConversationNativeOther
	userA = testkit.ContractPosterNative
	userB = testkit.ContractPosterNativeOther
)

func newRunner(t *testing.T, rig *testkit.ConnectorRig, instance string, conn ingest.Connector, s connector.Settings, opts ...connector.Option) *connector.Runner {
	t.Helper()
	r, err := connector.NewRunner(rig.Core, instance, conn, s, opts...)
	if err != nil {
		t.Fatalf("NewRunner(%s): %v", instance, err)
	}
	return r
}

// appendMessages appends n new messages to conv's log, authored by
// author, with message IDs ContractMessageID(first..first+n-1).
func appendMessages(f *testkit.FakeConnector, conv, author string, first, n int) {
	for i := first; i < first+n; i++ {
		f.Append(testkit.FakeNewMessage(conv, testkit.ContractMessageID(i), author, testkit.ContractMessageTextOther))
	}
}

func countItems(t *testing.T, rig *testkit.ConnectorRig, instance string) int64 {
	t.Helper()
	n, err := rig.Handle.Store.CountItems(context.Background(), store.ListFilter{Source: instance})
	if err != nil {
		t.Fatalf("CountItems: %v", err)
	}
	return n
}

func ingestState(t *testing.T, ci *core.ConnectorInstance, conv string) core.ConnectorIngestState {
	t.Helper()
	st, err := ci.IngestState(context.Background(), conv)
	if err != nil {
		t.Fatalf("IngestState(%s): %v", conv, err)
	}
	return st
}

func health(t *testing.T, ci *core.ConnectorInstance) core.ConnectorHealth {
	t.Helper()
	h, ok, err := ci.Health(context.Background())
	if err != nil || !ok {
		t.Fatalf("Health: ok=%v err=%v", ok, err)
	}
	return h
}

func recordedTenant(t *testing.T, rig *testkit.ConnectorRig, instance string) *store.ConnectorTenant {
	t.Helper()
	snapshots, err := rig.Handle.Store.ListConnectorStatusSnapshots(t.Context())
	if err != nil {
		t.Fatalf("ListConnectorStatusSnapshots: %v", err)
	}
	for _, snapshot := range snapshots {
		if snapshot.Instance == instance {
			return snapshot.Tenant
		}
	}
	return nil
}

// The callback must work before any cycle, and return this instance's durable
// binding even when a later cycle offers the other instance's native Tenant.
func TestNewRunner_TenantBindingIsAuthoritativeAndInstanceScoped(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	names := []string{testkit.ContractInstance, testkit.ContractInstanceOther}
	fakes := make([]*testkit.FakeConnector, len(names))
	runners := make([]*connector.Runner, len(names))
	want := make([]store.ConnectorTenant, len(names))
	for i, name := range names {
		want[i] = store.ConnectorTenant{Instance: name, TenantID: name + "-tenant", BoundAt: rig.Clock.Now()}
		fakes[i] = testkit.NewFakeConnector(testkit.WithFakeTenant(names[1-i] + "-tenant"))
		runners[i] = newRunner(t, rig, name, fakes[i], connector.Settings{})
		if calls := fakes[i].TakeCalls(); len(calls) != 0 {
			t.Fatal("constructing the runner called a connector cycle method")
		}
	}
	for i, fake := range fakes {
		got, err := fake.BindTenant(t.Context(), want[i].TenantID)
		if err != nil || got != want[i].TenantID {
			t.Fatalf("construction-time binding for %s: got %q, error %v", names[i], got, err)
		}
		if got := recordedTenant(t, rig, names[i]); !reflect.DeepEqual(got, &want[i]) {
			t.Fatalf("persisted Tenant = %+v, want %+v", got, want[i])
		}
		if i == 0 && recordedTenant(t, rig, names[1]) != nil {
			t.Fatal("binding one instance also bound its peer")
		}
	}
	// Neither callback may capture the last constructed instance or trust a
	// new candidate over the already recorded Tenant.
	rig.Clock.Advance(time.Minute)
	for i, fake := range fakes {
		rep := runners[i].Cycle(t.Context())
		if rep.InstanceError != nil || rep.State != core.ConnectorStateOK {
			t.Fatalf("scripted binding cycle: state %q, error %v", rep.State, rep.InstanceError)
		}
		bindings := fake.TakeTenantBindings()
		if len(bindings) != 2 {
			t.Fatalf("callback results = %d, want construction-time and cycle calls", len(bindings))
		}
		for _, binding := range bindings {
			if binding.Err != nil || binding.TenantID != want[i].TenantID {
				t.Fatal("callback did not return the instance's authoritative Tenant")
			}
		}
	}
	for i, name := range names {
		if got := recordedTenant(t, rig, name); !reflect.DeepEqual(got, &want[i]) {
			t.Fatalf("Tenant after both cycles = %+v, want %+v", got, want[i])
		}
	}
}

// Failures must not claim a binding or leak submitted values/SQL diagnostics.
// The same callback can recover, retaining any Tenant bound before the failure.
func TestNewRunner_TenantBindingFailuresAreSafe(t *testing.T) {
	for _, tc := range []struct {
		name        string
		bound       bool
		cancelled   bool
		persistence bool
	}{
		{name: "malformed before binding"},
		{name: "malformed after binding", bound: true},
		{name: "cancelled callback context", cancelled: true},
		{name: "persistence refusal", persistence: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector()
			var log bytes.Buffer
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{}, connector.WithLog(&log))
			var want *store.ConnectorTenant
			if tc.bound {
				if _, err := fake.BindTenant(t.Context(), "original-tenant"); err != nil {
					t.Fatal(err)
				}
				want = &store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: "original-tenant", BoundAt: rig.Clock.Now()}
			}
			fake.TakeCalls()
			fake.TakeTenantBindings()
			rig.Clock.Advance(time.Minute)
			private := testkit.NewAdminSecret(t)
			candidate := private.Reveal() + "\n"
			if tc.persistence {
				// A generated, URL-safe diagnostic exercises the real SQL error
				// boundary without ever printing the statement or driver error.
				_, err := rig.Handle.Store.DB().ExecContext(t.Context(), `CREATE TRIGGER refuse_tenant_bind
					BEFORE INSERT ON connector_tenants BEGIN SELECT RAISE(ABORT, '`+private.Reveal()+`'); END`)
				if err != nil {
					t.Fatal("install Tenant persistence refusal")
				}
				candidate = "candidate-tenant"
			}
			if tc.cancelled {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				got, err := fake.BindTenant(ctx, "candidate-tenant")
				if err == nil || got != "" {
					t.Fatal("cancelled callback claimed a binding")
				}
			} else {
				fake.SetTenant(candidate)
				rep := r.Cycle(t.Context())
				if rep.InstanceError == nil || rep.State != string(ingest.ClassInternal) {
					t.Fatal("failed Tenant binding did not fail the cycle")
				}
				testkit.AssertNoSecrets(t, "cycle binding error", []byte(rep.InstanceError.Error()), private)
				if calls := fake.TakeCalls(); !reflect.DeepEqual(calls, []testkit.FakeCall{callStart, {Op: testkit.FakeOpBindTenant}}) {
					t.Fatal("failed Tenant binding allowed source reads")
				}
			}
			bindings := fake.TakeTenantBindings()
			if len(bindings) != 1 || bindings[0].Err == nil || bindings[0].TenantID != "" {
				t.Fatal("failed callback returned a Tenant or omitted its error")
			}
			testkit.AssertNoSecrets(t, "Tenant callback error", []byte(bindings[0].Err.Error()), private)
			testkit.AssertNoSecrets(t, "Tenant binding log", log.Bytes(), private)
			snapshots, err := rig.Handle.Store.ListConnectorStatusSnapshots(t.Context())
			if err != nil {
				t.Fatal("read status snapshots after refused binding")
			}
			encoded, err := json.Marshal(snapshots)
			if err != nil {
				t.Fatal("encode status snapshots after refused binding")
			}
			testkit.AssertNoSecrets(t, "stored health and Tenant", encoded, private)
			if got := recordedTenant(t, rig, testkit.ContractInstance); !reflect.DeepEqual(got, want) {
				t.Fatal("failed binding changed the stored Tenant")
			}
			if tc.persistence {
				execSQL(t, rig, `DROP TRIGGER refuse_tenant_bind`)
			}
			fake.SetTenant("recovered-tenant")
			if rep := r.Cycle(t.Context()); rep.InstanceError != nil || rep.State != core.ConnectorStateOK {
				t.Fatal("Tenant binding did not recover after refusal")
			}
			if want == nil {
				want = &store.ConnectorTenant{Instance: testkit.ContractInstance, TenantID: "recovered-tenant", BoundAt: rig.Clock.Now()}
			}
			bindings = fake.TakeTenantBindings()
			if len(bindings) != 1 || bindings[0].Err != nil || bindings[0].TenantID != want.TenantID {
				t.Fatal("recovered callback did not return the authoritative Tenant")
			}
			if got := recordedTenant(t, rig, testkit.ContractInstance); !reflect.DeepEqual(got, want) {
				t.Fatal("recovered callback result does not match the persisted Tenant")
			}
		})
	}
}

func pendingTotal(t *testing.T, rig *testkit.ConnectorRig, kind coretype.PendingKind) int {
	t.Helper()
	c, err := rig.Handle.Store.CountPending(context.Background(), kind)
	if err != nil {
		t.Fatalf("CountPending(%s): %v", kind, err)
	}
	return c.Pending + c.InProgress + c.Done + c.Failed
}

var (
	callStart = testkit.FakeCall{Op: testkit.FakeOpStartCycle}
	callConvs = testkit.FakeCall{Op: testkit.FakeOpConversations}
	callEnd   = testkit.FakeCall{Op: testkit.FakeOpEndCycle}
)

// callAll is a full poster refresh carrying the posters recall knows.
func callAll(known ...string) testkit.FakeCall {
	return testkit.FakeCall{Op: testkit.FakeOpPosters, Request: ingest.PosterRequest{All: true, IDs: known}}
}

func callMember(conv string) testkit.FakeCall {
	return testkit.FakeCall{Op: testkit.FakeOpMembership, ConversationID: conv}
}

func callFetch(conv string, pos int) testkit.FakeCall {
	c := testkit.FakeCall{Op: testkit.FakeOpFetch, ConversationID: conv}
	if pos > 0 {
		c.Cursor = testkit.FakeCursor(pos)
	}
	return c
}

func callPosters(ids ...string) testkit.FakeCall {
	return testkit.FakeCall{Op: testkit.FakeOpPosters, Request: ingest.PosterRequest{IDs: ids}}
}

// TestCycle_OrderMembershipPostersPollingThenBudgetedBackfill pins the
// Check the order from the fake's call log: every cycle refreshes
// membership for each included conversation and the posters before it
// polls the caught-up conversations, and polls before it backfills;
// membership and poster refresh run in every cycle while a backfill is
// still incomplete. With a zero refresh period every poster refresh is
// full, and it carries every poster stored so far (none on the first
// cycle of a fresh instance). Each page costs one second of test clock
// against a two-second budget.
func TestCycle_OrderMembershipPostersPollingThenBudgetedBackfill(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector(testkit.WithFakeFetchClock(rig.Clock, time.Second))
	fake.SetConversations(testkit.FakeConversation(convB), testkit.FakeConversation(convA))
	appendMessages(fake, convA, userA, 1, 1) // one page: caught up in cycle 1
	appendMessages(fake, convB, userB, 2, 7) // four pages: caught up in cycle 3
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: 2 * time.Second})

	head := []testkit.FakeCall{callStart, callConvs, callMember(convA), callMember(convB)}
	authors := callAll(userA, userB) // stored by cycle 1's pages
	cycles := []struct {
		name    string
		posters testkit.FakeCall
		fetch   []testkit.FakeCall
		state   string
	}{
		{"cycle 1: both backfill, round-robin, budget stops after two pages", callAll(),
			[]testkit.FakeCall{callFetch(convA, 0), callFetch(convB, 0)}, core.ConnectorStateBackfilling},
		{"cycle 2: A is polled first, then B backfills two pages", authors,
			[]testkit.FakeCall{callFetch(convA, 1), callFetch(convB, 2), callFetch(convB, 4)}, core.ConnectorStateBackfilling},
		{"cycle 3: A polled, B's last backfill page", authors,
			[]testkit.FakeCall{callFetch(convA, 1), callFetch(convB, 6)}, core.ConnectorStateOK},
		{"cycle 4: both polled from their stored cursors", authors,
			[]testkit.FakeCall{callFetch(convA, 1), callFetch(convB, 7)}, core.ConnectorStateOK},
	}
	for _, c := range cycles {
		rep := r.Cycle(ctx)
		want := append(append(append(append([]testkit.FakeCall(nil), head...), c.posters), c.fetch...), callEnd)
		if got := fake.TakeCalls(); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: calls\n got: %+v\nwant: %+v", c.name, got, want)
		}
		if rep.BackfillSpent > 2*time.Second {
			t.Fatalf("%s: backfill spent %v, over the 2s budget", c.name, rep.BackfillSpent)
		}
		if rep.State != c.state || health(t, r.Instance()).State != c.state {
			t.Fatalf("%s: state %q (stored %q), want %q", c.name, rep.State, health(t, r.Instance()).State, c.state)
		}
	}
	if n := countItems(t, rig, testkit.ContractInstance); n != 8 {
		t.Fatalf("stored items = %d, want 8", n)
	}
	if len(fake.TakeTenantBindings()) != 0 || recordedTenant(t, rig, testkit.ContractInstance) != nil {
		t.Fatal("unscripted connector bound a Tenant")
	}
}

// TestCycle_BackfillBudgetStartsNoPageOnceSpentAndFinishesTheInFlightOne
// pins the budget rule: before each backfill page the runner checks the
// clock time the step has spent, and starts no page once it has reached
// the budget; a page already started when the budget runs out is
// fetched and stored to the end, so the step may overrun the budget by
// up to one page. A conversation with no stored state backfills from
// the start of its history over several cycles; only once complete is
// it polled, from the cursor backfill left. Each page costs one second.
func TestCycle_BackfillBudgetStartsNoPageOnceSpentAndFinishesTheInFlightOne(t *testing.T) {
	const (
		messages = 9 // five pages of two
		page     = time.Second
	)
	cases := []struct {
		name          string
		budget        time.Duration
		pagesPerCycle []int
	}{
		{"zero budget starts no page", 0, []int{0, 0}},
		{"two-second budget: two pages, the third would start with the budget spent", 2 * time.Second, []int{2, 2, 1, 0}},
		{"1.5s budget: the second page starts at 1s and finishes at 2s, overrunning by one page", 1500 * time.Millisecond, []int{2, 2, 1, 0}},
		{"an ample budget completes in one cycle", time.Hour, []int{5, 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector(testkit.WithFakeFetchClock(rig.Clock, page))
			fake.SetConversations(testkit.FakeConversation(convA))
			appendMessages(fake, convA, userA, 1, messages)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: tc.budget})
			ci := r.Instance()

			for i, wantPages := range tc.pagesPerCycle {
				before := ingestState(t, ci, convA)
				rep := r.Cycle(ctx)
				if rep.BackfillPages != wantPages {
					t.Fatalf("cycle %d: %d backfill pages, want %d", i+1, rep.BackfillPages, wantPages)
				}
				if rep.BackfillSpent != time.Duration(wantPages)*page {
					t.Fatalf("cycle %d: backfill spent %v, want %v (one second a page, nothing after the last)", i+1, rep.BackfillSpent, time.Duration(wantPages)*page)
				}
				var fetches []testkit.FakeCall
				for _, c := range fake.TakeCalls() {
					if c.Op == testkit.FakeOpFetch {
						fetches = append(fetches, c)
					}
				}
				if before.BackfillComplete {
					// Polled, from the cursor backfill stored.
					if len(rep.Polled) != 1 || len(fetches) != 1 || fetches[0].Cursor != before.Cursor {
						t.Fatalf("cycle %d: polled %v with fetches %+v, want one poll from %q", i+1, rep.Polled, fetches, before.Cursor)
					}
					continue
				}
				if len(rep.Polled) != 0 {
					t.Fatalf("cycle %d: polled %v while backfill is incomplete", i+1, rep.Polled)
				}
				if len(fetches) > 0 && fetches[0].Cursor != before.Cursor {
					t.Fatalf("cycle %d: backfill resumed at %q, want stored cursor %q", i+1, fetches[0].Cursor, before.Cursor)
				}
			}
			st := ingestState(t, ci, convA)
			if tc.budget == 0 {
				if st.BackfillComplete || countItems(t, rig, testkit.ContractInstance) != 0 {
					t.Fatalf("zero budget: state %+v, items %d; want nothing fetched", st, countItems(t, rig, testkit.ContractInstance))
				}
				return
			}
			if !st.BackfillComplete || st.Cursor != testkit.FakeCursor(messages) || st.FetchedCount != messages {
				t.Fatalf("final state %+v, want complete at %q with %d fetched", st, testkit.FakeCursor(messages), messages)
			}
			if n := countItems(t, rig, testkit.ContractInstance); n != messages {
				t.Fatalf("stored items = %d, want %d", n, messages)
			}
		})
	}
}

func TestCycle_BackfillHealthUsesLatestConversationOutcome(t *testing.T) {
	cases := []struct {
		name    string
		stored  ingest.ErrorClass
		current ingest.ErrorClass
		op      testkit.FakeOp
		gated   bool
		want    string
	}{
		{"unavailable this cycle", "", ingest.ClassConversationUnavailable, testkit.FakeOpFetch, false, core.ConnectorStateOK},
		{"stored unavailable while gated", ingest.ClassConversationUnavailable, "", "", true, core.ConnectorStateOK},
		{"this cycle's membership error outranks successful sync", ingest.ClassInternal, ingest.ClassConversationUnavailable, testkit.FakeOpMembership, false, core.ConnectorStateOK},
		{"transient error supersedes unavailable", ingest.ClassConversationUnavailable, ingest.ClassInternal, testkit.FakeOpFetch, false, core.ConnectorStateBackfilling},
		{"a successful partial page clears unavailable", ingest.ClassConversationUnavailable, "", "", false, core.ConnectorStateBackfilling},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector(testkit.WithFakeFetchClock(rig.Clock, time.Second))
			fake.SetConversations(testkit.FakeConversation(convA))
			appendMessages(fake, convA, userA, 1, 3)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Second})
			if tc.stored != "" {
				if err := r.Instance().UpsertConversation(t.Context(), testkit.FakeConversation(convA)); err != nil {
					t.Fatal(err)
				}
				if err := r.Instance().RecordConversationError(t.Context(), convA, tc.stored); err != nil {
					t.Fatal(err)
				}
			}
			if tc.current != "" {
				fake.SetError(tc.op, convA, ingest.NewError(tc.current, "test: conversation failed"))
			}
			if tc.gated {
				rig.Gate.Close()
			}
			rep := r.Cycle(t.Context())
			st := ingestState(t, r.Instance(), convA)
			if rep.InstanceError != nil || rep.State != tc.want || health(t, r.Instance()).State != tc.want || st.BackfillComplete {
				t.Fatalf("report %+v, ingest state %+v; want %s with incomplete backfill", rep, st, tc.want)
			}
			if tc.current == "" && !tc.gated && (rep.BackfillPages != 1 || st.LastErrorClass != "" || st.FetchedCount != 2) {
				t.Fatalf("successful partial page: report %+v, ingest state %+v", rep, st)
			}
		})
	}
}

func TestCycle_BackfillHealthStateReadFailure(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector(testkit.WithFakeFetchClock(rig.Clock, time.Second))
	fake.SetConversations(testkit.FakeConversation(convA))
	appendMessages(fake, convA, userA, 1, 3)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Second})
	var before core.ConnectorIngestState
	fake.SetCallHook(func(call testkit.FakeCall) {
		if call.Op != testkit.FakeOpEndCycle {
			return
		}
		before = ingestState(t, r.Instance(), convA)
		// Fail only the post-fetch state read; health writes stay usable.
		if _, err := rig.Handle.Store.DB().ExecContext(t.Context(),
			`ALTER TABLE conversation_ingest_state RENAME TO unreadable_ingest_state`); err != nil {
			t.Fatal(err)
		}
	})
	rep := r.Cycle(t.Context())
	if _, err := rig.Handle.Store.DB().ExecContext(t.Context(),
		`ALTER TABLE unreadable_ingest_state RENAME TO conversation_ingest_state`); err != nil {
		t.Fatal(err)
	}
	if len(rep.ConversationErrors) != 1 || ingest.ClassOf(rep.ConversationErrors[convA]) != ingest.ClassInternal {
		t.Fatalf("conversation errors %v, want only A's internal state-read error", rep.ConversationErrors)
	}
	if rep.InstanceError != nil || rep.Aborted || rep.State != core.ConnectorStateBackfilling {
		t.Fatalf("report %+v, want a successful backfilling cycle", rep)
	}
	if h := health(t, r.Instance()); h.State != core.ConnectorStateBackfilling || h.ErrorDetail != "" {
		t.Fatalf("health %+v, want backfilling without instance error detail", h)
	}
	st := ingestState(t, r.Instance(), convA)
	if !reflect.DeepEqual(st, before) || st.BackfillComplete || st.Cursor != testkit.FakeCursor(2) || st.FetchedCount != 2 || rep.BackfillPages != 1 {
		t.Fatalf("ingest state %+v (before failure %+v), pages %d; want unchanged partial progress", st, before, rep.BackfillPages)
	}
}

// TestCycle_PosterRefreshObservedThenFullWhenPeriodElapses: the first
// cycle after a start refreshes every poster; later cycles refresh only
// the posters observed since (authors, mentions, joining members), and
// none when nothing was observed; once the period elapses on the test
// clock a full refresh runs again. A full refresh carries every poster
// stored for the instance at that point, ascending.
func TestCycle_PosterRefreshObservedThenFullWhenPeriodElapses(t *testing.T) {
	ctx := context.Background()
	const period = time.Hour
	userC, userD := testkit.ContractPosterNativeThird, testkit.ContractPosterNativeFourth
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetConversations(testkit.FakeConversation(convA))
	fake.SetPosterReports(ingest.PosterReport{ID: userA, Name: testkit.ContractNameA})
	msg := testkit.FakeNewMessage(convA, testkit.ContractMessageID(1), userA, testkit.ContractMessageText)
	msg.MentionIDs = []string{userB}
	fake.Append(msg)
	fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userC}, Complete: true})
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour, PosterRefreshPeriod: period})
	start := rig.Clock.Now()

	posterCalls := func() []testkit.FakeCall {
		var out []testkit.FakeCall
		for _, c := range fake.TakeCalls() {
			if c.Op == testkit.FakeOpPosters {
				out = append(out, c)
			}
		}
		return out
	}
	steps := []struct {
		name    string
		before  func()
		want    []testkit.FakeCall
		refresh string
	}{
		{"first cycle after start: full, with the member stored just before", nil, []testkit.FakeCall{callAll(userC)}, connector.PosterRefreshFull},
		{"author and mention observed in cycle 1", func() {
			fake.SetPosterReports(ingest.PosterReport{ID: userA, Name: testkit.ContractNameB})
		}, []testkit.FakeCall{callPosters(userA, userB)}, connector.PosterRefreshObserved},
		{"a member joins", func() {
			fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userC, userD}, Complete: true})
		}, []testkit.FakeCall{callPosters(userD)}, connector.PosterRefreshObserved},
		{"nothing observed: no poster call", nil, nil, ""},
		{"period elapsed: full again, with every stored poster", func() { rig.Clock.Advance(period) },
			[]testkit.FakeCall{callAll(userA, userB, userC, userD)}, connector.PosterRefreshFull},
	}
	for _, s := range steps {
		if s.before != nil {
			s.before()
		}
		rep := r.Cycle(ctx)
		if got := posterCalls(); !reflect.DeepEqual(got, s.want) {
			t.Fatalf("%s: poster calls %+v, want %+v", s.name, got, s.want)
		}
		if rep.PosterRefresh != s.refresh {
			t.Fatalf("%s: PosterRefresh = %q, want %q", s.name, rep.PosterRefresh, s.refresh)
		}
	}

	p, ok, err := r.Instance().Poster(ctx, userA)
	if err != nil || !ok || p.CurrentName != testkit.ContractNameB {
		t.Fatalf("poster after observed refresh = %+v (ok %v, err %v), want current name from the observed refresh", p, ok, err)
	}
	if got := health(t, r.Instance()).LastFullPosterRefreshAt; !got.Equal(start.Add(period)) {
		t.Fatalf("last full poster refresh at %v, want %v", got, start.Add(period))
	}
}

// changeReportingFake is the scripted fake with the optional
// ingest.PosterChangeReporter: it reports the scripted changed posters
// and counts the calls.
type changeReportingFake struct {
	*testkit.FakeConnector
	changed []string
	calls   int
}

func (f *changeReportingFake) ChangedPosters(context.Context) []string {
	f.calls++
	return f.changed
}

// TestCycle_PosterChangeReporterJoinsTheObservedRefresh: for a
// connector that reports changed posters, a non-full poster refresh
// asks for the observed posters together with the changed ones,
// ascending and without duplicates, so a changed poster recall has not
// otherwise observed is refreshed before the next full refresh. A full
// refresh does not ask for changes, and a cycle with no change and
// nothing observed makes no poster call.
func TestCycle_PosterChangeReporterJoinsTheObservedRefresh(t *testing.T) {
	ctx := context.Background()
	userC := testkit.ContractPosterNativeThird
	rig := testkit.NewConnectorRig(t)
	fake := &changeReportingFake{FakeConnector: testkit.NewFakeConnector()}
	fake.SetConversations(testkit.FakeConversation(convA))
	fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userA}, Complete: true})
	fake.SetPosterReports(ingest.PosterReport{ID: userB, Name: testkit.ContractNameA})
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour, PosterRefreshPeriod: time.Hour})

	steps := []struct {
		name      string
		before    func()
		want      []testkit.FakeCall
		wantCalls int
	}{
		{"full refresh: changes not asked", func() { fake.changed = []string{userB} }, []testkit.FakeCall{callAll(userA)}, 0},
		{"a changed poster recall never observed", nil, []testkit.FakeCall{callPosters(userB)}, 1},
		{"changed and observed, deduplicated and ascending", func() {
			fake.changed = []string{userC, userB}
			fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userA, userC}, Complete: true})
		}, []testkit.FakeCall{callPosters(userB, userC)}, 1},
		{"no change, nothing observed: no poster call", func() { fake.changed = nil }, nil, 1},
	}
	for _, s := range steps {
		if s.before != nil {
			s.before()
		}
		fake.calls = 0
		fake.TakeCalls()
		r.Cycle(ctx)
		var got []testkit.FakeCall
		for _, c := range fake.TakeCalls() {
			if c.Op == testkit.FakeOpPosters {
				got = append(got, c)
			}
		}
		if !reflect.DeepEqual(got, s.want) || fake.calls != s.wantCalls {
			t.Fatalf("%s: poster calls %+v with %d ChangedPosters calls, want %+v with %d", s.name, got, fake.calls, s.want, s.wantCalls)
		}
	}
	if p, ok, err := r.Instance().Poster(ctx, userB); err != nil || !ok || p.CurrentName != testkit.ContractNameA {
		t.Fatalf("changed poster = %+v (ok %v, err %v), want it stored with its reported name", p, ok, err)
	}
}

// TestCycle_CatchUpAfterRestart: a restart mid-backfill resumes from
// the stored cursor, and messages that arrive while the process is
// down are ingested on the next cycles, with nothing duplicated.
func TestCycle_CatchUpAfterRestart(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector(testkit.WithFakeFetchClock(rig.Clock, time.Second))
	fake.SetConversations(testkit.FakeConversation(convA))
	appendMessages(fake, convA, userA, 1, 5)
	settings := connector.Settings{BackfillBudget: time.Second} // one page a cycle
	r := newRunner(t, rig, testkit.ContractInstance, fake, settings)

	r.Cycle(ctx)
	stored := ingestState(t, r.Instance(), convA).Cursor
	if stored != testkit.FakeCursor(2) {
		t.Fatalf("cursor after one page = %q, want %q", stored, testkit.FakeCursor(2))
	}

	rig.Restart(t)
	r = newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	fake.TakeCalls()
	r.Cycle(ctx)
	var first *testkit.FakeCall
	for _, c := range fake.TakeCalls() {
		if c.Op == testkit.FakeOpFetch {
			first = &c
			break
		}
	}
	if first == nil || first.Cursor != stored {
		t.Fatalf("first fetch after restart = %+v, want resume from %q", first, stored)
	}

	// Down again; three messages and an edit arrive meanwhile.
	rig.Restart(t)
	appendMessages(fake, convA, userA, 6, 3)
	fake.Append(testkit.FakeEditMessage(convA, testkit.ContractMessageID(1), testkit.ContractMessageTextEdited))
	r = newRunner(t, rig, testkit.ContractInstance, fake, settings)
	rep := r.Cycle(ctx)
	if rep.Messages[core.MessageCreated] != 3 || rep.Messages[core.MessageEdited] != 1 || rep.Messages[core.MessageUnchanged] != 0 {
		t.Fatalf("catch-up outcomes = %v, want 3 created, 1 edited, nothing re-delivered", rep.Messages)
	}
	st := ingestState(t, r.Instance(), convA)
	if n := countItems(t, rig, testkit.ContractInstance); n != 8 || st.FetchedCount != 8 {
		t.Fatalf("items %d, fetched count %d; want 8 and 8 (no duplicates)", n, st.FetchedCount)
	}
	if st.Cursor != testkit.FakeCursor(9) {
		t.Fatalf("cursor after catch-up = %q, want %q", st.Cursor, testkit.FakeCursor(9))
	}
}

// TestCycle_ErrorsAreIsolatedForEveryClass is the table: every
// error class but auth, raised by every contract method, is recorded as
// that conversation's or that instance's last error, and never stops the
// other conversation or the other instance (a conversation's
// rate_limited failure also marks its own instance rate limited, never
// the other instance). A failed backfill page is
// not counted in the report's BackfillPages. An auth failure of any
// method stops the instance's cycle instead
// (TestCycle_AuthFailureStopsTheRestOfTheCycle).
func TestCycle_ErrorsAreIsolatedForEveryClass(t *testing.T) {
	type scope int
	const (
		perConversation   scope = iota
		instanceAborts          // the cycle stops before any message
		instanceAfterWork       // work already done stands
	)
	ops := []struct {
		op    testkit.FakeOp
		scope scope
	}{
		{testkit.FakeOpFetch, perConversation},
		{testkit.FakeOpMembership, perConversation},
		{testkit.FakeOpStartCycle, instanceAborts},
		{testkit.FakeOpConversations, instanceAborts},
		{testkit.FakeOpPosters, instanceAfterWork},
		{testkit.FakeOpEndCycle, instanceAfterWork},
	}
	for _, op := range ops {
		for _, class := range ingest.ErrorClasses() {
			if class == ingest.ClassAuth {
				continue
			}
			t.Run(string(op.op)+"/"+string(class), func(t *testing.T) {
				ctx := context.Background()
				rig := testkit.NewConnectorRig(t)
				failing := testkit.NewFakeConnector()
				healthy := testkit.NewFakeConnector()
				for _, f := range []*testkit.FakeConnector{failing, healthy} {
					f.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
					f.SetMembership(convA, ingest.MembershipReport{Members: []string{userA}, Complete: true})
					f.SetMembership(convB, ingest.MembershipReport{Members: []string{userB}, Complete: true})
					appendMessages(f, convA, userA, 1, 1)
					appendMessages(f, convB, userB, 2, 1)
				}
				settings := connector.Settings{BackfillBudget: time.Hour}
				rFail := newRunner(t, rig, testkit.ContractInstance, failing, settings)
				rOK := newRunner(t, rig, testkit.ContractInstanceOther, healthy, settings)
				if op.scope == instanceAborts {
					// A first good cycle, so there are stored membership
					// rows and conversations for the abort to leave alone.
					connector.CycleAll(ctx, rFail, rOK)
				}

				failing.TakeCalls()
				cause := &ingest.Error{Class: class, Line: 12}
				failing.SetError(op.op, convA, cause)
				reps := connector.CycleAll(ctx, rFail, rOK)

				// The other instance is untouched.
				if reps[1].State != core.ConnectorStateOK || countItems(t, rig, testkit.ContractInstanceOther) != 2 {
					t.Fatalf("other instance: state %q, items %d; want ok and 2", reps[1].State, countItems(t, rig, testkit.ContractInstanceOther))
				}

				ci := rFail.Instance()
				h := health(t, ci)
				switch op.scope {
				case perConversation:
					if class == ingest.ClassRateLimited {
						// A source limits the instance, not one
						// conversation: the failure stays A's (below) and
						// also marks this instance, never the other one
						// (runner_recovery_test.go pins the mark).
						if !h.RateLimited || !reps[0].RateLimited || reps[0].InstanceError != nil || reps[1].RateLimited {
							t.Fatalf("health %+v, reports limited %v / other %v, instance error %v; want this instance marked, the other not, no instance error",
								h, reps[0].RateLimited, reps[1].RateLimited, reps[0].InstanceError)
						}
					} else if h.State == string(class) {
						t.Fatalf("instance health = %q: a conversation failure became instance-wide", h.State)
					}
					if op.op == testkit.FakeOpFetch {
						if got := ingestState(t, ci, convA).LastErrorClass; got != string(class) {
							t.Fatalf("conversation A last error = %q, want %q", got, class)
						}
					} else {
						snap, ok, err := ci.MembershipSnapshot(ctx, convA)
						if err != nil || !ok || snap.LastAttemptOK || snap.LastErrorClass != string(class) {
							t.Fatalf("conversation A snapshot = %+v (ok %v, err %v), want failed with %q", snap, ok, err, class)
						}
					}
					// Conversation B carried on.
					b := ingestState(t, ci, convB)
					if b.LastErrorClass != "" || b.FetchedCount != 1 {
						t.Fatalf("conversation B state %+v, want synced with no error", b)
					}
					if snap, _, _ := ci.MembershipSnapshot(ctx, convB); !snap.LastAttemptOK {
						t.Fatalf("conversation B snapshot %+v, want ok", snap)
					}
					// Only pages actually fetched and stored count: a
					// failed backfill Fetch of A is not a backfill page.
					wantPages := 2
					if op.op == testkit.FakeOpFetch {
						wantPages = 1
					}
					if reps[0].BackfillPages != wantPages {
						t.Fatalf("backfill pages = %d, want %d", reps[0].BackfillPages, wantPages)
					}
				case instanceAborts, instanceAfterWork:
					if h.State != string(class) || h.ErrorDetail != cause.HealthDetail() {
						t.Fatalf("instance health = (%q, %q), want (%q, %q)", h.State, h.ErrorDetail, class, cause.HealthDetail())
					}
					if !errors.Is(reps[0].InstanceError, cause) {
						t.Fatalf("report instance error = %v, want the injected error", reps[0].InstanceError)
					}
					wantItems := int64(2)
					if op.scope == instanceAfterWork && !h.LastSuccessfulCycleAt.IsZero() {
						t.Fatalf("a cycle with an instance-wide failure was stamped successful")
					}
					if countItems(t, rig, testkit.ContractInstance) != wantItems {
						t.Fatalf("items = %d, want %d", countItems(t, rig, testkit.ContractInstance), wantItems)
					}
				}
				if op.scope == instanceAborts {
					for _, c := range failing.TakeCalls() {
						if c.Op == testkit.FakeOpFetch || c.Op == testkit.FakeOpMembership {
							t.Fatalf("aborted cycle still called %s", c.Op)
						}
					}
					for _, conv := range []string{convA, convB} {
						snap, _, _ := ci.MembershipSnapshot(ctx, conv)
						if snap.LastAttemptOK || snap.LastErrorClass != string(class) {
							t.Fatalf("snapshot of %s after abort = %+v, want failed with %q", conv, snap, class)
						}
						ms, _ := ci.Memberships(ctx, conv)
						if len(ms) != 1 || !ms[0].IsCurrent {
							t.Fatalf("memberships of %s after abort = %+v, want the stored row unchanged", conv, ms)
						}
					}
				}
			})
		}
	}
}

// TestCycle_NonConnectorErrorCountsAsInternal: an error that is not an
// *ingest.Error is recorded as the internal class, with no detail (its
// text may carry source data).
func TestCycle_NonConnectorErrorCountsAsInternal(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetError(testkit.FakeOpStartCycle, "", errors.New(testkit.ContractNameA))
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{})
	r.Cycle(ctx)
	if h := health(t, r.Instance()); h.State != string(ingest.ClassInternal) || h.ErrorDetail != "" {
		t.Fatalf("health = (%q, %q), want (%q, \"\")", h.State, h.ErrorDetail, ingest.ClassInternal)
	}
}

// TestCycle_UnchangedCursorStopsTheConversationForTheCycle: a page
// whose cursor equals the one it was fetched from is no progress,
// whether it comes while polling or while backfilling. Its messages are
// stored (once: later re-deliveries change nothing), that conversation
// is fetched no further this cycle and its stored cursor stays put, and
// the other conversation carries on. The context deadline only bounds a
// regression that would fetch forever.
func TestCycle_UnchangedCursorStopsTheConversationForTheCycle(t *testing.T) {
	cases := []struct {
		name string
		// polling stalls A after a first cycle has caught both up;
		// otherwise A stalls on its first backfill page.
		polling   bool
		wantItems int64
		wantState string
	}{
		{"polling", true, 4, core.ConnectorStateOK},
		{"backfill", false, 2, core.ConnectorStateBackfilling},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector(testkit.WithFakeFetchClock(rig.Clock, time.Second))
			fake.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
			appendMessages(fake, convA, userA, 1, 1)
			appendMessages(fake, convB, userB, 2, 1)
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
			ci := r.Instance()
			if tc.polling {
				r.Cycle(ctx)
				appendMessages(fake, convA, userA, 3, 1)
				appendMessages(fake, convB, userB, 4, 1)
			}
			fake.SetStalled(convA, true)
			stalledAt := ingestState(t, ci, convA).Cursor

			for cycle := 1; cycle <= 2; cycle++ {
				fake.TakeCalls()
				rep := r.Cycle(ctx)
				if ctx.Err() != nil {
					t.Fatalf("cycle %d did not stop fetching the stalled conversation", cycle)
				}
				var fetchesA []testkit.FakeCall
				for _, c := range fake.TakeCalls() {
					if c.Op == testkit.FakeOpFetch && c.ConversationID == convA {
						fetchesA = append(fetchesA, c)
					}
				}
				if len(fetchesA) != 1 || fetchesA[0].Cursor != stalledAt {
					t.Fatalf("cycle %d: fetches of A %+v, want exactly one from %q", cycle, fetchesA, stalledAt)
				}
				if got := countItems(t, rig, testkit.ContractInstance); got != tc.wantItems {
					t.Fatalf("cycle %d: stored items = %d, want %d (the stalled page stored once)", cycle, got, tc.wantItems)
				}
				if st := ingestState(t, ci, convA); st.Cursor != stalledAt {
					t.Fatalf("cycle %d: A's cursor moved to %q, want %q", cycle, st.Cursor, stalledAt)
				}
				if st := ingestState(t, ci, convB); !st.BackfillComplete {
					t.Fatalf("cycle %d: B state %+v, want caught up", cycle, st)
				}
				if rep.State != tc.wantState {
					t.Fatalf("cycle %d: state %q, want %q", cycle, rep.State, tc.wantState)
				}
			}
		})
	}
}

// TestCycle_MembershipFailureWithAndWithoutAPartialReport: a Membership
// error is that conversation's alone. With no report the rows stay as
// they were; with a partial (non-zero) report its rows are applied and
// members who became current are refreshed as observed posters; a
// partial report the core cannot apply falls back to recording the
// failed attempt alone. In every case the snapshot records a failed
// attempt with the connector's class, keeping the last successful
// snapshot's time and completeness, the conversation is reported as
// failed rather than refreshed, and health stays ok.
func TestCycle_MembershipFailureWithAndWithoutAPartialReport(t *testing.T) {
	userC := testkit.ContractPosterNativeThird
	cases := []struct {
		name      string
		partial   ingest.MembershipReport
		wantRows  map[string]bool
		wantCalls []testkit.FakeCall // observed poster refresh
	}{
		{"no report: rows unchanged", ingest.MembershipReport{},
			map[string]bool{userA: true, userC: true}, nil},
		{"partial report: rows applied, the joining member observed",
			ingest.MembershipReport{Members: []string{userA, userB}, NonMembers: []string{userC}},
			map[string]bool{userA: true, userB: true, userC: false}, []testkit.FakeCall{callPosters(userB)}},
		{"partial report in which nobody is a member", ingest.MembershipReport{Complete: true},
			map[string]bool{userA: false, userC: false}, nil},
		{"partial report with an invalid ID: the failed attempt alone",
			ingest.MembershipReport{Members: []string{userB, ""}, Complete: true},
			map[string]bool{userA: true, userC: true}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rig := testkit.NewConnectorRig(t)
			fake := testkit.NewFakeConnector()
			fake.SetConversations(testkit.FakeConversation(convA), testkit.FakeConversation(convB))
			fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userA, userC}, Complete: true})
			fake.SetMembership(convB, ingest.MembershipReport{Members: []string{userA}, Complete: true})
			r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour, PosterRefreshPeriod: time.Hour})
			ci := r.Instance()
			r.Cycle(ctx)
			succeeded := rig.Clock.Now()

			rig.Clock.Advance(time.Minute)
			// A class that does not mark the instance (a rate_limited
			// failure would; runner_recovery_test.go).
			cause := ingest.NewError(ingest.ClassSourceUnavailable, "")
			fake.SetMembershipFailure(convA, tc.partial, cause)
			fake.TakeCalls()
			rep := r.Cycle(ctx)

			if !errors.Is(rep.ConversationErrors[convA], cause) || !reflect.DeepEqual(rep.MembershipRefreshed, []string{convB}) {
				t.Fatalf("report: conversation errors %v, refreshed %v; want A failed with the connector's error and only B refreshed",
					rep.ConversationErrors, rep.MembershipRefreshed)
			}
			if got := testkit.MemberRows(t, ci, convA); !reflect.DeepEqual(got, tc.wantRows) {
				t.Fatalf("rows of A (native -> current) = %v, want %v", got, tc.wantRows)
			}
			snap, _, err := ci.MembershipSnapshot(ctx, convA)
			want := core.MembershipSnapshot{
				ConversationRef: testkit.ContractConversationRef, LastSuccessfulAt: succeeded, Complete: true,
				LastAttemptAt: rig.Clock.Now(), LastErrorClass: string(ingest.ClassSourceUnavailable),
			}
			if err != nil || !reflect.DeepEqual(snap, want) {
				t.Fatalf("snapshot of A = %+v (err %v), want %+v", snap, err, want)
			}
			var posterCalls []testkit.FakeCall
			for _, c := range fake.TakeCalls() {
				if c.Op == testkit.FakeOpPosters {
					posterCalls = append(posterCalls, c)
				}
			}
			if !reflect.DeepEqual(posterCalls, tc.wantCalls) {
				t.Fatalf("poster calls %+v, want %+v", posterCalls, tc.wantCalls)
			}
			if h := health(t, ci); h.State != core.ConnectorStateOK {
				t.Fatalf("health = %q, want ok: a membership failure is not instance-wide", h.State)
			}
		})
	}
}

// TestCycle_PartWayFailureKeepsWhatWasReadThenRecovers follows the
// contract for a source that fails part-way through a read: what was
// read before the failure is kept (messages, the partial membership),
// the EndCycle error is the instance's health with its line as the
// detail, and the cycle is not stamped successful. Once the source is
// fixed the next cycle reads on and health is ok again.
func TestCycle_PartWayFailureKeepsWhatWasReadThenRecovers(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetConversations(testkit.FakeConversation(convA))
	appendMessages(fake, convA, userA, 1, 3)
	cause := &ingest.Error{Class: ingest.ClassMalformedSource, Line: 7}
	fake.SetMembershipFailure(convA, ingest.MembershipReport{Members: []string{userB}, Complete: true}, cause)
	fake.SetError(testkit.FakeOpEndCycle, "", cause)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	ci := r.Instance()

	r.Cycle(ctx)
	h := health(t, ci)
	if h.State != string(ingest.ClassMalformedSource) || h.ErrorDetail != "line 7" || !h.LastSuccessfulCycleAt.IsZero() {
		t.Fatalf("health = %+v, want malformed_source with detail \"line 7\" and no successful cycle", h)
	}
	if n := countItems(t, rig, testkit.ContractInstance); n != 3 {
		t.Fatalf("stored items = %d, want the 3 read before the failure", n)
	}
	if got := testkit.MemberRows(t, ci, convA); !reflect.DeepEqual(got, map[string]bool{userB: true}) {
		t.Fatalf("rows = %v, want the partial report applied", got)
	}
	if snap, _, _ := ci.MembershipSnapshot(ctx, convA); snap.LastAttemptOK || !snap.LastSuccessfulAt.IsZero() ||
		snap.LastErrorClass != string(ingest.ClassMalformedSource) {
		t.Fatalf("snapshot = %+v, want a failed attempt and no successful snapshot", snap)
	}

	fake.SetError(testkit.FakeOpMembership, convA, nil)
	fake.SetError(testkit.FakeOpEndCycle, "", nil)
	fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userB}, Complete: true})
	appendMessages(fake, convA, userA, 4, 1)
	rig.Clock.Advance(time.Minute)
	r.Cycle(ctx)
	h = health(t, ci)
	if h.State != core.ConnectorStateOK || h.ErrorDetail != "" || !h.LastSuccessfulCycleAt.Equal(rig.Clock.Now()) {
		t.Fatalf("health after the fix = %+v, want ok with no detail, stamped now", h)
	}
	if n := countItems(t, rig, testkit.ContractInstance); n != 4 {
		t.Fatalf("stored items after the fix = %d, want 4", n)
	}
	if snap, _, _ := ci.MembershipSnapshot(ctx, convA); !snap.LastAttemptOK {
		t.Fatalf("snapshot after the fix = %+v, want ok", snap)
	}
}

// TestCycle_IngestGateBlocksMessagesNotMembershipOrPosters checks that
// during an upgrade window a cycle fetches and stores no message
// and queues no work, yet membership and poster records update; when
// the gate clears the next cycle catches up.
func TestCycle_IngestGateBlocksMessagesNotMembershipOrPosters(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetConversations(testkit.FakeConversation(convA))
	fake.SetMembership(convA, ingest.MembershipReport{Members: []string{userB}, Complete: true})
	fake.SetPosterReports(ingest.PosterReport{ID: userB, Name: testkit.ContractNameB})
	appendMessages(fake, convA, userA, 1, 3)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	ci := r.Instance()

	rig.Gate.Close()
	rep := r.Cycle(ctx)
	if !rep.Gated {
		t.Fatalf("report Gated = false with the gate closed")
	}
	for _, c := range fake.TakeCalls() {
		if c.Op == testkit.FakeOpFetch {
			t.Fatalf("a gated cycle fetched messages: %+v", c)
		}
	}
	if n := countItems(t, rig, testkit.ContractInstance); n != 0 {
		t.Fatalf("gated cycle stored %d items", n)
	}
	for _, k := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
		if n := pendingTotal(t, rig, k); n != 0 {
			t.Fatalf("gated cycle queued %d %s rows", n, k)
		}
	}
	if st := ingestState(t, ci, convA); st.Cursor != "" || st.BackfillComplete {
		t.Fatalf("gated cycle moved the cursor: %+v", st)
	}
	ms, err := ci.Memberships(ctx, convA)
	if err != nil || len(ms) != 1 || !ms[0].IsCurrent {
		t.Fatalf("memberships during the window = %+v (err %v), want the member recorded", ms, err)
	}
	if p, ok, _ := ci.Poster(ctx, userB); !ok || p.CurrentName != testkit.ContractNameB {
		t.Fatalf("poster during the window = %+v (ok %v), want the report applied", p, ok)
	}
	if h := health(t, ci); ingest.ErrorClass(h.State).Valid() {
		t.Fatalf("a gated cycle recorded error health %q", h.State)
	}

	rig.Gate.Open()
	rep = r.Cycle(ctx)
	if rep.Gated || countItems(t, rig, testkit.ContractInstance) != 3 || !ingestState(t, ci, convA).BackfillComplete {
		t.Fatalf("after the window: gated %v, items %d; want every message caught up", rep.Gated, countItems(t, rig, testkit.ContractInstance))
	}
}

// TestCycle_StoresMessagesWithNoSidecar: the rig has no embedder and
// no chunker, yet a cycle stores messages (searchable lexically) and
// queues their chunk and embed work for when the sidecars return.
func TestCycle_StoresMessagesWithNoSidecar(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector()
	fake.SetConversations(testkit.FakeConversation(convA))
	fake.Append(testkit.FakeNewMessage(convA, testkit.ContractMessageNative, userA, testkit.ContractMessageText))
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	r.Cycle(ctx)

	hits, err := rig.Handle.Store.LexicalSearch(ctx, testkit.ContractTextTokenOriginal, store.ListFilter{Source: testkit.ContractInstance}, 0)
	if err != nil || len(hits) != 1 {
		t.Fatalf("lexical hits = %d (err %v), want 1", len(hits), err)
	}
	for _, k := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
		if n := pendingTotal(t, rig, k); n != 1 {
			t.Fatalf("%s rows = %d, want 1 queued", k, n)
		}
	}
}

// TestCycle_ReplyFindsItsRootThroughTheConnectorsExternalIDs: the
// runner hands the core its connector's external-ID composition, so a
// reply re-keys a stored root whose external ID the core's default
// composition would not find.
func TestCycle_ReplyFindsItsRootThroughTheConnectorsExternalIDs(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector(testkit.WithFakeExternalIDs(testkit.FakeExternalIDReversed))
	fake.SetConversations(testkit.FakeConversation(convA))
	root := testkit.FakeNewMessage(convA, testkit.ContractMessageID(1), userA, testkit.ContractMessageText)
	fake.Append(root)
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	r.Cycle(ctx)

	reply := testkit.FakeNewMessage(convA, testkit.ContractMessageID(2), userB, testkit.ContractMessageTextOther)
	reply.ThreadRootID = root.ID
	fake.Append(reply)
	r.Cycle(ctx)

	ext, err := testkit.FakeExternalIDReversed(convA, root.ID)
	if err != nil {
		t.Fatalf("FakeExternalIDReversed: %v", err)
	}
	it, err := rig.Handle.Store.LookupItemByExternalID(ctx, testkit.ContractInstance, ext)
	if err != nil {
		t.Fatalf("root %s: %v", ext, err)
	}
	var meta map[string]any
	if err := json.Unmarshal([]byte(it.MetadataJSON), &meta); err != nil {
		t.Fatalf("root metadata %q: %v", it.MetadataJSON, err)
	}
	if got := meta[coretype.MetaThreadKey]; got != root.ID {
		t.Fatalf("root thread key = %v, want its own ID %s after its reply", got, root.ID)
	}
}

// threadTrackingFake is the scripted fake with the optional
// ingest.ThreadTracker: it keeps the read side the runner hands it,
// counting the hand-overs, and returns with each page the marks
// scripted for the cursor the page was fetched from.
type threadTrackingFake struct {
	*testkit.FakeConnector
	state     ingest.ThreadState
	handovers int
	marks     map[string][]ingest.ThreadMark
}

func (f *threadTrackingFake) UseThreadState(s ingest.ThreadState) {
	f.state = s
	f.handovers++
}

func (f *threadTrackingFake) Fetch(ctx context.Context, conversationID, cursor string) (ingest.FetchResult, error) {
	res, err := f.FakeConnector.Fetch(ctx, conversationID, cursor)
	if err == nil {
		res.ThreadMarks = f.marks[cursor]
	}
	return res, err
}

// trackedRoots reads, through the read side the runner handed the
// connector, the root IDs of conv's marks.
func trackedRoots(t *testing.T, f *threadTrackingFake, conv string) []string {
	t.Helper()
	ms, err := f.state.ThreadMarks(context.Background(), conv, time.Unix(0, 0), testkit.ContractEpoch.Add(time.Hour))
	if err != nil {
		t.Fatalf("ThreadMarks(%s): %v", conv, err)
	}
	roots := []string{}
	for _, m := range ms {
		roots = append(roots, m.RootID)
	}
	return roots
}

// TestCycle_PageMarksAreRecordedOnlyOnceThePageIsStored: the runner
// hands a thread-tracking connector core's read side once, when it is
// built (again after a restart), and records a page's thread marks with
// its cursor only once every message of the page is stored. A page cut
// short after its first message is stored (the gate closing, a message
// the core cannot take), a failed fetch, and a page whose marks core
// refuses each record no mark and leave the cursor; the next clean
// cycle records every page's marks, which the read side then returns,
// also after a restart.
func TestCycle_PageMarksAreRecordedOnlyOnceThePageIsStored(t *testing.T) {
	ctx := context.Background()
	id := testkit.ContractMessageID
	mark := func(root, reply int) ingest.ThreadMark {
		return ingest.ThreadMark{
			RootID: id(root), RootTime: testkit.ContractEpoch.Add(time.Duration(root) * time.Second),
			LatestReplyID: id(reply), LatestReplyTime: testkit.ContractEpoch.Add(time.Duration(reply) * time.Second),
		}
	}
	rig := testkit.NewConnectorRig(t)
	// cutAt, when set, is the message whose external ID cuts its page
	// short: by closing the gate, or by failing.
	var cutAt string
	var cutByGate bool
	externalIDs := func(conv, msg string) (string, error) {
		if msg == cutAt {
			if cutByGate {
				rig.Gate.Close()
			} else {
				return "", ingest.NewError(ingest.ClassMalformedSource, "test: message refused")
			}
		}
		return testkit.FakeExternalID(conv, msg), nil
	}
	fake := &threadTrackingFake{
		FakeConnector: testkit.NewFakeConnector(testkit.WithFakeExternalIDs(externalIDs)),
		marks: map[string][]ingest.ThreadMark{
			"":                    {mark(1, 2)},
			testkit.FakeCursor(2): {mark(3, 4)},
		},
	}
	fake.SetConversations(testkit.FakeConversation(convA))
	appendMessages(fake.FakeConnector, convA, userA, 1, 4) // two pages
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	if fake.handovers != 1 || fake.state == nil {
		t.Fatalf("read side handed over %d times before any cycle, want once", fake.handovers)
	}
	if got := trackedRoots(t, fake, convA); len(got) != 0 {
		t.Fatalf("marks before any cycle = %v, want none", got)
	}

	refused := []struct {
		name   string
		before func()
		after  func()
		stored int64             // items stored once the step's cycle ends
		class  ingest.ErrorClass // the conversation's error; none when gated
	}{
		{"the gate closes before the page's second message",
			func() { cutAt, cutByGate = id(2), true },
			func() { cutAt = ""; rig.Gate.Open() }, 1, ""},
		{"core refuses the page's second message",
			func() { cutAt, cutByGate = id(2), false },
			func() { cutAt = "" }, 1, ingest.ClassMalformedSource},
		{"the fetch fails",
			func() {
				fake.SetError(testkit.FakeOpFetch, convA, ingest.NewError(ingest.ClassSourceUnavailable, "test: fetch failed"))
			},
			func() { fake.SetError(testkit.FakeOpFetch, convA, nil) }, 1, ingest.ClassSourceUnavailable},
		{"core refuses the page's marks",
			func() { fake.marks[""] = []ingest.ThreadMark{mark(1, 2), {RootID: id(5)}} },
			func() { fake.marks[""] = []ingest.ThreadMark{mark(1, 2)} }, 2, ingest.ClassMalformedSource},
	}
	for _, step := range refused {
		t.Run(step.name, func(t *testing.T) {
			step.before()
			rep := r.Cycle(ctx)
			step.after()
			if rep.Gated != (step.class == "") {
				t.Fatalf("report Gated = %v, want %v", rep.Gated, step.class == "")
			}
			if got := ingest.ClassOf(rep.ConversationErrors[convA]); got != step.class {
				t.Fatalf("conversation error class %q (%v), want %q", got, rep.ConversationErrors[convA], step.class)
			}
			if n := countItems(t, rig, testkit.ContractInstance); n != step.stored {
				t.Fatalf("stored items = %d, want %d", n, step.stored)
			}
			if got := trackedRoots(t, fake, convA); len(got) != 0 {
				t.Fatalf("marks = %v, want none: the page was not stored whole", got)
			}
			if st := ingestState(t, r.Instance(), convA); st.Cursor != "" {
				t.Fatalf("cursor = %q, want none: the page was not stored whole", st.Cursor)
			}
		})
	}

	rep := r.Cycle(ctx)
	if len(rep.ConversationErrors) != 0 || rep.Gated {
		t.Fatalf("clean cycle: errors %v, gated %v", rep.ConversationErrors, rep.Gated)
	}
	want := []string{id(1), id(3)}
	if got := trackedRoots(t, fake, convA); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks after a clean cycle = %v, want %v", got, want)
	}
	if st := ingestState(t, r.Instance(), convA); st.Cursor != testkit.FakeCursor(4) || !st.BackfillComplete {
		t.Fatalf("ingest state after a clean cycle = %+v, want caught up at %q", st, testkit.FakeCursor(4))
	}

	rig.Restart(t)
	newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour})
	if fake.handovers != 2 {
		t.Fatalf("read side handed over %d times after a restart, want 2", fake.handovers)
	}
	if got := trackedRoots(t, fake, convA); !reflect.DeepEqual(got, want) {
		t.Fatalf("marks after a restart = %v, want %v", got, want)
	}
}

// TestRun_CyclesAtTheIntervalUntilTheContextEnds: the loop starts a
// cycle every interval on the core clock (start to start), sleeping
// only the remainder, and returns nil once its context ends.
func TestRun_CyclesAtTheIntervalUntilTheContextEnds(t *testing.T) {
	const interval = time.Minute
	rig := testkit.NewConnectorRig(t)
	fake := testkit.NewFakeConnector(testkit.WithFakeFetchClock(rig.Clock, time.Second))
	fake.SetConversations(testkit.FakeConversation(convA)) // one empty page a cycle: 1s
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var starts []time.Time
	r := newRunner(t, rig, testkit.ContractInstance, fake, connector.Settings{BackfillBudget: time.Hour},
		connector.WithCycleHook(func(rep connector.CycleReport) {
			starts = append(starts, rep.Started)
			if len(starts) == 3 {
				cancel()
			}
		}))

	if err := r.Run(ctx, interval); err != nil {
		t.Fatalf("Run = %v, want nil when the context ends", err)
	}
	if len(starts) != 3 {
		t.Fatalf("ran %d cycles, want 3", len(starts))
	}
	for i := 1; i < len(starts); i++ {
		if d := starts[i].Sub(starts[i-1]); d != interval {
			t.Fatalf("cycle %d started %v after the previous, want %v", i+1, d, interval)
		}
	}
	if got, want := rig.Clock.Sleeps(), []time.Duration{interval - time.Second, interval - time.Second}; !reflect.DeepEqual(got, want) {
		t.Fatalf("sleeps = %v, want %v", got, want)
	}
	if err := r.Run(ctx, 0); err == nil {
		t.Fatalf("Run with a zero interval: nil error, want a refusal")
	}
}

// TestRunAll_EachInstanceCyclesUntilTheContextEnds: RunAll runs every
// instance's loop, a failing instance does not stop the other, and it
// returns nil once the context ends.
func TestRunAll_EachInstanceCyclesUntilTheContextEnds(t *testing.T) {
	for _, mode := range []string{"source failure", "purge refusal", "purge failure"} {
		t.Run(mode, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			observeRunnerPurge(t, rig)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var mu sync.Mutex
			counts := map[string]int{}
			hook := connector.WithCycleHook(func(rep connector.CycleReport) {
				mu.Lock()
				defer mu.Unlock()
				counts[rep.Instance]++
				if counts[testkit.ContractInstance] >= 2 && counts[testkit.ContractInstanceOther] >= 2 {
					cancel()
				}
			})
			failing := testkit.NewFakeConnector()
			failing.SetError(testkit.FakeOpStartCycle, "", ingest.NewError(ingest.ClassSourceUnavailable, ""))
			var failingConn ingest.Connector = failing
			if mode != "source failure" {
				seedPurgeConversations(t, rig, convA, convB)
				failing.SetError(testkit.FakeOpStartCycle, "", nil)
				failing.SetExhaustiveListing(true)
				failingConn = &testkit.FakeExhaustiveConnector{FakeConnector: failing}
				if mode == "purge refusal" {
					failing.SetConversations(testkit.FakeConversation(testkit.ContractConversationNativeExcluded))
				} else {
					failing.SetConversations(testkit.FakeConversation(convA))
					execSQL(t, rig, `CREATE TRIGGER block_instance_purge BEFORE DELETE ON items BEGIN SELECT RAISE(ABORT, 'test refusal'); END`)
				}
			}
			healthy := testkit.NewFakeConnector()
			healthy.SetConversations(testkit.FakeConversation(convA))
			healthy.Append(testkit.FakeNewMessage(convA, testkit.ContractMessageNative, userA, testkit.ContractMessageText))
			rFail := newRunner(t, rig, testkit.ContractInstance, failingConn, connector.Settings{}, hook)
			rOK := newRunner(t, rig, testkit.ContractInstanceOther, healthy, connector.Settings{BackfillBudget: time.Hour}, hook)

			if err := connector.RunAll(ctx, time.Minute, rFail, rOK); err != nil {
				t.Fatalf("RunAll = %v, want nil when the context ends", err)
			}
			if countItems(t, rig, testkit.ContractInstanceOther) != 1 {
				t.Fatalf("healthy instance stored %d items, want 1", countItems(t, rig, testkit.ContractInstanceOther))
			}
			if counts[testkit.ContractInstance] < 2 || counts[testkit.ContractInstanceOther] < 2 {
				t.Fatal("independent loops did not both cycle before the deadline")
			}
			if mode != "source failure" {
				p := runnerPurge(t, rFail.Instance())
				if mode == "purge refusal" {
					if p.State != core.ConnectorPurgePending || p.RefusedPopulationSize != 2 {
						t.Fatalf("missing refusal: %+v", p)
					}
				} else if p.State != core.ConnectorPurgeRunning || health(t, rFail.Instance()).State != string(ingest.ClassInternal) {
					t.Fatalf("missing internal running failure: %+v", p)
				}
				if countItems(t, rig, testkit.ContractInstance) != 2 {
					t.Fatal("peer ingest changed failing instance's items")
				}
			}
		})
	}
}

func TestRunAll_PeerIngestsWhilePurgeIsHeldBetweenBatches(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	records := observeRunnerPurge(t, rig)
	c := testkit.ContractConversationNativeExcluded
	seedPurgeConversations(t, rig, convA, convB, c)
	// A separate store clock keeps the batch wait deterministic even while
	// the peer loop advances the shared connector clock.
	batchClock := testkit.NewTestClock(rig.Clock.Now())
	rig.Handle.Store.SetClock(batchClock.Now)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	held, done := make(chan struct{}), make(chan struct{})
	rig.Handle.Store.SetTopicSleep(func(ctx context.Context, _ time.Duration) error {
		close(held) // first committed deletion, next batch waiting outside SQL
		<-ctx.Done()
		return ctx.Err()
	})
	blocked := testkit.NewFakeExhaustiveConnector(testkit.WithFakeExhaustiveListing(true))
	blocked.SetConversations(testkit.FakeConversation(convA))
	rPurge := newRunner(t, rig, testkit.ContractInstance, blocked, connector.Settings{BackfillBudget: time.Hour})
	peer := testkit.NewFakeConnector()
	seedTwoConversations(peer)
	peer.SetConversations(testkit.FakeConversation(convA))
	peer.SetCallHook(func(call testkit.FakeCall) {
		if call.Op == testkit.FakeOpStartCycle {
			select {
			case <-held:
			case <-ctx.Done():
			}
		}
	})
	reports := make(chan connector.CycleReport, 1)
	rPeer := newRunner(t, rig, testkit.ContractInstanceOther, peer, connector.Settings{BackfillBudget: time.Hour}, connector.WithCycleHook(func(rep connector.CycleReport) {
		reports <- rep
		<-ctx.Done() // no second cycle races with the held-state assertions
	}))
	var runErr error
	go func() { defer close(done); runErr = connector.RunAll(ctx, time.Minute, rPurge, rPeer) }()
	// Cancellation releases both holds; join before the rig's store cleanup.
	join := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Error("RunAll did not stop after cancellation")
		}
	}
	t.Cleanup(join)
	select {
	case rep := <-reports:
		requirePurgeCycleOK(t, rep)
	case <-ctx.Done():
		t.Fatal("peer did not ingest while purge was held")
	}
	if p := runnerPurge(t, rPurge.Instance()); p.State != core.ConnectorPurgeRunning || p.ConversationCount != 2 {
		t.Fatalf("not observing an unfinished purge: %+v", p)
	}
	requirePurgeRefs(t, rig, false, c)
	if countItems(t, rig, testkit.ContractInstanceOther) != 1 || countItems(t, rig, testkit.ContractInstance) != 2 {
		t.Fatal("peer failed to progress independently or wrote across instances")
	}
	if _, exists, err := rPeer.Instance().Purge(t.Context()); exists || err != nil {
		t.Fatal("peer acquired another instance's purge")
	}
	if len(convItems(t, rig, convA)) != 1 || len(convItems(t, rig, c)) != 1 || len(convItems(t, rig, convB)) != 0 {
		t.Fatal("held purge changed the wrong conversation")
	}
	committed := 0
	for _, rec := range records.Records() {
		if rec.Kind == store.TopicTxConnectorPurge && rec.Committed {
			committed++
		}
	}
	if committed != 1 {
		t.Fatalf("held prefix has %d committed batches, want 1", committed)
	}
	join()
	if runErr != nil {
		t.Fatal(runErr)
	}
}

// observeRunnerPurge keeps the shared transaction checks installed, including
// after reopen. The existing spacing seam advances time without a real wait.
func observeRunnerPurge(t *testing.T, rig *testkit.ConnectorRig) *testkit.TopicTxRecorder {
	t.Helper()
	rig.Handle.Store.SetClock(rig.Clock.Now)
	rig.Handle.Store.SetTopicSleep(func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		rig.Clock.Advance(d)
		return nil
	})
	return testkit.RecordTopicTx(t, rig.Handle.Store)
}

func seedPurgeConversations(t *testing.T, rig *testkit.ConnectorRig, ids ...string) *testkit.FakeConnector {
	t.Helper()
	f := testkit.NewFakeConnector()
	var convs []ingest.Conversation
	for i, id := range ids {
		convs = append(convs, testkit.FakeConversation(id))
		f.SetMembership(id, ingest.MembershipReport{Members: []string{userA}, Complete: true})
		appendMessages(f, id, userA, i+1, 1)
	}
	f.SetConversations(convs...)
	r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
	requirePurgeCycleOK(t, r.Cycle(t.Context()))
	f.TakeCalls()
	return f
}

func requirePurgeCycleOK(t *testing.T, rep connector.CycleReport) {
	t.Helper()
	if rep.InstanceError != nil || len(rep.ConversationErrors) != 0 || rep.State != core.ConnectorStateOK {
		t.Fatalf("cycle state %q, instance error %v, conversation errors %v", rep.State, rep.InstanceError, rep.ConversationErrors)
	}
}

func runnerPurge(t *testing.T, ci *core.ConnectorInstance) core.ConnectorPurge {
	t.Helper()
	p, exists, err := ci.Purge(t.Context())
	if err != nil || !exists {
		t.Fatalf("Purge: exists=%v err=%v", exists, err)
	}
	return p
}

// Only these two durable relations are read here; deletion-table audits belong
// to the store suite. No expected set is derived from current inclusion flags.
func purgeRefs(t *testing.T, rig *testkit.ConnectorRig, population bool) []string {
	t.Helper()
	query := `SELECT conversation_ref FROM connector_purge_conversations WHERE instance = ? ORDER BY conversation_ref`
	if population {
		query = `SELECT conversation_ref FROM connector_purge_population WHERE instance = ? ORDER BY conversation_ref`
	}
	rows, err := rig.Handle.Store.DB().QueryContext(t.Context(), query, testkit.ContractInstance)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var refs []string
	for rows.Next() {
		var ref string
		if err := rows.Scan(&ref); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return refs
}

func requirePurgeRefs(t *testing.T, rig *testkit.ConnectorRig, population bool, ids ...string) {
	t.Helper()
	var want []string
	for _, id := range ids {
		want = append(want, testkit.ContractInstance+":"+id)
	}
	if got := purgeRefs(t, rig, population); !reflect.DeepEqual(got, want) {
		t.Fatalf("purge refs (population=%v) = %v, want %v", population, got, want)
	}
}

func TestCycle_PurgeCutoverRetainsItemsAndNeverRepeats(t *testing.T) {
	rig := testkit.NewConnectorRig(t)
	observeRunnerPurge(t, rig)
	c := testkit.ContractConversationNativeExcluded
	base := seedPurgeConversations(t, rig, convA, convB, c)
	ci := rig.Instance(t, testkit.ContractInstance)
	listing := []ingest.Conversation{testkit.FakeConversation(convA), testkit.FakeConversation(convB)}
	if err := ci.SyncConversations(t.Context(), listing); err != nil {
		t.Fatal(err)
	}
	keptA, keptB := convItems(t, rig, convA), convItems(t, rig, convB)
	base.SetConversations(listing...)
	base.SetExhaustiveListing(true)
	f := &testkit.FakeExhaustiveConnector{FakeConnector: base}
	listed, memberships := false, 0
	f.SetCallHook(func(call testkit.FakeCall) {
		switch call.Op {
		case testkit.FakeOpConversations:
			listed = true
			if p := runnerPurge(t, ci); p.State != core.ConnectorPurgePending {
				t.Fatalf("before listing: %+v", p)
			}
			requirePurgeRefs(t, rig, true, convA, convB, c)
		case testkit.FakeOpMembership:
			memberships++
			if p := runnerPurge(t, ci); p.State != core.ConnectorPurgeDone || p.ConversationCount != 1 {
				t.Fatalf("membership crossed purge barrier: %+v", p)
			}
			if _, exists := includedFlags(t, ci)[c]; exists {
				t.Fatal("purged conversation survives into membership")
			}
		}
	})
	r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
	requirePurgeCycleOK(t, r.Cycle(t.Context()))
	if !listed || memberships != 2 {
		t.Fatalf("observations: listing=%v memberships=%d", listed, memberships)
	}
	want := runnerPurge(t, ci)
	if want.FixedAt.IsZero() || want.CompletedAt.IsZero() {
		t.Fatal("missing durable fix/completion time")
	}
	requirePurgeRefs(t, rig, true)
	requirePurgeRefs(t, rig, false)
	if !reflect.DeepEqual(convItems(t, rig, convA), keptA) || !reflect.DeepEqual(convItems(t, rig, convB), keptB) {
		t.Fatal("cutover changed retained items or IDs")
	}

	// A later exhaustive disappearance retains B, including its item IDs.
	f.SetCallHook(nil)
	f.SetConversations(testkit.FakeConversation(convA))
	rig.Clock.Advance(time.Minute)
	requirePurgeCycleOK(t, r.Cycle(t.Context()))
	if runnerPurge(t, ci) != want || !reflect.DeepEqual(convItems(t, rig, convB), keptB) {
		t.Fatal("done purge repeated on a later disappearance")
	}

	// A source reappearance starts with no old cursor, item or membership.
	fresh := testkit.NewFakeExhaustiveConnector(testkit.WithFakeExhaustiveListing(true))
	fresh.SetConversations(testkit.FakeConversation(c))
	appendMessages(fresh.FakeConnector, c, userB, 99, 1)
	fresh.SetCallHook(func(call testkit.FakeCall) {
		if call.Op == testkit.FakeOpMembership {
			st := ingestState(t, ci, c)
			if st.Cursor != "" || st.BackfillComplete || st.FetchedCount != 0 || len(convItems(t, rig, c)) != 0 || len(testkit.MemberRows(t, ci, c)) != 0 {
				t.Fatal("reappearance inherited purged state")
			}
		}
	})
	requirePurgeCycleOK(t, newRunner(t, rig, testkit.ContractInstance, fresh, connector.Settings{BackfillBudget: time.Hour}).Cycle(t.Context()))
	if got := convItems(t, rig, c); len(got) != 1 || got[0].ExternalID != testkit.FakeExternalID(c, testkit.ContractMessageID(99)) {
		t.Fatal("reappearance did not backfill the new source data")
	}
	if runnerPurge(t, ci) != want {
		t.Fatal("reappearance replaced the done record")
	}
}

func TestCycle_PurgeRequiresCurrentRecordedExhaustiveListing(t *testing.T) {
	for _, mode := range []string{"nonexhaustive", "start failure", "listing failure", "auth wait without listing", "malformed descriptor", "malformed identifier", "record failure"} {
		t.Run(mode, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			observeRunnerPurge(t, rig)
			seedPurgeConversations(t, rig, convA, convB)
			f := testkit.NewFakeExhaustiveConnector(testkit.WithFakeExhaustiveListing(true))
			f.SetConversations(testkit.FakeConversation(convA))
			appendMessages(f.FakeConnector, convA, userA, 1, 1)
			rejected := testkit.NewAdminSecret(t)
			var diagnostics bytes.Buffer
			failure := ingest.NewError(ingest.ClassSourceUnavailable, "")
			switch mode {
			case "nonexhaustive":
				f.SetExhaustiveListing(false)
			case "start failure":
				f.SetError(testkit.FakeOpStartCycle, "", failure)
			case "listing failure":
				f.SetError(testkit.FakeOpConversations, "", failure)
			case "auth wait without listing":
				f.SetError(testkit.FakeOpStartCycle, "", authFailure("test: credentials refused before listing"))
			case "malformed descriptor":
				bad := testkit.FakeConversation(convA)
				bad.Kind = ingest.ConversationKind(rejected.Reveal())
				f.SetConversations(bad)
			case "malformed identifier":
				f.SetConversations(testkit.FakeConversation(rejected.Reveal() + "\x00"))
			case "record failure":
				execSQL(t, rig, `CREATE TRIGGER refuse_listing BEFORE UPDATE ON conversations BEGIN SELECT RAISE(ABORT, 'test refusal'); END`)
			}
			r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour}, connector.WithLog(&diagnostics))
			if mode == "auth wait without listing" {
				// Latch auth on the live runner: the next cycle cannot list,
				// even though the source is scripted to report exhaustive.
				if rep := r.Cycle(t.Context()); !rep.Aborted || ingest.ClassOf(rep.InstanceError) != ingest.ClassAuth {
					t.Fatalf("initial auth failure: %+v", rep)
				}
				f.TakeCalls()
			}
			rep := r.Cycle(t.Context())
			if mode == "auth wait without listing" {
				if calls := f.TakeCalls(); !rep.AuthWaiting || len(calls) != 0 {
					t.Fatalf("auth wait reached source work: report=%+v calls=%+v", rep, calls)
				}
			}
			if rep.InstanceError != nil {
				testkit.AssertNoSecrets(t, "listing error", []byte(rep.InstanceError.Error()), rejected)
			}
			testkit.AssertNoSecrets(t, "listing diagnostics", diagnostics.Bytes(), rejected)
			testkit.AssertNoSecrets(t, "listing health", []byte(health(t, r.Instance()).ErrorDetail), rejected)
			if (rep.InstanceError != nil) != (mode != "nonexhaustive") {
				t.Fatalf("unexpected failure class for %s: %v", mode, rep.InstanceError)
			}
			p := runnerPurge(t, r.Instance())
			encoded, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			testkit.AssertNoSecrets(t, "purge record", encoded, rejected)
			if p.State != core.ConnectorPurgePending || !p.FixedAt.IsZero() || countItems(t, rig, testkit.ContractInstance) != 2 {
				t.Fatal("ineligible call fixed or deleted data")
			}
			requirePurgeRefs(t, rig, true, convA, convB)
			if mode == "record failure" {
				execSQL(t, rig, `DROP TRIGGER refuse_listing`)
			}
			// Reopen and rebuild: neither a captured true answer nor the old
			// source object can supply evidence for this new false answer.
			rig.Restart(t)
			observeRunnerPurge(t, rig)
			f = testkit.NewFakeExhaustiveConnector()
			f.SetConversations(testkit.FakeConversation(convA))
			appendMessages(f.FakeConnector, convA, userA, 1, 1)
			r = newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
			requirePurgeCycleOK(t, r.Cycle(t.Context()))
			if runnerPurge(t, r.Instance()) != p || countItems(t, rig, testkit.ContractInstance) != 2 {
				t.Fatal("restart reused stale eligibility")
			}
			f.SetExhaustiveListing(true)
			requirePurgeCycleOK(t, r.Cycle(t.Context()))
			if p := runnerPurge(t, r.Instance()); p.State != core.ConnectorPurgeDone || p.ConversationCount != 1 || countItems(t, rig, testkit.ContractInstance) != 1 {
				t.Fatalf("current eligible call did not purge: %+v", p)
			}
		})
	}
}

func TestCycle_PurgePopulationSurvivesRefusalAndRestart(t *testing.T) {
	for _, mode := range []string{"direct refusal", "pending then restart", "empty population"} {
		t.Run(mode, func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			observeRunnerPurge(t, rig)
			empty := mode == "empty population"
			if !empty {
				seedPurgeConversations(t, rig, convA)
			}
			makeRunner := func(exhaustive bool) (*connector.Runner, *testkit.FakeExhaustiveConnector) {
				f := testkit.NewFakeExhaustiveConnector(testkit.WithFakeExhaustiveListing(exhaustive))
				f.SetConversations(testkit.FakeConversation(convB))
				appendMessages(f.FakeConnector, convB, userB, 2, 1)
				appendMessages(f.FakeConnector, convA, userA, 1, 1)
				return newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour}), f
			}
			r, f := makeRunner(mode == "direct refusal")
			if mode != "direct refusal" {
				requirePurgeCycleOK(t, r.Cycle(t.Context()))
				if runnerPurge(t, r.Instance()).State != core.ConnectorPurgePending {
					t.Fatal("nonexhaustive cycle did not stay pending")
				}
				rig.Restart(t)
				observeRunnerPurge(t, rig)
				r, f = makeRunner(true)
			}
			if empty {
				f.SetConversations()
			}
			at := rig.Clock.Now()
			requirePurgeCycleOK(t, r.Cycle(t.Context()))
			p := runnerPurge(t, r.Instance())
			if empty {
				if p.State != core.ConnectorPurgeDone || p.ConversationCount != 0 || !p.CompletedAt.Equal(at) || countItems(t, rig, testkit.ContractInstance) != 1 {
					t.Fatalf("newcomer in empty population was purged: %+v", p)
				}
				requirePurgeRefs(t, rig, true)
				return
			}
			if p.State != core.ConnectorPurgePending || p.RefusedPopulationSize != 1 || !p.RefusedAt.Equal(at) || !p.FixedAt.IsZero() {
				t.Fatalf("refusal: %+v", p)
			}
			requirePurgeRefs(t, rig, true, convA)
			if countItems(t, rig, testkit.ContractInstance) != 2 {
				t.Fatal("refusal lost A or prevented normal B ingest")
			}
			// An ineligible cycle keeps the saved refusal time and still ingests.
			f.SetExhaustiveListing(false)
			appendMessages(f.FakeConnector, convB, userB, 3, 1)
			rig.Clock.Advance(time.Minute)
			requirePurgeCycleOK(t, r.Cycle(t.Context()))
			if runnerPurge(t, r.Instance()) != p || countItems(t, rig, testkit.ContractInstance) != 3 {
				t.Fatal("pending refusal blocked ingest or changed its saved evidence")
			}
			rig.Restart(t)
			observeRunnerPurge(t, rig)
			r, f = makeRunner(true)
			if runnerPurge(t, r.Instance()) != p {
				t.Fatal("refusal changed across reopen")
			}
			requirePurgeRefs(t, rig, true, convA)
			f.SetConversations(testkit.FakeConversation(convA))
			requirePurgeCycleOK(t, r.Cycle(t.Context()))
			p = runnerPurge(t, r.Instance())
			if p.State != core.ConnectorPurgeDone || p.ConversationCount != 0 || !p.RefusedAt.IsZero() || p.RefusedPopulationSize != 0 || countItems(t, rig, testkit.ContractInstance) != 3 {
				t.Fatalf("safe listing did not clear refusal while keeping newcomers: %+v", p)
			}
			requirePurgeRefs(t, rig, true)
		})
	}
}

func TestCycle_PurgeRequiresCapabilityIncludingJSONL(t *testing.T) {
	for _, reports := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "credential and tenant only"}[reports], func(t *testing.T) {
			rig := testkit.NewConnectorRig(t)
			seedPurgeConversations(t, rig, convA, convB)
			f := testkit.NewFakeConnector(testkit.WithFakeExhaustiveListing(true))
			if reports {
				f.SetCredentialReports(ingest.CredentialReport{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK})
				f.SetTenant("purge-compatibility-tenant")
			}
			f.SetConversations(testkit.FakeConversation(convA))
			appendMessages(f, convA, userA, 1, 1)
			r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
			requirePurgeCycleOK(t, r.Cycle(t.Context()))
			if _, exists, err := r.Instance().Purge(t.Context()); err != nil || exists {
				t.Fatalf("non-opted-in purge: exists=%v err=%v", exists, err)
			}
			if countItems(t, rig, testkit.ContractInstance) != 2 {
				t.Fatal("non-opted-in instance deleted retained data")
			}
		})
	}
	t.Run("jsonl", func(t *testing.T) {
		h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
		before := h.JSONL.Items(t)
		h.JSONL.Restart(t)
		requirePurgeCycleOK(t, h.JSONL.Cycle(t))
		if _, exists, err := h.JSONL.Instance().Purge(t.Context()); err != nil || exists {
			t.Fatalf("JSONL purge: exists=%v err=%v", exists, err)
		}
		if !reflect.DeepEqual(h.JSONL.Items(t), before) {
			t.Fatal("JSONL restart changed existing items")
		}
	})
}
