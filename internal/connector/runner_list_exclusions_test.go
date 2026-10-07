package connector_test

// Scope: the cycle runner's list warning (SR-5.3, SR-14.3), driven with
// the testkit scripted fake connector (with the selection view hook)
// wrapped in a test-local ingest.ListExclusionReporter, over a real
// store: a cycle whose listing succeeded takes the connector's list
// exclusions once, after EndCycle, and its health write replaces the
// stored warning with their poster IDs (once each, ascending; a native
// ID that composes no poster ID is dropped without failing the write or
// reaching health detail; none clears it; recording creates no poster),
// also when the cycle later fails on auth; a cycle that does not list
// (StartCycle failing, a selection view that cannot be built,
// Conversations failing, the wait to retry refused credentials) neither
// asks nor changes the stored warning; a connector without the
// interface, and another instance, never get one.
//
// Not here: the store's rows and reads
// (internal/store/connector_list_exclusions_test.go); which partners the
// Slack connector reports (internal/ingest/slack/slackconn/
// dm_list_warning_test.go); status (internal/core, test/acceptance).

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// listReportingFake is a FakeSelectingConnector that reports a scripted
// set of list exclusions and counts how often it is asked.
type listReportingFake struct {
	*testkit.FakeSelectingConnector
	lmu      sync.Mutex
	excluded []string
	asked    int
}

var _ ingest.ListExclusionReporter = (*listReportingFake)(nil)

func newListReportingFake() *listReportingFake {
	f := &listReportingFake{FakeSelectingConnector: testkit.NewFakeSelectingConnector()}
	seedTwoConversations(f.FakeConnector)
	return f
}

// ListExcluded implements ingest.ListExclusionReporter.
func (f *listReportingFake) ListExcluded() []string {
	f.lmu.Lock()
	defer f.lmu.Unlock()
	f.asked++
	return slices.Clone(f.excluded)
}

func (f *listReportingFake) setExcluded(natives ...string) {
	f.lmu.Lock()
	defer f.lmu.Unlock()
	f.excluded = natives
}

// takeAsked returns how often ListExcluded was called since the last
// take.
func (f *listReportingFake) takeAsked() int {
	f.lmu.Lock()
	defer f.lmu.Unlock()
	n := f.asked
	f.asked = 0
	return n
}

// contractPosterID is the poster ID of a native ID of ContractInstance.
func contractPosterID(t *testing.T, native string) string {
	t.Helper()
	id, err := ident.PosterID(testkit.ContractInstance, native)
	if err != nil {
		t.Fatalf("ident.PosterID(%q): %v", native, err)
	}
	return id
}

// Native IDs that compose no poster ID.
const (
	nativeWithSpace = testkit.ContractPosterNativeThird + " x"
	nativeEmpty     = ""
)

// TestCycle_ListExclusionsReplaceTheStoredWarning: each cycle that
// lists takes the connector's set once and replaces the stored warning
// with it, a later auth failure in the same cycle included; another
// instance whose connector does not report list exclusions never gets
// one.
func TestCycle_ListExclusionsReplaceTheStoredWarning(t *testing.T) {
	ctx := context.Background()
	rig := testkit.NewConnectorRig(t)
	f := newListReportingFake()
	plain := testkit.NewFakeConnector()
	seedTwoConversations(plain)
	settings := connector.Settings{BackfillBudget: time.Hour}
	r := newRunner(t, rig, testkit.ContractInstance, f, settings)
	rOther := newRunner(t, rig, testkit.ContractInstanceOther, plain, settings)
	ci, ciOther := r.Instance(), rOther.Instance()
	userD := testkit.ContractPosterNativeFourth

	steps := []struct {
		name     string
		report   []string
		inject   func()
		state    string
		stored   []string
		noPoster string
	}{
		{name: "a set with a duplicate and native IDs that compose no poster ID",
			report: []string{userB, userA, userB, nativeWithSpace, nativeEmpty},
			state:  core.ConnectorStateOK, stored: []string{contractPosterID(t, userA), contractPosterID(t, userB)}},
		{name: "a poster recall has never seen replaces the set",
			report: []string{userD},
			state:  core.ConnectorStateOK, stored: []string{contractPosterID(t, userD)}, noPoster: userD},
		{name: "an empty set clears it",
			state: core.ConnectorStateOK},
		{name: "an auth failure after the listing still replaces it",
			report: []string{userA},
			inject: func() { f.SetError(testkit.FakeOpMembership, convA, authFailure("test: credentials refused")) },
			state:  string(ingest.ClassAuth), stored: []string{contractPosterID(t, userA)}},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			f.setExcluded(st.report...)
			if st.inject != nil {
				st.inject()
			}
			rig.Clock.Advance(time.Minute)
			reps := connector.CycleAll(ctx, r, rOther)
			rep := reps[0]
			if n := f.takeAsked(); n != 1 {
				t.Errorf("ListExcluded asked %d times; want once", n)
			}
			if !rep.ListExclusionsTaken || !reflect.DeepEqual(rep.ListExcluded, st.report) {
				t.Errorf("report took %v: %q; want taken: %q", rep.ListExclusionsTaken, rep.ListExcluded, st.report)
			}
			h := health(t, ci)
			if h.State != st.state {
				t.Errorf("health state %q (%q); want %q", h.State, h.ErrorDetail, st.state)
			}
			if !slices.Equal(h.ListExcluded, st.stored) || (len(st.stored) == 0 && h.ListExcluded != nil) {
				t.Errorf("stored warning %#v; want %#v", h.ListExcluded, st.stored)
			}
			if st.state == core.ConnectorStateOK && h.ErrorDetail != "" {
				t.Errorf("health detail %q; want none", h.ErrorDetail)
			}
			if st.noPoster != "" {
				if p, ok, err := ci.Poster(ctx, st.noPoster); err != nil || ok {
					t.Errorf("poster %+v recorded %v (err %v); want none", p, ok, err)
				}
			}
			if o := reps[1]; o.ListExclusionsTaken || o.ListExcluded != nil {
				t.Errorf("other instance's report took %v: %q; want nothing", o.ListExclusionsTaken, o.ListExcluded)
			}
			if h := health(t, ciOther); h.ListExcluded != nil {
				t.Errorf("other instance's stored warning %q; want none", h.ListExcluded)
			}
		})
	}
}

// TestCycle_ListExclusionsKeptByACycleThatDidNotList: a cycle that
// does not list neither asks for the connector's list exclusions nor
// changes the stored warning, though the connector's set has changed;
// the next listing cycle replaces it.
func TestCycle_ListExclusionsKeptByACycleThatDidNotList(t *testing.T) {
	const hidden = "memberships_hidden_by_test"
	cases := []struct {
		name    string
		fail    func(*testing.T, *testkit.ConnectorRig, *listReportingFake)
		restore func(*testing.T, *testkit.ConnectorRig, *listReportingFake)
		class   ingest.ErrorClass
		// cycles is how many failed cycles run.
		cycles int
	}{
		{"StartCycle fails",
			func(_ *testing.T, _ *testkit.ConnectorRig, f *listReportingFake) {
				f.SetError(testkit.FakeOpStartCycle, "", ingest.NewError(ingest.ClassSourceUnavailable, ""))
			},
			func(_ *testing.T, _ *testkit.ConnectorRig, f *listReportingFake) {
				f.SetError(testkit.FakeOpStartCycle, "", nil)
			}, ingest.ClassSourceUnavailable, 1},
		{"the selection view cannot be built",
			func(t *testing.T, rig *testkit.ConnectorRig, _ *listReportingFake) {
				execSQL(t, rig, `ALTER TABLE memberships RENAME TO `+hidden)
			},
			func(t *testing.T, rig *testkit.ConnectorRig, _ *listReportingFake) {
				execSQL(t, rig, `ALTER TABLE `+hidden+` RENAME TO memberships`)
			}, ingest.ClassInternal, 1},
		{"Conversations fails",
			func(_ *testing.T, _ *testkit.ConnectorRig, f *listReportingFake) {
				f.SetError(testkit.FakeOpConversations, "", ingest.NewError(ingest.ClassSourceUnavailable, ""))
			},
			func(_ *testing.T, _ *testkit.ConnectorRig, f *listReportingFake) {
				f.SetError(testkit.FakeOpConversations, "", nil)
			}, ingest.ClassSourceUnavailable, 1},
		{"Conversations refuses the credentials, then the wait to retry them",
			func(_ *testing.T, _ *testkit.ConnectorRig, f *listReportingFake) {
				f.SetError(testkit.FakeOpConversations, "", authFailure("test: credentials refused"))
			}, nil, ingest.ClassAuth, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rig := testkit.NewConnectorRig(t)
			f := newListReportingFake()
			r := newRunner(t, rig, testkit.ContractInstance, f, connector.Settings{BackfillBudget: time.Hour})
			ci := r.Instance()
			f.setExcluded(userA)
			r.Cycle(ctx)
			kept := []string{contractPosterID(t, userA)}
			if got := health(t, ci).ListExcluded; !slices.Equal(got, kept) {
				t.Fatalf("precondition: stored warning %q; want %q", got, kept)
			}

			f.setExcluded(userB)
			f.takeAsked()
			tc.fail(t, rig, f)
			for i := range tc.cycles {
				rep := r.Cycle(ctx)
				if got := ingest.ClassOf(rep.InstanceError); got != tc.class {
					t.Fatalf("failed cycle %d: class %q (%v); want %q", i+1, got, rep.InstanceError, tc.class)
				}
				if rep.ListExclusionsTaken || rep.ListExcluded != nil {
					t.Errorf("failed cycle %d took %v: %q; want nothing", i+1, rep.ListExclusionsTaken, rep.ListExcluded)
				}
				h := health(t, ci)
				if h.State != string(tc.class) {
					t.Errorf("failed cycle %d: health state %q; want %q", i+1, h.State, tc.class)
				}
				if !slices.Equal(h.ListExcluded, kept) {
					t.Errorf("failed cycle %d: stored warning %q; want it kept: %q", i+1, h.ListExcluded, kept)
				}
			}
			if n := f.takeAsked(); n != 0 {
				t.Errorf("ListExcluded asked %d times by cycles that did not list; want never", n)
			}
			if tc.restore == nil {
				return
			}
			tc.restore(t, rig, f)
			r.Cycle(ctx)
			if got, want := health(t, ci).ListExcluded, []string{contractPosterID(t, userB)}; !slices.Equal(got, want) {
				t.Errorf("stored warning after the next listing %q; want %q", got, want)
			}
		})
	}
}
