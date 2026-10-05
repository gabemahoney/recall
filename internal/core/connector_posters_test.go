package core_test

// Scope: the poster and membership recorder (SR-7, SR-4.1, Epic 9 AC 2
// and 3), the single home of the poster rules and the membership
// snapshot semantics: which observations create posters, name accrual
// in the compare form with test-clock times, the current name, the
// A->B->A rename (across seconds and within one held second), the
// tri-state flags, identity, the known-poster list a full refresh
// sends, and membership joins, leaves, complete and incomplete reports,
// partial reports from a failed read, and failed refreshes.
//
// Not here: store round-trips (internal/store/connector_store_test.go),
// the SR-8.6 lookup form (internal/namenorm), the message path's
// effects on items (connector_messages_test.go, whose connectorInstance
// helper this file uses) and the runner's failure isolation
// (internal/connector/runner_test.go).

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

func mustPoster(t *testing.T, ci *core.ConnectorInstance, native string) core.Poster {
	t.Helper()
	p, ok, err := ci.Poster(context.Background(), native)
	if err != nil || !ok {
		t.Fatalf("Poster(%s): ok=%v err=%v", native, ok, err)
	}
	return p
}

func nameList(p core.Poster) []string {
	out := make([]string, 0, len(p.Names))
	for _, n := range p.Names {
		out = append(out, n.Name)
	}
	return out
}

func report(ci *core.ConnectorInstance, rs ...ingest.PosterReport) error {
	return ci.ApplyPosterReports(context.Background(), rs)
}

func authored(ci *core.ConnectorInstance, msgN int, author, authorName string, mentions ...string) error {
	m := testkit.FakeNewMessage(testkit.ContractConversationNative, testkit.ContractMessageID(msgN), author, testkit.ContractMessageTextOther)
	m.AuthorName = authorName
	m.MentionIDs = mentions
	_, err := ci.ApplyMessage(context.Background(), testkit.FakeExternalID(m.ConversationID, m.ID), m)
	return err
}

func TestPosterCreation_OnlyFromIncludedConversations(t *testing.T) {
	excluded := testkit.ContractConversationNativeExcluded
	userA, userB := testkit.ContractPosterNative, testkit.ContractPosterNativeOther
	cases := []struct {
		name    string
		act     func(ci *core.ConnectorInstance) error
		wantErr error
		want    []string // poster IDs that exist afterwards
	}{
		{"a poster report", func(ci *core.ConnectorInstance) error {
			return report(ci, ingest.PosterReport{ID: userA})
		}, nil, []string{testkit.ContractPosterID}},
		{"an author and a mention", func(ci *core.ConnectorInstance) error {
			return authored(ci, 1, userA, "", userB)
		}, nil, []string{testkit.ContractPosterID, testkit.ContractPosterIDOther}},
		{"a member, but not a confirmed non-member", func(ci *core.ConnectorInstance) error {
			_, err := ci.ApplyMembership(context.Background(), testkit.ContractConversationNative,
				ingest.MembershipReport{Members: []string{userA}, NonMembers: []string{userB}})
			return err
		}, nil, []string{testkit.ContractPosterID}},
		{"an author and a mention in a stored conversation that is not included", func(ci *core.ConnectorInstance) error {
			if err := ci.UpsertConversation(context.Background(), testkit.FakeConversation(excluded)); err != nil {
				return err
			}
			m := testkit.FakeNewMessage(excluded, testkit.ContractMessageNative, userA, testkit.ContractMessageText)
			m.MentionIDs = []string{userB}
			m.AuthorName = testkit.ContractNameAuthor
			_, err := ci.ApplyMessage(context.Background(), testkit.FakeExternalID(excluded, m.ID), m)
			return err
		}, core.ErrConversationNotIncluded, nil},
		{"members of a conversation never seen", func(ci *core.ConnectorInstance) error {
			_, err := ci.ApplyMembership(context.Background(), excluded,
				ingest.MembershipReport{Members: []string{userA, userB}, Complete: true})
			return err
		}, core.ErrConversationNotIncluded, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig, ci := connectorInstance(t, testkit.ContractConversationNative)
			if err := tc.act(ci); !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			got, err := rig.Handle.Store.ListPosterIDs(context.Background(), testkit.ContractInstance)
			if err != nil {
				t.Fatalf("ListPosterIDs: %v", err)
			}
			want := tc.want
			if want == nil {
				want = []string{}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("posters = %v, want %v", got, want)
			}
		})
	}
}

// TestNameAccrual_CompareFormAndClockTimes: each name is reported in
// its own batch, one test-clock second apart.
func TestNameAccrual_CompareFormAndClockTimes(t *testing.T) {
	cases := []struct {
		name        string
		reported    []string
		wantNames   []string
		wantCurrent string
	}{
		{"case variants are two names", []string{testkit.ContractNameA, testkit.ContractNameACaseVariant},
			[]string{testkit.ContractNameA, testkit.ContractNameACaseVariant}, testkit.ContractNameACaseVariant},
		{"composed and decomposed forms are one name, stored in NFC",
			[]string{testkit.ContractNameDecomposed, testkit.ContractNameComposed},
			[]string{testkit.ContractNameComposed}, testkit.ContractNameComposed},
		{"surrounding whitespace is one name, stored trimmed", []string{testkit.ContractNameAPadded, testkit.ContractNameA},
			[]string{testkit.ContractNameA}, testkit.ContractNameA},
		{"an empty name is never accrued", []string{""}, []string{}, ""},
		{"a whitespace-only name is never accrued and keeps the current name",
			[]string{testkit.ContractNameA, testkit.ContractNameBlank}, []string{testkit.ContractNameA}, testkit.ContractNameA},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig, ci := connectorInstance(t)
			start := rig.Clock.Now()
			for _, n := range tc.reported {
				if err := report(ci, ingest.PosterReport{ID: testkit.ContractPosterNative, Name: n}); err != nil {
					t.Fatalf("ApplyPosterReports: %v", err)
				}
				rig.Clock.Advance(time.Second)
			}
			p := mustPoster(t, ci, testkit.ContractPosterNative)
			if got := nameList(p); !reflect.DeepEqual(got, tc.wantNames) {
				t.Fatalf("names = %q, want %q", got, tc.wantNames)
			}
			if p.CurrentName != tc.wantCurrent {
				t.Fatalf("current name = %q, want %q", p.CurrentName, tc.wantCurrent)
			}
			if len(p.Names) > 0 {
				// The first accrued name was first seen at the first
				// report; the last report of it moves its last seen.
				if !p.Names[0].FirstSeen.Equal(start) {
					t.Fatalf("first seen = %v, want the clock's %v", p.Names[0].FirstSeen, start)
				}
				lastReport := start.Add(time.Duration(len(tc.reported)-1) * time.Second)
				var latest time.Time
				for _, n := range p.Names {
					if n.LastSeen.After(latest) {
						latest = n.LastSeen
					}
				}
				if tc.reported[len(tc.reported)-1] != testkit.ContractNameBlank && !latest.Equal(lastReport) {
					t.Fatalf("latest last seen = %v, want the clock's %v", latest, lastReport)
				}
			}
		})
	}
}

func TestCurrentName_OnlyPosterReportsSetIt(t *testing.T) {
	type step struct {
		fromReport bool
		name       string
	}
	cases := []struct {
		name        string
		steps       []step
		wantNames   []string
		wantCurrent string
	}{
		{"a poster with no poster report has no current name",
			[]step{{false, testkit.ContractNameAuthor}}, []string{testkit.ContractNameAuthor}, ""},
		{"an author name accrues but never changes the current name",
			[]step{{true, testkit.ContractNameA}, {false, testkit.ContractNameAuthor}},
			[]string{testkit.ContractNameA, testkit.ContractNameAuthor}, testkit.ContractNameA},
		{"an author name later reported becomes current only through the report",
			[]step{{false, testkit.ContractNameB}, {true, testkit.ContractNameA}, {true, testkit.ContractNameB}},
			[]string{testkit.ContractNameB, testkit.ContractNameA}, testkit.ContractNameB},
		{"a report with no name keeps the current name",
			[]step{{true, testkit.ContractNameA}, {true, ""}}, []string{testkit.ContractNameA}, testkit.ContractNameA},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ci := connectorInstance(t, testkit.ContractConversationNative)
			for i, s := range tc.steps {
				var err error
				if s.fromReport {
					err = report(ci, ingest.PosterReport{ID: testkit.ContractPosterNative, Name: s.name})
				} else {
					err = authored(ci, i+1, testkit.ContractPosterNative, s.name)
				}
				if err != nil {
					t.Fatalf("step %d: %v", i+1, err)
				}
			}
			p := mustPoster(t, ci, testkit.ContractPosterNative)
			if got := nameList(p); !reflect.DeepEqual(got, tc.wantNames) || p.CurrentName != tc.wantCurrent {
				t.Fatalf("names %q current %q, want names %q current %q", got, p.CurrentName, tc.wantNames, tc.wantCurrent)
			}
		})
	}
}

// TestRename_ABA is Epic 9 AC 2: A->B->A leaves exactly two names, A
// current and A's last-seen sequence after B's, across seconds, with
// the clock held for all three reports, and within one batch (one
// cycle), where report order decides.
func TestRename_ABA(t *testing.T) {
	a := ingest.PosterReport{ID: testkit.ContractPosterNative, Name: testkit.ContractNameA}
	b := ingest.PosterReport{ID: testkit.ContractPosterNative, Name: testkit.ContractNameB}
	cases := []struct {
		name    string
		step    time.Duration
		batches [][]ingest.PosterReport
	}{
		{"across seconds", time.Second, [][]ingest.PosterReport{{a}, {b}, {a}}},
		{"clock held within one second", 0, [][]ingest.PosterReport{{a}, {b}, {a}}},
		{"one batch, report order", 0, [][]ingest.PosterReport{{a, b, a}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig, ci := connectorInstance(t)
			for _, batch := range tc.batches {
				if err := report(ci, batch...); err != nil {
					t.Fatalf("ApplyPosterReports: %v", err)
				}
				rig.Clock.Advance(tc.step)
			}
			p := mustPoster(t, ci, testkit.ContractPosterNative)
			if got := nameList(p); !reflect.DeepEqual(got, []string{testkit.ContractNameA, testkit.ContractNameB}) {
				t.Fatalf("names = %q, want exactly A and B", got)
			}
			if p.CurrentName != testkit.ContractNameA {
				t.Fatalf("current name = %q, want A", p.CurrentName)
			}
			na, nb := p.Names[0], p.Names[1]
			if !(na.FirstSeenSeq < nb.FirstSeenSeq && nb.LastSeenSeq < na.LastSeenSeq) {
				t.Fatalf("sequences A(first %d, last %d) B(first %d, last %d): want A first seen before B and last seen after B",
					na.FirstSeenSeq, na.LastSeenSeq, nb.FirstSeenSeq, nb.LastSeenSeq)
			}
			if tc.step == 0 && !(na.FirstSeen.Equal(na.LastSeen) && na.LastSeen.Equal(nb.LastSeen)) {
				t.Fatalf("held clock: times differ (A %v..%v, B %v); only the sequence may order them", na.FirstSeen, na.LastSeen, nb.LastSeen)
			}
		})
	}
}

func TestPosterFlags_LatestWinsUnknownUntilReported(t *testing.T) {
	type flags struct{ bot, gone ingest.Flag }
	u, f, tr := ingest.FlagUnknown, ingest.FlagFalse, ingest.FlagTrue
	cases := []struct {
		name              string
		reports           []flags
		wantBot, wantGone ingest.Flag
		effBot, effGone   bool
	}{
		{"unknown until reported; effective not a bot, not gone", []flags{{u, u}}, u, u, false, false},
		{"reported true", []flags{{tr, tr}}, tr, tr, true, true},
		{"latest value wins", []flags{{tr, tr}, {f, f}}, f, f, false, false},
		{"an unreported flag keeps its last value", []flags{{tr, f}, {u, u}}, tr, f, true, false},
		{"flags change independently", []flags{{tr, u}, {u, tr}, {f, u}}, f, tr, false, true},
	}
	asFlag := func(p *bool) ingest.Flag {
		if p == nil {
			return ingest.FlagUnknown
		}
		return ingest.FlagOf(*p)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ci := connectorInstance(t)
			for _, r := range tc.reports {
				if err := report(ci, ingest.PosterReport{ID: testkit.ContractBotNative, IsBot: r.bot, Gone: r.gone}); err != nil {
					t.Fatalf("ApplyPosterReports: %v", err)
				}
			}
			p := mustPoster(t, ci, testkit.ContractBotNative)
			if asFlag(p.IsBot) != tc.wantBot || asFlag(p.Gone) != tc.wantGone {
				t.Fatalf("stored flags (bot %v, gone %v), want (bot %v, gone %v)", asFlag(p.IsBot), asFlag(p.Gone), tc.wantBot, tc.wantGone)
			}
			if p.EffectiveIsBot() != tc.effBot || p.EffectiveGone() != tc.effGone {
				t.Fatalf("effective (bot %v, gone %v), want (bot %v, gone %v)", p.EffectiveIsBot(), p.EffectiveGone(), tc.effBot, tc.effGone)
			}
		})
	}
}

// TestPosterIdentity_SharedNamesNeverMerge: posters sharing a name, in
// one instance or across two, stay separate posters, each identified
// only by its own ID.
func TestPosterIdentity_SharedNamesNeverMerge(t *testing.T) {
	rig, ci := connectorInstance(t)
	other := rig.Instance(t, testkit.ContractInstanceOther)
	if err := report(ci,
		ingest.PosterReport{ID: testkit.ContractPosterNative, Name: testkit.ContractNameA},
		ingest.PosterReport{ID: testkit.ContractPosterNativeOther, Name: testkit.ContractNameA},
	); err != nil {
		t.Fatalf("ApplyPosterReports: %v", err)
	}
	if err := report(other, ingest.PosterReport{ID: testkit.ContractPosterNative, Name: testkit.ContractNameA}); err != nil {
		t.Fatalf("ApplyPosterReports (other instance): %v", err)
	}
	for _, c := range []struct {
		ci     *core.ConnectorInstance
		native string
	}{{ci, testkit.ContractPosterNative}, {ci, testkit.ContractPosterNativeOther}, {other, testkit.ContractPosterNative}} {
		p := mustPoster(t, c.ci, c.native)
		wantID, _ := c.ci.PosterID(c.native)
		if p.ID != wantID || p.Instance != c.ci.Name() || p.NativeID != c.native {
			t.Fatalf("poster %s/%s identity = (%q, %q, %q), want its own ID %q", c.ci.Name(), c.native, p.ID, p.Instance, p.NativeID, wantID)
		}
		if got := nameList(p); !reflect.DeepEqual(got, []string{testkit.ContractNameA}) {
			t.Fatalf("poster %s names = %q, want only its own A", p.ID, got)
		}
	}
	ids, err := rig.Handle.Store.ListPosterIDs(context.Background(), testkit.ContractInstance)
	if err != nil || len(ids) != 2 {
		t.Fatalf("posters in %s = %v (err %v), want two", testkit.ContractInstance, ids, err)
	}
}

type memberState = map[string]bool // native ID -> current

// TestMembership_Reports is Epic 9 AC 3 for successful reports: joins
// and leaves flip the current flag and keep every row. A complete
// report makes every unlisted member not current. An incomplete report
// makes its confirmed non-members not current and, per the accepted
// engineering decision (an unknown poster is never current), every
// other unlisted member too; confirmed non-members never gain a row.
func TestMembership_Reports(t *testing.T) {
	a, b, c, d := testkit.ContractPosterNative, testkit.ContractPosterNativeOther, testkit.ContractPosterNativeThird, testkit.ContractPosterNativeFourth
	cases := []struct {
		name    string
		reports []ingest.MembershipReport
		want    memberState
	}{
		{"members join", []ingest.MembershipReport{{Members: []string{a, b}, Complete: true}},
			memberState{a: true, b: true}},
		{"a complete report flips unlisted members, keeping their rows",
			[]ingest.MembershipReport{{Members: []string{a, b, c}, Complete: true}, {Members: []string{a}, Complete: true}},
			memberState{a: true, b: false, c: false}},
		{"a leaver who rejoins is current again",
			[]ingest.MembershipReport{{Members: []string{a, b}, Complete: true}, {Members: []string{a}, Complete: true}, {Members: []string{a, b}, Complete: true}},
			memberState{a: true, b: true}},
		{"an incomplete report flips confirmed non-members and gives unconfirmed ones no row",
			[]ingest.MembershipReport{{Members: []string{a, b}, Complete: true}, {Members: []string{a}, NonMembers: []string{b, d}}},
			memberState{a: true, b: false}},
		{"an incomplete report leaves an unlisted, unconfirmed member not current",
			[]ingest.MembershipReport{{Members: []string{a, c}, Complete: true}, {Members: []string{a}, NonMembers: []string{b}}},
			memberState{a: true, c: false}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig, ci := connectorInstance(t, testkit.ContractConversationNative)
			start := rig.Clock.Now()
			for _, r := range tc.reports {
				if _, err := ci.ApplyMembership(context.Background(), testkit.ContractConversationNative, r); err != nil {
					t.Fatalf("ApplyMembership: %v", err)
				}
				rig.Clock.Advance(time.Second)
			}
			if got := testkit.MemberRows(t, ci, testkit.ContractConversationNative); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("memberships (native -> current) = %v, want %v", got, tc.want)
			}
			ms, _ := ci.Memberships(context.Background(), testkit.ContractConversationNative)
			last := tc.reports[len(tc.reports)-1]
			for _, m := range ms {
				if !m.FirstSeen.Equal(start) {
					t.Fatalf("%s first seen %v, want the first report's %v (rows are kept, never rewritten)", m.PosterID, m.FirstSeen, start)
				}
			}
			snap, ok, err := ci.MembershipSnapshot(context.Background(), testkit.ContractConversationNative)
			if err != nil || !ok || !snap.LastAttemptOK || snap.Complete != last.Complete {
				t.Fatalf("snapshot %+v (ok %v, err %v), want a successful attempt with complete=%v", snap, ok, err, last.Complete)
			}
		})
	}
}

// TestMembership_FailedRefreshLeavesRowsAndMarksOnlyThatSnapshot: a
// conversation_unavailable refresh of one conversation leaves its rows
// as they were and marks its snapshot as an error, keeping the last
// successful snapshot; the other conversation's snapshot stays ok.
func TestMembership_FailedRefreshLeavesRowsAndMarksOnlyThatSnapshot(t *testing.T) {
	ctx := context.Background()
	convA, convB := testkit.ContractConversationNative, testkit.ContractConversationNativeOther
	rig, ci := connectorInstance(t, convA, convB)
	for _, conv := range []string{convA, convB} {
		if _, err := ci.ApplyMembership(ctx, conv, ingest.MembershipReport{
			Members: []string{testkit.ContractPosterNative, testkit.ContractPosterNativeOther}, Complete: true,
		}); err != nil {
			t.Fatalf("ApplyMembership(%s): %v", conv, err)
		}
	}
	succeeded := rig.Clock.Now()
	rowsBefore, err := ci.Memberships(ctx, convA)
	if err != nil {
		t.Fatalf("Memberships: %v", err)
	}

	rig.Clock.Advance(time.Minute)
	if err := ci.RecordMembershipFailure(ctx, convA, ingest.ClassConversationUnavailable); err != nil {
		t.Fatalf("RecordMembershipFailure: %v", err)
	}

	rowsAfter, err := ci.Memberships(ctx, convA)
	if err != nil || !reflect.DeepEqual(rowsAfter, rowsBefore) {
		t.Fatalf("rows after a failed refresh = %+v (err %v), want unchanged %+v", rowsAfter, err, rowsBefore)
	}
	snapA, _, _ := ci.MembershipSnapshot(ctx, convA)
	want := core.MembershipSnapshot{
		ConversationRef: testkit.ContractConversationRef, LastSuccessfulAt: succeeded, Complete: true,
		LastAttemptAt: rig.Clock.Now(), LastAttemptOK: false, LastErrorClass: string(ingest.ClassConversationUnavailable),
	}
	if !reflect.DeepEqual(snapA, want) {
		t.Fatalf("failed snapshot = %+v, want %+v", snapA, want)
	}
	if snapB, _, _ := ci.MembershipSnapshot(ctx, convB); !snapB.LastAttemptOK || snapB.LastErrorClass != "" {
		t.Fatalf("other conversation's snapshot = %+v, want ok", snapB)
	}
}

// TestMembership_PartialReport: a report returned with a failed read
// (ApplyPartialMembership) changes the rows as a successful report
// would and records a failed attempt, keeping the last successful
// snapshot's time and completeness; members who became current join the
// observed posters. An invalid class is recorded as internal. A
// conversation that is not included, or an invalid poster ID, records
// nothing.
func TestMembership_PartialReport(t *testing.T) {
	conv := testkit.ContractConversationNative
	a, b, c := testkit.ContractPosterNative, testkit.ContractPosterNativeOther, testkit.ContractPosterNativeThird
	cases := []struct {
		name      string
		conv      string
		report    ingest.MembershipReport
		class     ingest.ErrorClass
		wantErr   func(error) bool // nil: success
		wantRows  memberState
		wantClass ingest.ErrorClass
	}{
		{"rows applied and a failed attempt recorded", conv,
			ingest.MembershipReport{Members: []string{a, c}, NonMembers: []string{b}}, ingest.ClassRateLimited,
			nil, memberState{a: true, b: false, c: true}, ingest.ClassRateLimited},
		{"an unknown class is recorded as internal", conv,
			ingest.MembershipReport{Members: []string{a, c}, Complete: true}, ingest.ErrorClass("unknown"),
			nil, memberState{a: true, b: false, c: true}, ingest.ClassInternal},
		{"an empty class is recorded as internal", conv,
			ingest.MembershipReport{Members: []string{a, c}, Complete: true}, "",
			nil, memberState{a: true, b: false, c: true}, ingest.ClassInternal},
		{"a conversation that is not included records nothing", testkit.ContractConversationNativeExcluded,
			ingest.MembershipReport{Members: []string{c}, Complete: true}, ingest.ClassRateLimited,
			func(err error) bool { return errors.Is(err, core.ErrConversationNotIncluded) }, nil, ""},
		{"an invalid poster ID records nothing", conv,
			ingest.MembershipReport{Members: []string{c, ""}, Complete: true}, ingest.ClassRateLimited,
			func(err error) bool { return ingest.ClassOf(err) == ingest.ClassMalformedSource }, nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rig, ci := connectorInstance(t, conv)
			if _, err := ci.ApplyMembership(ctx, conv, ingest.MembershipReport{Members: []string{a, b}, Complete: true}); err != nil {
				t.Fatalf("ApplyMembership: %v", err)
			}
			succeeded := rig.Clock.Now()
			ci.ForgetObservedPosters(ci.ObservedPosters())
			rig.Clock.Advance(time.Minute)
			rowsBefore := testkit.MemberRows(t, ci, tc.conv)
			snapBefore, _, _ := ci.MembershipSnapshot(ctx, tc.conv)

			ch, err := ci.ApplyPartialMembership(ctx, tc.conv, tc.report, tc.class)
			if tc.wantErr != nil {
				if err == nil || !tc.wantErr(err) {
					t.Fatalf("err = %v, want a refusal", err)
				}
				snapAfter, _, _ := ci.MembershipSnapshot(ctx, tc.conv)
				if got := testkit.MemberRows(t, ci, tc.conv); !reflect.DeepEqual(got, rowsBefore) || !reflect.DeepEqual(snapAfter, snapBefore) {
					t.Fatalf("a refused report changed rows %v -> %v or snapshot %+v -> %+v", rowsBefore, got, snapBefore, snapAfter)
				}
				if obs := ci.ObservedPosters(); len(obs) != 0 {
					t.Fatalf("observed posters = %v after a refused report, want none", obs)
				}
				return
			}
			if err != nil {
				t.Fatalf("ApplyPartialMembership: %v", err)
			}
			if got := testkit.MemberRows(t, ci, conv); !reflect.DeepEqual(got, tc.wantRows) {
				t.Fatalf("rows (native -> current) = %v, want %v", got, tc.wantRows)
			}
			snap, _, _ := ci.MembershipSnapshot(ctx, conv)
			want := core.MembershipSnapshot{
				ConversationRef: testkit.ContractConversationRef, LastSuccessfulAt: succeeded, Complete: true,
				LastAttemptAt: rig.Clock.Now(), LastErrorClass: string(tc.wantClass),
			}
			if !reflect.DeepEqual(snap, want) {
				t.Fatalf("snapshot = %+v, want %+v", snap, want)
			}
			if got := ci.ObservedPosters(); !reflect.DeepEqual(got, []string{c}) || len(ch.Joined) != 1 {
				t.Fatalf("observed posters = %v (joined %v), want only the member who joined", got, ch.Joined)
			}
		})
	}
}

// TestKnownPosters_EveryStoredPosterOfTheInstanceAscending: none on a
// fresh instance; then every poster stored for the instance, however it
// was created, as native IDs in ascending order, and none of another
// instance's.
func TestKnownPosters_EveryStoredPosterOfTheInstanceAscending(t *testing.T) {
	ctx := context.Background()
	rig, ci := connectorInstance(t, testkit.ContractConversationNative)
	other := rig.Instance(t, testkit.ContractInstanceOther)
	if got, err := ci.KnownPosters(ctx); err != nil || len(got) != 0 {
		t.Fatalf("KnownPosters on a fresh instance = %v (err %v), want none", got, err)
	}
	if err := report(ci, ingest.PosterReport{ID: testkit.ContractPosterNativeFourth}); err != nil {
		t.Fatalf("ApplyPosterReports: %v", err)
	}
	if err := authored(ci, 1, testkit.ContractPosterNativeThird, "", testkit.ContractPosterNative); err != nil {
		t.Fatalf("ApplyMessage: %v", err)
	}
	if err := report(other, ingest.PosterReport{ID: testkit.ContractPosterNativeOther}); err != nil {
		t.Fatalf("ApplyPosterReports (other instance): %v", err)
	}
	want := []string{testkit.ContractPosterNative, testkit.ContractPosterNativeThird, testkit.ContractPosterNativeFourth}
	if got, err := ci.KnownPosters(ctx); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("KnownPosters = %v (err %v), want %v", got, err, want)
	}
}
