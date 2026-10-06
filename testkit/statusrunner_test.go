package testkit

// Self-test for CheckStatusEquivalence's caller-scoped blocks (SR-14.2,
// SR-18.3): the diff walker names the caller block's fields, the
// conversation rows' columns (by the row's reference), the admin-only
// lag and a withheld upgrade count by their JSON paths; it compares a
// row's lag and snapshot age within StatusAgeTolerance, presence and null
// exactly; and identical statuses pass. The walker's earlier blocks are
// covered in status_deployment_test.go and status_supervisor_test.go.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/ingest"
)

// scopedStatusFixture returns an admin status with an upgrade, a caller
// block and two rows: one with every nullable column set and a lag, one
// with every nullable column null and a null lag, so each field the
// walker names is populated in one row and null in the other.
func scopedStatusFixture() availability.Status {
	at := time.Date(2026, 10, 5, 9, 30, 15, 0, time.UTC)
	name, class, snapClass := JSONLChannelOneName, string(ingest.ClassMalformedSource), string(ingest.ClassSourceUnavailable)
	complete := true
	age, lag := int64(120), int64(86400)
	return availability.Status{
		Query:   availability.PathStatus{State: availability.StateOperational},
		Ingest:  availability.PathStatus{State: availability.StateOperational},
		Upgrade: &availability.UpgradeProgress{InProgress: true, Done: 3, Total: 9},
		Mode:    availability.ModeEnforced,
		Caller:  &availability.CallerStatus{State: availability.CallerAdmin},
		Conversations: []availability.ConversationStatus{
			{
				Ref: JSONLConversationRef(JSONLChannelOne), Name: &name, Kind: string(ingest.ConversationPublicChannel),
				Snapshot: availability.ConversationSnapshot{
					Result: SnapshotResultFailed, ErrorClass: &snapClass, LastAttemptAt: &at,
					LastSuccessfulAt: &at, Complete: &complete, AgeSeconds: &age,
				},
				Backfill: ConversationBackfillComplete, LastSyncAt: &at, ErrorClass: &class,
				FetchedCount: 7, StoredCount: 6, Lag: &availability.ConversationLag{Seconds: &lag},
			},
			{
				Ref: JSONLConversationRef(JSONLDM), Kind: string(ingest.ConversationDM),
				Snapshot: availability.ConversationSnapshot{Result: SnapshotResultNever},
				Backfill: ConversationBackfillInProgress, Lag: &availability.ConversationLag{},
			},
		},
	}
}

// acceptedStatusFixture returns an accepted caller's status: the caller
// block with its poster part and one row without lag, the upgrade counts
// withheld.
func acceptedStatusFixture() availability.Status {
	s := scopedStatusFixture()
	name := JSONLBotOneName
	s.Caller = &availability.CallerStatus{State: availability.CallerAccepted, CallerPoster: &availability.CallerPoster{
		PosterID: JSONLPosterID(JSONLBotOne), Name: &name, VisibleConversations: 1,
	}}
	s.Conversations = s.Conversations[:1]
	s.Conversations[0].Lag = nil
	s.Upgrade = &availability.UpgradeProgress{InProgress: true, CountsWithheld: true}
	return s
}

// walkerCase is one mutation of the baseline and the divergence the
// walker must report: the path and each surface's rendered value.
type walkerCase struct {
	name     string
	base     func() availability.Status
	mutate   func(*availability.Status)
	wantPath string
	wantVals [2]string
}

// assertWalkerCases runs each case: the mutated copy must diverge at
// wantPath with wantVals, and the baseline must equal its own copy.
func assertWalkerCases(t *testing.T, cases []walkerCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := tc.base()
			other := cloneStatus(t, base)
			tc.mutate(&other)
			err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: base, StatusSurfaceMCP: other})
			if err == nil {
				t.Fatalf("divergence not reported")
			}
			msg := err.Error()
			if !strings.Contains(msg, `at field "`+tc.wantPath+`"`) {
				t.Fatalf("diagnostic does not name field %q:\n%s", tc.wantPath, msg)
			}
			if !strings.Contains(msg, StatusSurfaceCLI+"="+tc.wantVals[0]) || !strings.Contains(msg, StatusSurfaceMCP+"="+tc.wantVals[1]) {
				t.Fatalf("diagnostic does not show %s=%s vs %s=%s:\n%s",
					StatusSurfaceCLI, tc.wantVals[0], StatusSurfaceMCP, tc.wantVals[1], msg)
			}
			if strings.Contains(msg, `"unknown"`) {
				t.Fatalf("diagnostic fell through to the unknown sentinel:\n%s", msg)
			}
		})
	}
}

func quote(s string) string { return fmt.Sprintf("%q", s) }

// TestCheckStatusEquivalence_NamesCallerFieldPath: the walker reports
// the caller block present on one surface only, each of its fields by
// JSON path, and the accepted part present on one surface only.
func TestCheckStatusEquivalence_NamesCallerFieldPath(t *testing.T) {
	c := StatusFieldCaller + "."
	assertWalkerCases(t, []walkerCase{
		{
			name: "block absent on one surface", base: acceptedStatusFixture,
			mutate:   func(s *availability.Status) { s.Caller = nil },
			wantPath: StatusFieldCaller, wantVals: [2]string{"present", "nil"},
		},
		{
			name: "state", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Caller.State = availability.CallerNotRecognized },
			wantPath: c + CallerFieldState, wantVals: [2]string{quote(StatusCallerAdmin), quote(StatusCallerNotRecognized)},
		},
		{
			name: "accepted part absent on one surface", base: acceptedStatusFixture,
			mutate:   func(s *availability.Status) { s.Caller.CallerPoster = nil },
			wantPath: c + CallerFieldPosterID, wantVals: [2]string{"present", "nil"},
		},
		{
			name: "poster ID", base: acceptedStatusFixture,
			mutate:   func(s *availability.Status) { s.Caller.PosterID = JSONLPosterID(JSONLBotTwo) },
			wantPath: c + CallerFieldPosterID, wantVals: [2]string{quote(JSONLPosterID(JSONLBotOne)), quote(JSONLPosterID(JSONLBotTwo))},
		},
		{
			name: "name null on one surface", base: acceptedStatusFixture,
			mutate:   func(s *availability.Status) { s.Caller.Name = nil },
			wantPath: c + CallerFieldName, wantVals: [2]string{quote(JSONLBotOneName), "null"},
		},
		{
			name: "visible conversations", base: acceptedStatusFixture,
			mutate:   func(s *availability.Status) { s.Caller.VisibleConversations = 2 },
			wantPath: c + CallerFieldVisibleConversations, wantVals: [2]string{"1", "2"},
		},
		{
			name: "warning", base: acceptedStatusFixture,
			mutate:   func(s *availability.Status) { s.Caller.Warning = StatusCallerZeroVisibleWarning },
			wantPath: c + CallerFieldWarning, wantVals: [2]string{`""`, quote(StatusCallerZeroVisibleWarning)},
		},
	})
}

// TestCheckStatusEquivalence_NamesConversationFieldPath: the walker
// reports the rows present on one surface only, their number, a row
// reference by position, and every column of a row by the row's
// reference, null against a value included.
func TestCheckStatusEquivalence_NamesConversationFieldPath(t *testing.T) {
	ch1 := JSONLConversationRef(JSONLChannelOne)
	dm := JSONLConversationRef(JSONLDM)
	r0 := conversationPath(StatusFieldConversations, ch1) + "."
	r1 := conversationPath(StatusFieldConversations, dm) + "."
	s0 := r0 + ConversationFieldSnapshot + "."
	s1 := r1 + ConversationFieldSnapshot + "."
	at := time.Date(2026, 10, 5, 9, 30, 15, 0, time.UTC)
	later := at.Add(time.Second)
	str := func(v string) *string { return &v }
	f := false
	n := int64(5)
	assertWalkerCases(t, []walkerCase{
		{
			name: "rows absent on one surface", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations = nil },
			wantPath: StatusFieldConversations, wantVals: [2]string{"present", "nil"},
		},
		{
			name: "length", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations = s.Conversations[:1] },
			wantPath: StatusFieldConversations + ".length", wantVals: [2]string{"2", "1"},
		},
		{
			name: "reference", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Ref = JSONLConversationRef(JSONLChannelTwo) },
			wantPath: StatusFieldConversations + "[1]." + ConversationFieldRef,
			wantVals: [2]string{quote(dm), quote(JSONLConversationRef(JSONLChannelTwo))},
		},
		{
			name: "name", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].Name = str(JSONLChannelTwoName) },
			wantPath: r0 + ConversationFieldName, wantVals: [2]string{quote(JSONLChannelOneName), quote(JSONLChannelTwoName)},
		},
		{
			name: "name null against a value", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Name = str(JSONLChannelTwoName) },
			wantPath: r1 + ConversationFieldName, wantVals: [2]string{"null", quote(JSONLChannelTwoName)},
		},
		{
			name: "kind", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Kind = string(ingest.ConversationGroupDM) },
			wantPath: r1 + ConversationFieldKind,
			wantVals: [2]string{quote(string(ingest.ConversationDM)), quote(string(ingest.ConversationGroupDM))},
		},
		{
			name: "snapshot result", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].Snapshot.Result = SnapshotResultOK },
			wantPath: s0 + SnapshotFieldResult, wantVals: [2]string{quote(SnapshotResultFailed), quote(SnapshotResultOK)},
		},
		{
			name: "snapshot error class null on one surface", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].Snapshot.ErrorClass = nil },
			wantPath: s0 + SnapshotFieldErrorClass, wantVals: [2]string{quote(string(ingest.ClassSourceUnavailable)), "null"},
		},
		{
			name: "snapshot last attempt", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].Snapshot.LastAttemptAt = &later },
			wantPath: s0 + SnapshotFieldLastAttemptAt, wantVals: [2]string{at.Format(time.RFC3339Nano), later.Format(time.RFC3339Nano)},
		},
		{
			name: "snapshot last successful null against a value", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Snapshot.LastSuccessfulAt = &at },
			wantPath: s1 + SnapshotFieldLastSuccessfulAt, wantVals: [2]string{"nil", "present"},
		},
		{
			name: "snapshot complete", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].Snapshot.Complete = &f },
			wantPath: s0 + SnapshotFieldComplete, wantVals: [2]string{"true", "false"},
		},
		{
			name: "snapshot complete null against a value", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Snapshot.Complete = &f },
			wantPath: s1 + SnapshotFieldComplete, wantVals: [2]string{"null", "false"},
		},
		{
			name: "snapshot age beyond the tolerance", base: scopedStatusFixture,
			mutate: func(s *availability.Status) {
				v := *s.Conversations[0].Snapshot.AgeSeconds + int64(StatusAgeTolerance/time.Second) + 1
				s.Conversations[0].Snapshot.AgeSeconds = &v
			},
			wantPath: s0 + SnapshotFieldAgeSeconds,
			wantVals: [2]string{"120", fmt.Sprint(120 + int64(StatusAgeTolerance/time.Second) + 1)},
		},
		{
			name: "snapshot age null against a value", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Snapshot.AgeSeconds = &n },
			wantPath: s1 + SnapshotFieldAgeSeconds, wantVals: [2]string{"null", "5"},
		},
		{
			name: "backfill", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Backfill = ConversationBackfillComplete },
			wantPath: r1 + ConversationFieldBackfill,
			wantVals: [2]string{quote(ConversationBackfillInProgress), quote(ConversationBackfillComplete)},
		},
		{
			name: "last sync", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].LastSyncAt = &later },
			wantPath: r0 + ConversationFieldLastSyncAt, wantVals: [2]string{at.Format(time.RFC3339Nano), later.Format(time.RFC3339Nano)},
		},
		{
			name: "error class null on one surface", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].ErrorClass = nil },
			wantPath: r0 + ConversationFieldErrorClass, wantVals: [2]string{quote(string(ingest.ClassMalformedSource)), "null"},
		},
		{
			name: "fetched count", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].FetchedCount = 8 },
			wantPath: r0 + ConversationFieldFetchedCount, wantVals: [2]string{"7", "8"},
		},
		{
			name: "stored count", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].StoredCount = 1 },
			wantPath: r1 + ConversationFieldStoredCount, wantVals: [2]string{"0", "1"},
		},
		{
			name: "lag absent on one surface", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[0].Lag = nil },
			wantPath: r0 + ConversationFieldLag, wantVals: [2]string{"present", "nil"},
		},
		{
			name: "lag null against a value", base: scopedStatusFixture,
			mutate:   func(s *availability.Status) { s.Conversations[1].Lag = &availability.ConversationLag{Seconds: &n} },
			wantPath: r1 + ConversationFieldLag, wantVals: [2]string{"null", "5"},
		},
		{
			name: "lag beyond the tolerance", base: scopedStatusFixture,
			mutate: func(s *availability.Status) {
				v := *s.Conversations[0].Lag.Seconds - int64(StatusAgeTolerance/time.Second) - 1
				s.Conversations[0].Lag = &availability.ConversationLag{Seconds: &v}
			},
			wantPath: r0 + ConversationFieldLag,
			wantVals: [2]string{"86400", fmt.Sprint(86400 - int64(StatusAgeTolerance/time.Second) - 1)},
		},
	})
}

// TestCheckStatusEquivalence_NamesWithheldUpgradeCounts: an upgrade
// block whose counts are withheld on one surface only diverges at the
// count it withholds, so a redaction applied on one surface alone is
// reported.
func TestCheckStatusEquivalence_NamesWithheldUpgradeCounts(t *testing.T) {
	u := StatusFieldUpgrade + "."
	assertWalkerCases(t, []walkerCase{
		{
			name: "counts withheld on one surface", base: scopedStatusFixture,
			mutate: func(s *availability.Status) {
				s.Upgrade = &availability.UpgradeProgress{InProgress: true, CountsWithheld: true}
			},
			wantPath: u + StatusFieldDone, wantVals: [2]string{"3", "withheld"},
		},
		{
			name: "counts shown on one surface", base: acceptedStatusFixture,
			mutate:   func(s *availability.Status) { s.Upgrade = &availability.UpgradeProgress{InProgress: true} },
			wantPath: u + StatusFieldDone, wantVals: [2]string{"withheld", "0"},
		},
	})
}

// TestCheckStatusEquivalence_AgesWithinToleranceAreEqual: two reads of
// the same state moments apart differ only in their now-relative values;
// within StatusAgeTolerance (at the bound included, either direction)
// they pass, and the compared statuses are not modified.
func TestCheckStatusEquivalence_AgesWithinToleranceAreEqual(t *testing.T) {
	tol := int64(StatusAgeTolerance / time.Second)
	for _, delta := range []int64{1, -1, tol, -tol} {
		t.Run(fmt.Sprint(delta), func(t *testing.T) {
			base := scopedStatusFixture()
			later := cloneStatus(t, base)
			age := *later.Conversations[0].Snapshot.AgeSeconds + delta
			lag := *later.Conversations[0].Lag.Seconds + delta
			later.Conversations[0].Snapshot.AgeSeconds = &age
			later.Conversations[0].Lag = &availability.ConversationLag{Seconds: &lag}
			if err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: base, StatusSurfaceMCP: later}); err != nil {
				t.Fatalf("reads %ds apart reported divergent: %v", delta, err)
			}
			if *later.Conversations[0].Snapshot.AgeSeconds != age || *later.Conversations[0].Lag.Seconds != lag {
				t.Fatalf("the comparison modified the compared status")
			}
		})
	}
	// A difference in another field is still reported, not hidden by the
	// tolerance applied to the ages.
	base := scopedStatusFixture()
	other := cloneStatus(t, base)
	age := *other.Conversations[0].Snapshot.AgeSeconds + 1
	other.Conversations[0].Snapshot.AgeSeconds = &age
	other.Conversations[1].StoredCount = 3
	err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: base, StatusSurfaceMCP: other})
	want := conversationPath(StatusFieldConversations, JSONLConversationRef(JSONLDM)) + "." + ConversationFieldStoredCount
	if err == nil || !strings.Contains(err.Error(), `at field "`+want+`"`) {
		t.Fatalf("stored count divergence beside an age within tolerance: %v; want field %q", err, want)
	}
}

// TestCheckStatusEquivalence_IdenticalScopedStatusesPass: identical
// statuses with each caller-scoped shape are no divergence.
func TestCheckStatusEquivalence_IdenticalScopedStatusesPass(t *testing.T) {
	zero := acceptedStatusFixture()
	zero.Caller.VisibleConversations = 0
	zero.Caller.Warning = StatusCallerZeroVisibleWarning
	zero.Conversations = nil
	for name, s := range map[string]availability.Status{
		"admin":                 scopedStatusFixture(),
		"accepted":              acceptedStatusFixture(),
		"accepted zero visible": zero,
		"refused": {
			Query: availability.PathStatus{State: availability.StateOperational}, Ingest: availability.PathStatus{State: availability.StateOperational},
			Mode: availability.ModeEnforced, Caller: &availability.CallerStatus{State: availability.CallerMissing},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := CheckStatusEquivalence(map[string]availability.Status{StatusSurfaceCLI: s, StatusSurfaceMCP: cloneStatus(t, s)}); err != nil {
				t.Fatalf("identical statuses reported divergent: %v", err)
			}
		})
	}
}
