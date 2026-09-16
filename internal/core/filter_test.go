package core

// Filter grammar parse & validation tests (t3.o7w.ad.pz.9r).
//
// Pins the NewFilter validation contract independent of any store:
//   - Each dimension of FilterSpec constructs cleanly.
//   - Empty pair keys are rejected at construction.
//   - After > Before is documented as valid + TrivialEmpty (not an error).
//   - The zero-value spec is valid (browse everything).
//
// No corpus literals — pure grammar. Synthetic keys/values only (SR-10.1).

import (
	"strings"
	"testing"
	"time"
)

// filterCaseB is the table row shape for TestNewFilter_TableB.
type filterCaseB struct {
	name          string
	spec          FilterSpec
	wantErr       bool
	errSubstr     string // when wantErr: substring the error must contain
	wantTrivEmpty bool
	wantHasPairs  bool
}

func TestNewFilter_TableB(t *testing.T) {
	// Two well-separated instants used across After/Before cases. Neither
	// value has any corpus meaning; they exist only so the sort direction
	// in After>Before is observable.
	early := time.Date(2027, 3, 1, 0, 0, 0, 0, time.UTC)
	late := time.Date(2027, 4, 1, 0, 0, 0, 0, time.UTC)

	cases := []filterCaseB{
		{
			name: "zero-value spec is a valid browse-everything filter",
			spec: FilterSpec{},
		},
		{
			name: "source-only spec",
			spec: FilterSpec{Source: "src-b"},
		},
		{
			name: "scope-only spec",
			spec: FilterSpec{Scope: "scope-b"},
		},
		{
			name: "author-only spec",
			spec: FilterSpec{Author: "author-b"},
		},
		{
			name: "after-only spec",
			spec: FilterSpec{After: early},
		},
		{
			name: "before-only spec",
			spec: FilterSpec{Before: late},
		},
		{
			name: "after == before is a valid (non-trivial-empty) range",
			spec: FilterSpec{After: early, Before: early},
		},
		{
			name:         "single pair spec is valid and reports HasPairs",
			spec:         FilterSpec{Pairs: []KV{{Key: "k1", Value: "v1", ValueSet: true}}},
			wantHasPairs: true,
		},
		{
			name: "multi-pair spec accumulates all pairs",
			spec: FilterSpec{Pairs: []KV{
				{Key: "k1", Value: "v1", ValueSet: true},
				{Key: "k2", Value: "v2", ValueSet: true},
				{Key: "k3", Value: "", ValueSet: true},
			}},
			wantHasPairs: true,
		},
		{
			name:         "bare key-exists pair spec is valid (C1: ValueSet=false)",
			spec:         FilterSpec{Pairs: []KV{{Key: "k1"}}},
			wantHasPairs: true,
		},
		{
			name: "bare and equality shapes mix in one spec",
			spec: FilterSpec{Pairs: []KV{
				{Key: "k1"},
				{Key: "k2", Value: "v2", ValueSet: true},
				{Key: "k3", Value: "", ValueSet: true},
			}},
			wantHasPairs: true,
		},
		{
			name: "all dimensions present in one spec",
			spec: FilterSpec{
				Source: "src-b",
				Scope:  "scope-b",
				Author: "author-b",
				After:  early,
				Before: late,
				Pairs:  []KV{{Key: "k1", Value: "v1", ValueSet: true}},
			},
			wantHasPairs: true,
		},
		{
			name:          "After > Before pinned: valid filter, TrivialEmpty true",
			spec:          FilterSpec{After: late, Before: early},
			wantTrivEmpty: true,
		},
		{
			name:      "empty pair key rejected at construction",
			spec:      FilterSpec{Pairs: []KV{{Key: "", Value: "v", ValueSet: true}}},
			wantErr:   true,
			errSubstr: "empty pair key",
		},
		{
			name:      "empty pair key rejected in the bare shape too",
			spec:      FilterSpec{Pairs: []KV{{Key: ""}}},
			wantErr:   true,
			errSubstr: "empty pair key",
		},
		{
			name: "empty pair key rejected even when other pairs are valid",
			spec: FilterSpec{Pairs: []KV{
				{Key: "k1", Value: "v1", ValueSet: true},
				{Key: "", Value: "v2", ValueSet: true},
			}},
			wantErr:   true,
			errSubstr: "empty pair key",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			f, err := NewFilter(tc.spec)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("NewFilter: expected error, got nil (filter=%+v)", f)
				}
				if tc.errSubstr != "" && !strings.Contains(err.Error(), tc.errSubstr) {
					t.Fatalf("NewFilter error %q must contain %q", err.Error(), tc.errSubstr)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewFilter: unexpected error: %v", err)
			}
			if got := f.TrivialEmpty(); got != tc.wantTrivEmpty {
				t.Fatalf("TrivialEmpty=%v want %v", got, tc.wantTrivEmpty)
			}
			if got := f.HasPairs(); got != tc.wantHasPairs {
				t.Fatalf("HasPairs=%v want %v", got, tc.wantHasPairs)
			}
		})
	}
}

// TestNewFilter_AfterBeforeContract_B pins the deliberate After>Before
// contract in a stand-alone test (called out separately in the ticket
// so a future flip to "error" fails this test loudly, not silently).
func TestNewFilter_AfterBeforeContract_B(t *testing.T) {
	after := time.Date(2027, 5, 1, 0, 0, 0, 0, time.UTC)
	before := time.Date(2027, 4, 1, 0, 0, 0, 0, time.UTC)

	f, err := NewFilter(FilterSpec{After: after, Before: before})
	if err != nil {
		t.Fatalf("After>Before must be valid, got error: %v", err)
	}
	if !f.TrivialEmpty() {
		t.Fatalf("After>Before must set TrivialEmpty=true")
	}
}
