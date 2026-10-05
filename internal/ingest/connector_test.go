package ingest_test

// Scope: the connector contract's value helpers (SR-4.1, SR-4.3):
// MembershipReport.IsZero, which tells a failed Membership read with no
// report from a partial one, and the health detail an *Error records.
//
// Not here: how the runner acts on either (internal/connector/
// runner_test.go) and the legacy ingester seam (ingester_test.go).

import (
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

func TestMembershipReport_IsZeroOnlyForNoReport(t *testing.T) {
	member := []string{testkit.ContractPosterNative}
	cases := []struct {
		name string
		r    ingest.MembershipReport
		want bool
	}{
		{"the zero report", ingest.MembershipReport{}, true},
		{"empty, non-nil lists", ingest.MembershipReport{Members: []string{}, NonMembers: []string{}}, true},
		{"a member", ingest.MembershipReport{Members: member}, false},
		{"complete with nobody a member", ingest.MembershipReport{Complete: true}, false},
		{"a confirmed non-member only", ingest.MembershipReport{NonMembers: member}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.r.IsZero(); got != tc.want {
				t.Fatalf("IsZero() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestError_HealthDetailJoinsLineRetryAndDetail(t *testing.T) {
	cases := []struct {
		name string
		err  *ingest.Error
		want string
	}{
		{"nothing to say", &ingest.Error{Class: ingest.ClassInternal}, ""},
		{"a line", &ingest.Error{Class: ingest.ClassMalformedSource, Line: 7}, "line 7"},
		{"line, retry and detail, in that order",
			&ingest.Error{Class: ingest.ClassRateLimited, Line: 2, RetryAfter: 30 * time.Second, Detail: "page"},
			"line 2; retry after 30s; page"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.HealthDetail(); got != tc.want {
				t.Fatalf("HealthDetail() = %q, want %q", got, tc.want)
			}
			if got := ingest.HealthDetailOf(tc.err); got != tc.want {
				t.Fatalf("HealthDetailOf = %q, want %q", got, tc.want)
			}
		})
	}
}
