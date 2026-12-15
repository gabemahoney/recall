package ingest_test

// Scope: the connector contract's value helpers:
// MembershipReport.IsZero, which tells a failed Membership read with no
// report from a partial one, the health detail an *Error records, and
// HealthDetailLine, its reader (the line status shows for a
// malformed_source instance), and Credential-state classification.
//
// Not here: how the runner acts on either (internal/connector/
// runner_test.go) and the legacy ingester seam (ingester_test.go).

import (
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

func TestCredentialState_ClosedSetAndFailingClassification(t *testing.T) {
	for _, tc := range []struct {
		name         string
		state        ingest.CredentialState
		valid, fails bool
	}{
		{"ok", ingest.CredentialStateOK, true, false},
		{"rate limited", ingest.CredentialStateRateLimited, true, false},
		{"duplicate", ingest.CredentialStateDuplicate, true, false},
		{"auth", ingest.CredentialStateAuth, true, true},
		{"missing scope", ingest.CredentialStateMissingScope, true, true},
		{"tenant mismatch", ingest.CredentialStateTenantMismatch, true, true},
		{"source unavailable", ingest.CredentialStateSourceUnavailable, true, true},
		{"malformed source", ingest.CredentialStateMalformedSource, true, true},
		{"internal", ingest.CredentialStateInternal, true, true},
		{"empty", "", false, false},
		{"instance state", "backfilling", false, false},
		{"unsupported", ingest.CredentialState(testkit.NewAdminSecret(t).Reveal()), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.state.Valid(); got != tc.valid {
				t.Errorf("Valid = %v, want %v", got, tc.valid)
			}
			if got := tc.state.Failing(); got != tc.fails {
				t.Errorf("Failing = %v, want %v", got, tc.fails)
			}
		})
	}
}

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

// TestHealthDetailLine pins HealthDetail's reader: the line round-trips
// from every detail HealthDetail writes with one, and anything else, a
// detail whose free text merely starts like a line included, reads 0.
func TestHealthDetailLine(t *testing.T) {
	cases := []struct {
		name   string
		detail string
		want   int
	}{
		{"empty", "", 0},
		{"no line, retry and detail", (&ingest.Error{Class: ingest.ClassRateLimited, RetryAfter: time.Second, Detail: "page"}).HealthDetail(), 0},
		{"free text starting like a line", (&ingest.Error{Class: ingest.ClassMalformedSource, Detail: "line 5 is bad"}).HealthDetail(), 0},
		{"zero", "line 0", 0},
		{"negative", "line -3", 0},
		{"signed", "line +3", 0},
		{"leading zero", "line 07", 0},
		{"not a number", "line x", 0},
		{"trailing junk", "line 12x", 0},
		{"no number", "line ", 0},
		{"leading space", " line 3", 0},
		{"wrong separator", "line 3, page", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ingest.HealthDetailLine(tc.detail); got != tc.want {
				t.Fatalf("HealthDetailLine(%q) = %d, want %d", tc.detail, got, tc.want)
			}
		})
	}

	roundTrip := []*ingest.Error{
		{Class: ingest.ClassMalformedSource, Line: 1},
		{Class: ingest.ClassMalformedSource, Line: 12, Detail: "unterminated record"},
		{Class: ingest.ClassRateLimited, Line: 2, RetryAfter: 30 * time.Second, Detail: "page"},
	}
	for _, e := range roundTrip {
		detail := e.HealthDetail()
		if got := ingest.HealthDetailLine(detail); got != e.Line {
			t.Errorf("HealthDetailLine(%q) = %d, want the written line %d", detail, got, e.Line)
		}
	}
}
