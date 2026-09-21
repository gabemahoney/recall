package config

import (
	"strings"
	"testing"
)

// clearInvocationLogCapEnv scrubs InvocationLogCapEnvVar so each case starts
// from a known base regardless of the caller's env. As with clearQueryLogEnv,
// the empty==unset RULING is load-bearing: t.Setenv can only set a value, not
// truly unset one, so empty must resolve identically to unset for this helper
// to give an "unset-equivalent" base (the "empty string == unset" case below
// pins that behaviour).
func clearInvocationLogCapEnv(t *testing.T) {
	t.Helper()
	t.Setenv(InvocationLogCapEnvVar, "")
}

// TestResolveInvocationLogCap table-drives the InvocationLogCapEnvVar
// resolution contract (SR-6.1): default-on-unset, empty==unset, a valid
// positive integer overriding the default, whitespace-trimming, and the loud
// resolution error on any other value (non-numeric, zero, negative).
//
// This file covers ONLY resolution. It deliberately does not exercise the
// surface-specific handling of a resolution error — serve hard-fail
// (epic t1.d9w.72) and CLI silent skip (epic t1.d9w.i8) — which later epics
// wire and test.
//
// Two behaviours stay visible as NAMED cases rather than being implied:
//   - "empty string == unset" is the RULING that makes env isolation across
//     these cases work (t.Setenv cannot truly unset a variable, so
//     clearInvocationLogCapEnv relies on empty==unset).
//   - each malformed case sets wantErr and the shared error-message
//     assertions below then pin that the error names the variable AND states
//     the accepted form, so an operator sees WHICH knob to fix and HOW.
func TestResolveInvocationLogCap(t *testing.T) {
	// setEnv==false leaves the var at the cleared (empty) base to exercise
	// the unset-equivalent path; otherwise value is written verbatim so a
	// case can carry surrounding whitespace or a malformed spelling.
	cases := []struct {
		name    string
		setEnv  bool
		value   string
		wantCap int
		wantErr bool
	}{
		{name: "unset resolves to default", setEnv: false, wantCap: DefaultInvocationLogCap},
		{name: "empty string == unset (default)", setEnv: true, value: "", wantCap: DefaultInvocationLogCap},
		{name: "valid positive integer overrides default", setEnv: true, value: "250", wantCap: 250},
		{name: "whitespace-trimmed value overrides default", setEnv: true, value: "  250  ", wantCap: 250},
		{name: "non-numeric text errors", setEnv: true, value: "lots", wantErr: true},
		{name: "zero errors", setEnv: true, value: "0", wantErr: true},
		{name: "negative errors", setEnv: true, value: "-1", wantErr: true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			clearInvocationLogCapEnv(t)
			if tc.setEnv {
				t.Setenv(InvocationLogCapEnvVar, tc.value)
			}

			got, err := ResolveInvocationLogCap()

			if tc.wantErr {
				if err == nil {
					t.Fatalf("value %q: expected error, got cap=%d", tc.value, got)
				}
				// The error must name the variable so an operator knows
				// WHICH knob to fix...
				if !strings.Contains(err.Error(), InvocationLogCapEnvVar) {
					t.Errorf("error should name the variable %q, got: %v", InvocationLogCapEnvVar, err)
				}
				// ...and state the accepted form so the fix is self-evident.
				if !strings.Contains(err.Error(), "positive") {
					t.Errorf("error should state the accepted form (a positive decimal integer), got: %v", err)
				}
				return
			}

			if err != nil {
				t.Fatalf("value %q: unexpected error: %v", tc.value, err)
			}
			if got != tc.wantCap {
				t.Fatalf("value %q: cap = %d, want %d", tc.value, got, tc.wantCap)
			}
		})
	}
}
