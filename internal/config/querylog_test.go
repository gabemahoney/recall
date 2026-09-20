package config

import (
	"strings"
	"testing"
)

// clearQueryLogEnv scrubs QueryLogEnvVar so each case starts from a
// known base regardless of the caller's env. Note the RULING pinned in
// the empty==unset case below: t.Setenv can only set a value, not truly
// unset one, so empty == unset must hold for this helper to give an
// "unset-equivalent" base.
func clearQueryLogEnv(t *testing.T) {
	t.Helper()
	t.Setenv(QueryLogEnvVar, "")
}

// TestResolveQueryLogging table-drives the QueryLogEnvVar resolution
// contract (SR-4): default-enabled when unset/empty, explicit on/off,
// case-folding, whitespace-trimming, and the hard-fail on a bogus value.
// The seven near-identical per-case funcs this replaced each set the env
// and asserted one bool/err — exactly the shape the test-writing guide's
// 3+ rule says to fold into a table.
//
// Two behaviours stay visible as NAMED cases rather than being implied:
//   - "empty string == unset (enabled)" is the load-bearing RULING that
//     makes env isolation across these cases work at all (t.Setenv cannot
//     truly unset a variable, so clearQueryLogEnv relies on empty==unset).
//   - the invalid-value case sets wantErr and the shared error-message
//     assertions below then pin that the error names the variable AND lists
//     both accepted values, so an operator sees WHICH knob to fix and HOW.
func TestResolveQueryLogging(t *testing.T) {
	// setEnv==false leaves the var at the cleared (empty) base to exercise
	// the unset-equivalent path; otherwise value is written verbatim so a
	// case can carry surrounding whitespace or wrong case.
	cases := []struct {
		name        string
		setEnv      bool
		value       string
		wantEnabled bool
		wantErr     bool
	}{
		{name: "unset is enabled (default)", setEnv: false, wantEnabled: true},
		{name: "empty string == unset (enabled)", setEnv: true, value: "", wantEnabled: true},
		{name: "on is enabled", setEnv: true, value: QueryLogOn, wantEnabled: true},
		{name: "off is disabled", setEnv: true, value: QueryLogOff, wantEnabled: false},
		{name: "case-folded ON is enabled", setEnv: true, value: strings.ToUpper(QueryLogOn), wantEnabled: true},
		{name: "whitespace-trimmed off is disabled", setEnv: true, value: " " + QueryLogOff + " ", wantEnabled: false},
		{name: "invalid value errors", setEnv: true, value: "maybe", wantErr: true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			clearQueryLogEnv(t)
			if tc.setEnv {
				t.Setenv(QueryLogEnvVar, tc.value)
			}

			got, err := ResolveQueryLogging()

			if tc.wantErr {
				if err == nil {
					t.Fatalf("value %q: expected error, got enabled=%v", tc.value, got)
				}
				// The error must name the variable so an operator knows
				// WHICH knob to fix...
				if !strings.Contains(err.Error(), QueryLogEnvVar) {
					t.Errorf("error should name the variable %q, got: %v", QueryLogEnvVar, err)
				}
				// ...and list BOTH accepted values so the fix is self-evident.
				if !strings.Contains(err.Error(), QueryLogOn) {
					t.Errorf("error should list %q, got: %v", QueryLogOn, err)
				}
				if !strings.Contains(err.Error(), QueryLogOff) {
					t.Errorf("error should list %q, got: %v", QueryLogOff, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("value %q: unexpected error: %v", tc.value, err)
			}
			if got != tc.wantEnabled {
				t.Fatalf("value %q: enabled = %v, want %v", tc.value, got, tc.wantEnabled)
			}
		})
	}
}
