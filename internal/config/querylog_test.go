package config

import (
	"strings"
	"testing"
)

// clearQueryLogEnv scrubs QueryLogEnvVar so each case starts from a
// known base regardless of the caller's env. Note the RULING pinned in
// TestResolveQueryLogging_EmptyIsUnset: t.Setenv can only set a value,
// not truly unset one, so empty == unset must hold for this helper to
// give an "unset-equivalent" base.
func clearQueryLogEnv(t *testing.T) {
	t.Helper()
	t.Setenv(QueryLogEnvVar, "")
}

func TestResolveQueryLogging_UnsetIsEnabled(t *testing.T) {
	clearQueryLogEnv(t)

	got, err := ResolveQueryLogging()
	if err != nil {
		t.Fatalf("ResolveQueryLogging: %v", err)
	}
	if !got {
		t.Fatalf("unset: got disabled, want enabled (default)")
	}
}

func TestResolveQueryLogging_OnIsEnabled(t *testing.T) {
	clearQueryLogEnv(t)
	t.Setenv(QueryLogEnvVar, QueryLogOn)

	got, err := ResolveQueryLogging()
	if err != nil {
		t.Fatalf("ResolveQueryLogging: %v", err)
	}
	if !got {
		t.Fatalf("%q: got disabled, want enabled", QueryLogOn)
	}
}

func TestResolveQueryLogging_OffIsDisabled(t *testing.T) {
	clearQueryLogEnv(t)
	t.Setenv(QueryLogEnvVar, QueryLogOff)

	got, err := ResolveQueryLogging()
	if err != nil {
		t.Fatalf("ResolveQueryLogging: %v", err)
	}
	if got {
		t.Fatalf("%q: got enabled, want disabled", QueryLogOff)
	}
}

// TestResolveQueryLogging_EmptyIsUnset pins the RULING that an empty
// string resolves identically to unset (enabled). This is load-bearing:
// t.Setenv cannot truly unset a variable, so the empty==unset ruling is
// what makes env isolation across these tests work.
func TestResolveQueryLogging_EmptyIsUnset(t *testing.T) {
	t.Setenv(QueryLogEnvVar, "")

	got, err := ResolveQueryLogging()
	if err != nil {
		t.Fatalf("ResolveQueryLogging: %v", err)
	}
	if !got {
		t.Fatalf("empty string: got disabled, want enabled (empty == unset)")
	}
}

func TestResolveQueryLogging_InvalidErrors(t *testing.T) {
	clearQueryLogEnv(t)
	t.Setenv(QueryLogEnvVar, "maybe")

	_, err := ResolveQueryLogging()
	if err == nil {
		t.Fatal("expected error for invalid value")
	}
	// The error must name the variable so an operator knows WHICH knob
	// to fix.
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
}

// TestResolveQueryLogging_CaseFoldedOn checks the value is case-folded:
// "ON" resolves to enabled.
func TestResolveQueryLogging_CaseFoldedOn(t *testing.T) {
	clearQueryLogEnv(t)
	t.Setenv(QueryLogEnvVar, strings.ToUpper(QueryLogOn))

	got, err := ResolveQueryLogging()
	if err != nil {
		t.Fatalf("ResolveQueryLogging: %v", err)
	}
	if !got {
		t.Fatalf("%q: got disabled, want enabled (case-folded)", strings.ToUpper(QueryLogOn))
	}
}

// TestResolveQueryLogging_WhitespaceTrimmedOff checks surrounding
// whitespace is trimmed: " off " resolves to disabled.
func TestResolveQueryLogging_WhitespaceTrimmedOff(t *testing.T) {
	clearQueryLogEnv(t)
	t.Setenv(QueryLogEnvVar, " "+QueryLogOff+" ")

	got, err := ResolveQueryLogging()
	if err != nil {
		t.Fatalf("ResolveQueryLogging: %v", err)
	}
	if got {
		t.Fatalf("%q: got enabled, want disabled (whitespace-trimmed)", " "+QueryLogOff+" ")
	}
}
