package testkit

// Untagged unit test pinning the release harness's requiredEnv error
// text (Epic E16 / t3.o7w.yr.qt.3y PM ask). The full release harness
// carries `//go:build release`, but the make target's usage doc and
// downstream diagnostics both quote this exact spelling, so a wording
// drift is worth catching under an ordinary `go test ./...` run.

import (
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

func TestRequiredEnv_UnsetErrorText(t *testing.T) {
	// t.Setenv guarantees the var is empty for the scope of this test
	// even if a developer exported it in their shell.
	t.Setenv(config.TEIEndpointEnvVar, "")
	if _, err := requiredEnv(config.TEIEndpointEnvVar); err == nil {
		t.Fatalf("requiredEnv on empty var returned nil error")
	} else {
		msg := err.Error()
		for _, want := range []string{
			"release harness: env ",
			config.TEIEndpointEnvVar,
			"is required",
			"make release-validate",
		} {
			if !strings.Contains(msg, want) {
				t.Errorf("requiredEnv error missing pin %q\n  got: %s", want, msg)
			}
		}
	}
}

func TestRequiredEnv_SetPassesThrough(t *testing.T) {
	t.Setenv(config.TEIEndpointEnvVar, "http://127.0.0.1:8080")
	v, err := requiredEnv(config.TEIEndpointEnvVar)
	if err != nil {
		t.Fatalf("requiredEnv on set var returned error: %v", err)
	}
	if v != "http://127.0.0.1:8080" {
		t.Errorf("requiredEnv passthrough mismatch: got %q", v)
	}
}
