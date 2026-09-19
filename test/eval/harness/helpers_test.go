package harness

// Shared test helpers for the harness package. Kept in its own file so
// that they remain available after the deletion of the legacy planner
// tests (planner_test.go no longer exists), without breaking
// capture_test.go or the resolve tests.

import (
	"testing"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// testManifest loads the eval corpus manifest for use by tests in this
// package. Panics on error so callers can stay one-liners.
func testManifest() *corpusfmt.Manifest {
	path := "../corpus/manifest.yaml"
	m, err := corpusfmt.LoadManifest(path)
	if err != nil {
		panic(err)
	}
	return m
}

// pickChannel returns the first "channel"-kind manifest entry (DMs are
// not offered to the planner, so this mirrors the production surface).
// Shared by capture_test.go and resolve_test.go.
func pickChannel(t *testing.T, m *corpusfmt.Manifest) corpusfmt.Channel {
	t.Helper()
	for _, c := range m.Channels {
		if c.Kind == "channel" {
			return c
		}
	}
	t.Fatal("manifest has no channel-kind entries")
	return corpusfmt.Channel{}
}

// pickUser returns the first non-bot manifest user. Shared by
// capture_test.go and resolve_test.go.
func pickUser(t *testing.T, m *corpusfmt.Manifest) corpusfmt.User {
	t.Helper()
	for _, u := range m.Users {
		if !u.Bot {
			return u
		}
	}
	t.Fatal("manifest has no non-bot users")
	return corpusfmt.User{}
}
