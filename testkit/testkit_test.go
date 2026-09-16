package testkit

// Tests: testkit Handle accessors and constant-surface coverage
// (t3.o7w.ad.xg.ia).
//
// corpus_test.go owns the loader / drift / row-shape assertions.
// This file focuses on Handle behavior and on the exported constant
// tables themselves — every AllChannels / AllAuthors / AllItemExternalIDs
// entry must be reachable from a loaded Handle, and Handle.Item must
// panic on non-corpus IDs (a programmer error signal that never
// belongs in downstream test code).

import (
	"strings"
	"testing"
	"time"
)

// mustParseRFC3339 is a tiny helper so the timestamp-sentinel test
// reads top-down. Split out here rather than inlined because it's
// called four times and the error handling would drown the test.
func mustParseRFC3339(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse %q: %v", s, err)
	}
	return ts
}

// TestHandle_ItemForEveryExternalID: every ItemExternalID constant
// resolves via Handle.Item to a non-zero row. Combined with
// TestLoad_ItemIdentityMatchesConstants in corpus_test.go this pins
// SR-10.1's rule that "reachable via a named constant" holds for the
// entire constant surface.
func TestHandle_ItemForEveryExternalID(t *testing.T) {
	h := Load(t)
	for _, id := range AllItemExternalIDs {
		it := h.Item(id)
		if it.ID == 0 {
			t.Errorf("%s: Handle.Item returned zero-value row (never persisted?)", id)
		}
		if it.ExternalID != id {
			t.Errorf("%s: Handle.Item.ExternalID = %q, want %q", id, it.ExternalID, id)
		}
	}
}

// TestHandle_ItemPanicsOnUnknownID: Handle.Item's docstring promises
// a panic on unknown IDs (a "constants ARE the API" contract — a
// non-constant lookup is a programming error, not a runtime one).
// Verifying the panic locks that contract.
func TestHandle_ItemPanicsOnUnknownID(t *testing.T) {
	h := Load(t)
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("Handle.Item(unknown): want panic, got return")
		}
		msg, ok := r.(string)
		if !ok {
			t.Fatalf("panic value is %T (%v), want string", r, r)
		}
		if !strings.Contains(msg, "no corpus item") {
			t.Errorf("panic message %q does not describe the miss", msg)
		}
	}()
	_ = h.Item("corp-does-not-exist")
}

// TestHandle_CloseIdempotent: Handle.Close is registered with
// tb.Cleanup, so if a caller also calls Close explicitly, the second
// call must be a no-op. Locking this matters because Load's docstring
// promises "Idempotent."
func TestHandle_CloseIdempotent(t *testing.T) {
	h := Load(t)
	if err := h.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestConstants_AllChannelsCoverage: every AllChannels entry maps to
// items in the loaded set. This is the "no channel constant is dead
// code" guard — a channel introduced without corpus content would
// pass Load's drift check (verifyChannels only enforces that a file
// exists, not that it has rows) but leaves the constant meaningless.
func TestConstants_AllChannelsCoverage(t *testing.T) {
	h := Load(t)
	perChannel := map[string]int{}
	for _, it := range h.Items {
		perChannel[it.Scope]++
	}
	for _, ch := range AllChannels {
		if perChannel[ch] == 0 {
			t.Errorf("AllChannels contains %q but the loaded corpus has zero items in that channel", ch)
		}
	}
}

// TestConstants_AllAuthorsAppearInCorpus: SR-10.1's constant-surface
// rule only enforces that a constant IS the reference. This test
// asserts the softer "every Author constant is actually used by at
// least one row" property — a dead author constant is a test-code
// smell that would trip anyone building an author-filter test.
func TestConstants_AllAuthorsAppearInCorpus(t *testing.T) {
	h := Load(t)
	seen := map[string]struct{}{}
	for _, it := range h.Items {
		seen[it.Author] = struct{}{}
	}
	for _, a := range AllAuthors {
		if _, ok := seen[a]; !ok {
			t.Errorf("AllAuthors contains %q but no corpus item has that author", a)
		}
	}
	// And no author outside the declared set slipped in.
	declared := map[string]struct{}{}
	for _, a := range AllAuthors {
		declared[a] = struct{}{}
	}
	for a := range seen {
		if _, ok := declared[a]; !ok {
			t.Errorf("corpus has author %q with no AllAuthors constant", a)
		}
	}
}

// TestConstants_TimestampSentinelsBoundTheCorpus: TimestampBeforeAll
// and TimestampAfterAll are documented as just-outside sentinels
// callers use to build empty-set assertions. This test locks the
// property that every corpus row falls STRICTLY between them — a
// corpus edit that pushed a row outside the sentinels would silently
// break every browse-filter test that uses them.
func TestConstants_TimestampSentinelsBoundTheCorpus(t *testing.T) {
	h := Load(t)
	before := mustParseRFC3339(t, TimestampBeforeAll)
	after := mustParseRFC3339(t, TimestampAfterAll)
	start := mustParseRFC3339(t, TimestampRangeStart)
	end := mustParseRFC3339(t, TimestampRangeEnd)

	if !before.Before(start) {
		t.Errorf("TimestampBeforeAll (%s) must be strictly before TimestampRangeStart (%s)",
			TimestampBeforeAll, TimestampRangeStart)
	}
	if !after.After(end) {
		t.Errorf("TimestampAfterAll (%s) must be strictly after TimestampRangeEnd (%s)",
			TimestampAfterAll, TimestampRangeEnd)
	}
	for _, it := range h.Items {
		if !it.Timestamp.After(before) {
			t.Errorf("%s: timestamp %s not strictly after TimestampBeforeAll", it.ExternalID, it.Timestamp)
		}
		if !it.Timestamp.Before(after) {
			t.Errorf("%s: timestamp %s not strictly before TimestampAfterAll", it.ExternalID, it.Timestamp)
		}
	}
}
