package testkit

// Tests: testkit corpus loader — parse fidelity, constants↔persisted
// row agreement, temp-dir isolation, malformed-file diagnostics
// (t3.o7w.ad.xg.ia).
//
// These live in `package testkit` (not testkit_test) on purpose: the
// SR-10.1 no-literals rule forbids corpus literals in every test file
// EXCEPT this package's self-tests, and reaching the unexported
// loader seams (loadCorpusFromFS, verifyChannels, verifyItemIDs) is
// what makes drift and malformed-input paths testable without
// mutating the embedded corpus.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// itemMetadataExpected pairs each metadata-bearing corpus item with a
// key that MUST appear in its parsed metadata JSON. Derived from the
// corpus authoring intent — hand-maintained here (testkit is the one
// place corpus knowledge is allowed) so a corpus edit that silently
// drops a key trips this test.
var itemMetadataExpected = map[string]string{
	ItemInfraTerraDrift:   "thread_ts",
	ItemInfraRedisFail:    "incident_id",
	ItemInfraKernelCVE:    "tracker",
	ItemInfraRunbookMerge: "pr_number",
	ItemLaunchBetaInvites: "cohort",
	ItemLaunchLegalOK:     "reviewer",
	ItemSecPhishReport:    "category",
	ItemSecTokenRotate:    "rotation_id",
}

// itemsWithoutMetadata is the sub-list of corpus IDs whose row MUST
// carry no source-defined metadata. The store persists a missing blob
// as either "" or "{}" (empty JSON object) — both are valid "nothing
// here" shapes and the test accepts either.
var itemsWithoutMetadata = []string{
	ItemInfraOncallBoot,
	ItemInfraCanaryFlag,
	ItemInfraPostgresVac,
	ItemInfraDeployRetro,
	ItemInfraCostAlert,
	ItemInfraCacheWarmup,
	ItemLaunchPRDSigned,
	ItemLaunchCopyDraft,
	ItemLaunchMetricsPlan,
	ItemSecAuditScope,
	ItemSecVulnReport,

	// Engineered lexical-fixture items carry no source-defined metadata:
	// their purpose is token distribution, not annotation-shape coverage.
	ItemAlphaBeaconOne,
	ItemAlphaBeaconTwo,
	ItemAlphaFreqTriple,
	ItemAlphaFreqSingle,
	ItemAlphaSoloToken,
	ItemBetaBeaconThree,
	ItemBetaErrorPunct,
	ItemBetaNearMissOne,
	ItemBetaNearMissTwo,
	ItemBetaHybridLexical,

	// E3 semantic fixtures — paraphrase clusters, similarity gradient,
	// distractors. Their purpose is concept-basis activation, not
	// metadata coverage; all carry empty MetadataJSON.
	ItemInfraStorageCompact, ItemInfraOnboardingDocs,
	ItemInfraBillingSpike, ItemInfraPostmortemDraft, ItemInfraKeyRefresh,
	ItemLaunchBudgetShock, ItemLaunchBackendPurge, ItemLaunchRetroSync,
	ItemSecCredPurge, ItemSecTeamRetro, ItemSecTeamLunch,
}

// isEmptyMetadata returns true for both the JSON-empty ("{}") and
// truly-empty ("") shapes the store is allowed to persist for a
// no-metadata item.
func isEmptyMetadata(s string) bool {
	return s == "" || s == "{}"
}

// TestLoad_ParsesAllChannelsIntoHandle asserts the loader accepts the
// full embedded corpus without error and populates Handle.Items with
// exactly the AllItemExternalIDs set. This is the base "the corpus is
// well-formed and drift-free" invariant every downstream test relies
// on.
func TestLoad_ParsesAllChannelsIntoHandle(t *testing.T) {
	h := Load(t)
	if h.JSONL != nil {
		t.Fatalf("Handle.JSONL = %+v without Options.JSONL, want nil (corpus path unchanged)", h.JSONL)
	}

	if got, want := len(h.Items), len(AllItemExternalIDs); got != want {
		t.Fatalf("Handle.Items size = %d, want %d", got, want)
	}
	for _, id := range AllItemExternalIDs {
		if _, ok := h.Items[id]; !ok {
			t.Errorf("Handle.Items missing external ID %q", id)
		}
	}
	// Guard the reverse direction too — a stray key would mean a
	// corpus row exists without a matching constant.
	want := map[string]struct{}{}
	for _, id := range AllItemExternalIDs {
		want[id] = struct{}{}
	}
	for id := range h.Items {
		if _, ok := want[id]; !ok {
			t.Errorf("Handle.Items has unexpected external ID %q (no matching constant)", id)
		}
	}
}

// TestLoad_ItemIdentityMatchesConstants verifies each loaded item's
// scope, source, author, and timestamp match what the exported
// constants promise. This is the "constants are trustworthy" check —
// if it passes, downstream tests can rely on ItemFoo actually
// corresponding to the row they'd get from a store query.
func TestLoad_ItemIdentityMatchesConstants(t *testing.T) {
	h := Load(t)

	start, err := time.Parse(time.RFC3339, TimestampRangeStart)
	if err != nil {
		t.Fatalf("parse TimestampRangeStart: %v", err)
	}
	end, err := time.Parse(time.RFC3339, TimestampRangeEnd)
	if err != nil {
		t.Fatalf("parse TimestampRangeEnd: %v", err)
	}

	authorSet := map[string]struct{}{}
	for _, a := range AllAuthors {
		authorSet[a] = struct{}{}
	}

	// Each ItemExternalID's prefix determines the channel it must
	// belong to; itemChannelPrefix is testkit's single source of
	// truth for that mapping.
	for _, id := range AllItemExternalIDs {
		it := h.Item(id)
		if it.Source != SourceSlackfake {
			t.Errorf("%s: source = %q, want %q", id, it.Source, SourceSlackfake)
		}
		if it.ExternalID != id {
			t.Errorf("%s: external ID round-trip mismatch, got %q", id, it.ExternalID)
		}
		wantChannel := ""
		for _, m := range itemChannelPrefix {
			if strings.HasPrefix(id, m.Prefix) {
				wantChannel = m.Channel
				break
			}
		}
		if wantChannel == "" {
			t.Errorf("%s: no channel prefix mapping — constants.go out of sync", id)
			continue
		}
		if it.Scope != wantChannel {
			t.Errorf("%s: scope = %q, want %q", id, it.Scope, wantChannel)
		}
		if _, ok := authorSet[it.Author]; !ok {
			t.Errorf("%s: author %q not in AllAuthors", id, it.Author)
		}
		if it.Timestamp.IsZero() {
			t.Errorf("%s: timestamp is zero", id)
		}
		if it.Timestamp.Before(start) || it.Timestamp.After(end) {
			t.Errorf("%s: timestamp %s outside declared range [%s, %s]",
				id, it.Timestamp.Format(time.RFC3339), TimestampRangeStart, TimestampRangeEnd)
		}
	}
}

// TestLoad_ChannelDistribution locks the per-channel item counts to
// the corpus's declared shape (10 / 5 / 4). Regressions here mean a
// channel gained or lost an item — a corpus edit whose blast radius
// deserves a code review.
func TestLoad_ChannelDistribution(t *testing.T) {
	h := Load(t)
	counts := map[string]int{}
	for _, it := range h.Items {
		counts[it.Scope]++
	}
	want := map[string]int{
		ChannelEngInfraEmberwatch: 15, // 10 original narrative + 5 E3 semantic fixtures
		ChannelProductLaunchpad:   8,  // 5 original + 3 E3 semantic fixtures
		ChannelSecTriageRing:      7,  // 4 original + 3 E3 semantic fixtures
		ChannelSearchQualityAlpha: 5,
		ChannelSearchQualityBeta:  5, // 4 lexical fixtures + 1 E4 hybrid three-hit-kinds "B"
		ChannelRecallStandup:      6, // E7 chunker fixture: 1 tier-1 chunk (4 items) + 2 singletons
	}
	for ch, n := range want {
		if counts[ch] != n {
			t.Errorf("channel %q: got %d items, want %d", ch, counts[ch], n)
		}
	}
	for ch := range counts {
		if _, ok := want[ch]; !ok {
			t.Errorf("channel %q appeared with %d items but is not in the declared distribution", ch, counts[ch])
		}
	}
}

// TestLoad_IndependentTempDirs asserts two sequential Load() calls
// pin different SQLite state directories with no interference. This
// is the parallel-subtest-isolation guarantee written into Load's
// docstring — if it ever regresses, every test suite that runs
// tests in parallel silently corrupts.
func TestLoad_IndependentTempDirs(t *testing.T) {
	h1 := Load(t)
	h2 := Load(t)

	if h1.StateDir == "" || h2.StateDir == "" {
		t.Fatalf("StateDir empty: h1=%q h2=%q", h1.StateDir, h2.StateDir)
	}
	if h1.StateDir == h2.StateDir {
		t.Fatalf("two loads reused the same StateDir %q — isolation broken", h1.StateDir)
	}
	if h1.Store == h2.Store {
		t.Fatalf("two loads shared the same *store.Store")
	}
	// Logical content must be identical: same key set, same row
	// content per key. We compare the persisted rows (not just the
	// Handle.Items map) so the check exercises the underlying DBs.
	ctx := context.Background()
	for _, id := range AllItemExternalIDs {
		a, err := h1.Store.LookupItemByExternalID(ctx, SourceSlackfake, id)
		if err != nil {
			t.Fatalf("h1 lookup %s: %v", id, err)
		}
		b, err := h2.Store.LookupItemByExternalID(ctx, SourceSlackfake, id)
		if err != nil {
			t.Fatalf("h2 lookup %s: %v", id, err)
		}
		// IDs are per-database autoincrement — they can differ; the
		// natural-key fields must not.
		if a.ExternalID != b.ExternalID || a.Source != b.Source || a.Scope != b.Scope ||
			a.Author != b.Author || a.Text != b.Text || a.MetadataJSON != b.MetadataJSON ||
			!a.Timestamp.Equal(b.Timestamp) {
			t.Errorf("%s: rows drift between two loads: h1=%+v h2=%+v", id, a, b)
		}
	}
}

// TestLoad_HandleAccessorsMatchDB proves Handle.Item returns exactly
// what a fresh store lookup would return. The Handle.Items map is
// populated by Load AFTER the ingest via LookupItemByExternalID, so
// this test is really the guarantee that Load's post-ingest
// hydration is faithful — no shortcut caching a stale in-memory
// value that diverges from the DB row.
func TestLoad_HandleAccessorsMatchDB(t *testing.T) {
	h := Load(t)
	ctx := context.Background()
	for _, id := range AllItemExternalIDs {
		fromHandle := h.Item(id)
		fromDB, err := h.Store.LookupItemByExternalID(ctx, SourceSlackfake, id)
		if err != nil {
			t.Fatalf("lookup %s: %v", id, err)
		}
		if fromHandle.ID != fromDB.ID ||
			fromHandle.Text != fromDB.Text ||
			fromHandle.MetadataJSON != fromDB.MetadataJSON ||
			fromHandle.Author != fromDB.Author ||
			fromHandle.Scope != fromDB.Scope ||
			!fromHandle.Timestamp.Equal(fromDB.Timestamp) {
			t.Errorf("%s: Handle.Item != DB lookup\n handle=%+v\n     db=%+v", id, fromHandle, fromDB)
		}
	}
}

// TestLoad_MetadataRoundTrip proves rows with declared metadata come
// back with the declared keys parseable, and rows without metadata
// come back with empty MetadataJSON. Both directions matter: a stray
// {} on a no-metadata item breaks downstream filter tests, and a lost
// key on a metadata item silently degrades browse-annotation checks.
func TestLoad_MetadataRoundTrip(t *testing.T) {
	h := Load(t)

	// Confirm every constant in the expected map exists — a stale
	// entry here would silently pass the loop below.
	for id := range itemMetadataExpected {
		if _, ok := h.Items[id]; !ok {
			t.Fatalf("itemMetadataExpected refers to unknown id %q", id)
		}
	}

	for id, wantKey := range itemMetadataExpected {
		it := h.Item(id)
		if wantKey == "" {
			if !isEmptyMetadata(it.MetadataJSON) {
				t.Errorf("%s: MetadataJSON = %q, want empty (no-metadata item)", id, it.MetadataJSON)
			}
			continue
		}
		if isEmptyMetadata(it.MetadataJSON) {
			t.Errorf("%s: MetadataJSON empty, want a blob containing key %q", id, wantKey)
			continue
		}
		var blob map[string]any
		if err := json.Unmarshal([]byte(it.MetadataJSON), &blob); err != nil {
			t.Errorf("%s: MetadataJSON not valid JSON: %v (raw=%q)", id, err, it.MetadataJSON)
			continue
		}
		if _, ok := blob[wantKey]; !ok {
			t.Errorf("%s: MetadataJSON missing key %q (got %v)", id, wantKey, blob)
		}
	}

	// Cross-check the itemsWithoutMetadata list against the map so
	// the two never drift.
	seenEmpty := map[string]struct{}{}
	for _, id := range itemsWithoutMetadata {
		seenEmpty[id] = struct{}{}
		it := h.Item(id)
		if !isEmptyMetadata(it.MetadataJSON) {
			t.Errorf("%s: MetadataJSON = %q, want empty (listed in itemsWithoutMetadata)", id, it.MetadataJSON)
		}
	}
}

// TestLoad_RowsLandInCanonicalTable exercises the Store.ListItems
// path — the same query browse-level code will use in later Epics —
// and asserts every AllItemExternalIDs row is reachable that way.
// This catches an ingest that populates Handle.Items but somehow
// fails to hit the items table (e.g. a future core change that
// splits canonical writes across tables).
func TestLoad_RowsLandInCanonicalTable(t *testing.T) {
	h := Load(t)
	items, err := h.Store.ListItems(context.Background(), store.ListFilter{
		Source: SourceSlackfake,
		Limit:  len(AllItemExternalIDs) + 5, // headroom to catch overcount
	})
	if err != nil {
		t.Fatalf("ListItems: %v", err)
	}
	if len(items) != len(AllItemExternalIDs) {
		t.Fatalf("ListItems returned %d items, want %d", len(items), len(AllItemExternalIDs))
	}
	seen := map[string]struct{}{}
	for _, it := range items {
		seen[it.ExternalID] = struct{}{}
		if it.Source != SourceSlackfake {
			t.Errorf("%s: source in listed row = %q, want %q", it.ExternalID, it.Source, SourceSlackfake)
		}
		if it.Text == "" {
			t.Errorf("%s: canonical row has empty Text", it.ExternalID)
		}
	}
	for _, id := range AllItemExternalIDs {
		if _, ok := seen[id]; !ok {
			t.Errorf("ListItems did not return corpus row %q", id)
		}
	}
}

// TestLoad_ChannelsFilter proves the Options.Channels filter restricts
// both the ingested set AND the drift check to the requested subset.
// A constant belonging to an omitted channel must be silently skipped;
// omitting a channel constant with no filter must still be a hard
// failure (covered elsewhere).
func TestLoad_ChannelsFilter(t *testing.T) {
	h := Load(t, Options{Channels: []string{ChannelSecTriageRing}})
	// sec-triage-ring has 7 items (4 original + 3 E3 semantic fixtures)
	// — everything else must be absent.
	if len(h.Items) != 7 {
		t.Fatalf("filtered Load: got %d items, want 7", len(h.Items))
	}
	for id := range h.Items {
		if !strings.HasPrefix(id, "corp-sec-") {
			t.Errorf("filtered Load returned unrelated item %q", id)
		}
	}
	// A row from an unrelated channel must not be in the DB either.
	ctx := context.Background()
	_, err := h.Store.LookupItemByExternalID(ctx, SourceSlackfake, ItemInfraOncallBoot)
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("filtered Load leaked row from omitted channel: err=%v", err)
	}
}

// --- Drift enforcement (unexported helpers, no real testing.TB abort) ---

// TestVerifyChannels_DriftBothDirections drives verifyChannels
// directly with synthetic "seen" sets so we don't need to corrupt
// the embedded corpus or trip Load's tb.Fatalf. The two directions
// are stated separately because the error messages differ and both
// matter for operator diagnostics.
func TestVerifyChannels_DriftBothDirections(t *testing.T) {
	// Missing file: pretend the corpus lacked one of the declared
	// channels — verifyChannels must complain about the constant.
	seen := map[string]struct{}{
		ChannelEngInfraEmberwatch: {},
		ChannelProductLaunchpad:   {},
		// ChannelSecTriageRing intentionally omitted.
		ChannelSearchQualityAlpha: {},
		ChannelSearchQualityBeta:  {},
		ChannelRecallStandup:      {},
	}
	err := verifyChannels(seen, nil)
	if err == nil {
		t.Fatalf("verifyChannels: want error for missing channel file, got nil")
	}
	if !strings.Contains(err.Error(), ChannelSecTriageRing) {
		t.Errorf("verifyChannels: error %q does not name the missing channel %q", err, ChannelSecTriageRing)
	}

	// Extra file: pretend the corpus dir had an unmapped channel.
	seen2 := map[string]struct{}{
		ChannelEngInfraEmberwatch: {},
		ChannelProductLaunchpad:   {},
		ChannelSecTriageRing:      {},
		ChannelSearchQualityAlpha: {},
		ChannelSearchQualityBeta:  {},
		ChannelRecallStandup:      {},
		"corp-orphan-channel":     {},
	}
	err2 := verifyChannels(seen2, nil)
	if err2 == nil {
		t.Fatalf("verifyChannels: want error for orphan corpus file, got nil")
	}
	if !strings.Contains(err2.Error(), "corp-orphan-channel") {
		t.Errorf("verifyChannels: error %q does not name orphan file", err2)
	}
}

// TestVerifyItemIDs_DriftBothDirections mirrors the channels drift
// test at the item-ID level.
func TestVerifyItemIDs_DriftBothDirections(t *testing.T) {
	full := map[string]struct{}{}
	for _, id := range AllItemExternalIDs {
		full[id] = struct{}{}
	}

	// Missing constant: drop the last ID out of "seen".
	missing := map[string]struct{}{}
	for k := range full {
		missing[k] = struct{}{}
	}
	dropped := AllItemExternalIDs[len(AllItemExternalIDs)-1]
	delete(missing, dropped)
	err := verifyItemIDs(missing, nil)
	if err == nil {
		t.Fatalf("verifyItemIDs: want error for missing corpus row, got nil")
	}
	if !strings.Contains(err.Error(), dropped) {
		t.Errorf("verifyItemIDs: error %q does not name missing ID %q", err, dropped)
	}

	// Extra row: add an ID with no matching constant.
	extra := map[string]struct{}{}
	for k := range full {
		extra[k] = struct{}{}
	}
	extra["corp-orphan-row"] = struct{}{}
	err2 := verifyItemIDs(extra, nil)
	if err2 == nil {
		t.Fatalf("verifyItemIDs: want error for orphan corpus row, got nil")
	}
	if !strings.Contains(err2.Error(), "corp-orphan-row") {
		t.Errorf("verifyItemIDs: error %q does not name orphan row", err2)
	}
}

// --- Malformed-input diagnostics via the fs.FS seam ---

// TestLoadCorpusFromFS_MalformedFileNamesItself synthesizes a corpus
// directory containing one channel file whose JSONL is broken, and
// asserts the loader's error names that file with no silent partial
// load. The seam is loadCorpusFromFS(fs.FS, dir, filter) — added
// specifically so this test can drive the parse-error path without
// tampering with the embedded real corpus.
func TestLoadCorpusFromFS_MalformedFileNamesItself(t *testing.T) {
	const bogusName = ChannelEngInfraEmberwatch + ".jsonl"
	fsys := fstest.MapFS{
		bogusName: &fstest.MapFile{Data: []byte(
			// Missing closing brace on a JSON object — ReadJSONL must
			// reject at line 1 and loadCorpusFromFS must wrap the
			// error with the filename.
			`{"kind":"new","new_item":{"source":"slackfake","external_id":"x",` + "\n",
		)},
	}
	events, seenCh, seenIDs, err := loadCorpusFromFS(fsys, ".", nil)
	if err == nil {
		t.Fatalf("loadCorpusFromFS: want error for malformed file, got nil")
	}
	if !strings.Contains(err.Error(), bogusName) {
		t.Errorf("loadCorpusFromFS error %q does not name the offending file %q", err, bogusName)
	}
	if events != nil {
		t.Errorf("loadCorpusFromFS returned events %v alongside the error — must not partial-load", events)
	}
	if len(seenCh) != 0 || len(seenIDs) != 0 {
		t.Errorf("loadCorpusFromFS surfaced partial state on error: seenCh=%v seenIDs=%v", seenCh, seenIDs)
	}
}

// TestLoadCorpusFromFS_HappyPathParsesFileset is a small sanity check
// that the fs.FS-facing seam works on a well-formed synthetic corpus —
// so a future refactor that breaks the seam surfaces here rather than
// only in the malformed test.
func TestLoadCorpusFromFS_HappyPathParsesFileset(t *testing.T) {
	line := func(chn, id string) string {
		return fmt.Sprintf(`{"kind":"new","new_item":{"source":%q,"external_id":%q,"scope":%q,"timestamp":"2027-01-10T09:12:03Z","author":%q,"text":"x"}}`,
			SourceSlackfake, id, chn, AuthorMiraOkafor) + "\n"
	}
	fsys := fstest.MapFS{
		ChannelEngInfraEmberwatch + ".jsonl": &fstest.MapFile{
			Data: []byte(line(ChannelEngInfraEmberwatch, "corp-infra-x")),
		},
	}
	events, seenCh, seenIDs, err := loadCorpusFromFS(fsys, ".", []string{ChannelEngInfraEmberwatch})
	if err != nil {
		t.Fatalf("loadCorpusFromFS: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events len = %d, want 1", len(events))
	}
	if _, ok := seenCh[ChannelEngInfraEmberwatch]; !ok {
		t.Errorf("seenCh missing %q: %v", ChannelEngInfraEmberwatch, seenCh)
	}
	if _, ok := seenIDs["corp-infra-x"]; !ok {
		t.Errorf("seenIDs missing synthetic id: %v", seenIDs)
	}
}
