package testkit

// Tests: query-file loader parse + validation (t3.o7w.co.f3.g2).
//
// Coverage in this file:
//   - Real-fixture guard: every *.jsonl under testkit/testdata/queries/
//     parses via LoadQueries with no error, and each returned entry
//     carries its File/Line/Category (the fields runner diagnostics
//     print). This is dynamic — future additions come under the guard
//     with no test edit.
//   - Round-trip on a well-formed synthetic entry that exercises every
//     documented field (text mode, k, all filter dimensions incl. Pairs,
//     ordering=exact). Valid fixtures reference testkit constants
//     (SR-10.1 permits it inside package testkit).
//   - Ordering-semantics round-trip: an ordering=set entry preserves
//     both Items (external, for diagnostics) and ItemIDs (resolved
//     internal) with the same order the file authored, and OrderingSet
//     is the surfaced constant. Same for exact.
//   - Malformed-entry rejections. For every case the failure message
//     names both the file and the offending field:
//       * unknown mode
//       * missing expected block (`ordering` empty)
//       * dangling item reference (external ID not in loaded corpus)
//       * duplicate entry names within the same file
//       * invalid filter pair key (empty)
//     Malformed fixtures are synthetic in-test JSONL fed through the
//     unexported loadQueriesFromFS(fs.FS, ...) seam so no real corpus
//     row or fixture file is mutated.
//
// The runner mechanics + acceptance layer land in a separate file
// (t3.o7w.co.f3.5k / queryrunner_test.go).

import (
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/gabemahoney/recall/internal/coretype"
)

// TestLoadQueries_AllShippedFilesParse is the dynamic-enumeration guard.
// Any *.jsonl added under testkit/testdata/queries/ is automatically
// covered — no per-fixture test edit required. Fails loudly if the
// embed root ever loses a file or a new file introduces a load-time
// violation.
func TestLoadQueries_AllShippedFilesParse(t *testing.T) {
	h := Load(t)
	entries := LoadQueries(t, h)
	if len(entries) == 0 {
		t.Fatalf("LoadQueries returned zero entries — either the embed root is empty or the walker skipped every file")
	}

	// Compare the parsed set against a filesystem-side enumeration of the
	// embedded queries dir. Any *.jsonl the walker sees on disk must be
	// represented by at least one parsed entry — otherwise the loader
	// silently dropped a file.
	seenFiles := map[string]int{}
	for _, e := range entries {
		if e.File == "" {
			t.Errorf("%s: entry has empty File field (loader failed to stamp origin)", e.Name)
		}
		if e.Line <= 0 {
			t.Errorf("%s (%s): entry has non-positive Line %d", e.Name, e.File, e.Line)
		}
		if strings.TrimSpace(e.Name) == "" {
			t.Errorf("%s:%d: entry has empty Name (validation gap)", e.File, e.Line)
		}
		seenFiles[e.File]++
	}

	var shipped []string
	err := fs.WalkDir(queriesFS, queriesDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".jsonl") {
			return nil
		}
		shipped = append(shipped, strings.TrimPrefix(p, queriesDir+"/"))
		return nil
	})
	if err != nil {
		t.Fatalf("walk queriesFS: %v", err)
	}
	if len(shipped) == 0 {
		t.Fatalf("no *.jsonl files found under %s — embed root broken", queriesDir)
	}
	for _, f := range shipped {
		if seenFiles[f] == 0 {
			t.Errorf("shipped fixture %q produced zero parsed entries", f)
		}
	}
}

// TestLoadQueries_CategoryStampedFromDir asserts every parsed entry's
// Category matches the top-level subdirectory of its File. Runner
// diagnostics depend on Category being trustworthy for grouping.
func TestLoadQueries_CategoryStampedFromDir(t *testing.T) {
	h := Load(t)
	for _, e := range LoadQueries(t, h) {
		if !strings.Contains(e.File, "/") {
			// A file directly under queriesDir has no category, which the
			// loader documents as legal — but nothing shipped today lives
			// there. Surface it so the guard becomes explicit rather than
			// silent when someone adds one.
			if e.Category != "" {
				t.Errorf("%s (%s): Category=%q but file has no subdir", e.Name, e.File, e.Category)
			}
			continue
		}
		wantCat := e.File[:strings.Index(e.File, "/")]
		if e.Category != wantCat {
			t.Errorf("%s (%s): Category=%q, want %q (first path segment)",
				e.Name, e.File, e.Category, wantCat)
		}
	}
}

// -----------------------------------------------------------------------
// Synthetic-fixture tests driven through the unexported fs.FS seam.
// The synthetic JSONL is constructed with testkit constants so the
// SR-10.1 lint has nothing to complain about (this file is inside
// package testkit anyway).
// -----------------------------------------------------------------------

// jsonlFS wraps one channel/entry file (or several) into a MapFS rooted
// at "queries/<category>/name.jsonl" — mimicking the shipped layout so
// loadQueriesFromFS follows the same walk it uses on the real embed.
func jsonlFS(relPath, body string) fs.FS {
	return fstest.MapFS{
		"queries/" + relPath: &fstest.MapFile{Data: []byte(body)},
	}
}

// loadOne is a thin helper: parse a synthetic in-test corpus of query
// entries and return either the entries or the error, so each test case
// can assert on whichever it cares about without repeating boilerplate.
func loadOne(t *testing.T, h *Handle, relPath, body string) ([]QueryEntry, error) {
	t.Helper()
	return loadQueriesFromFS(jsonlFS(relPath, body), "queries", h, "")
}

// TestLoadQueries_WellFormedRoundTrip drives a well-formed entry with
// every documented field populated through the loader and asserts each
// field round-trips into the resolved QueryEntry. This is the "the
// happy path is faithful" pin — a subsequent field addition to
// QueryEntry that forgets to populate one of these breaks here.
func TestLoadQueries_WellFormedRoundTrip(t *testing.T) {
	h := Load(t)
	// Synthetic entry references two Item constants so the resolved
	// ItemIDs match Handle.Items[...].ID exactly.
	body := fmt.Sprintf(`{
		"name":"synthetic-lex-exact",
		"mode":"lexical",
		"text":"hello world",
		"k":7,
		"filter":{
			"source":%q,
			"scope":%q,
			"author":%q,
			"after":%q,
			"before":%q,
			"pairs":[{"key":"severity","value":"sev3"}]
		},
		"expected":{"ordering":"exact","items":[%q,%q]}
	}`,
		SourceSlackfake, ChannelEngInfraEmberwatch, AuthorMiraOkafor,
		TimestampBeforeAll, TimestampAfterAll,
		ItemInfraOncallBoot, ItemInfraTerraDrift)
	// json.Decoder tolerates the whitespace; loader is line-based so
	// collapse to one line as the shipped format requires.
	body = collapseJSONL(body)

	entries, err := loadOne(t, h, "lexical/synth.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries len = %d, want 1", len(entries))
	}
	e := entries[0]
	if e.Name != "synthetic-lex-exact" {
		t.Errorf("Name = %q", e.Name)
	}
	if e.Mode != coretype.RetrievalModeLexical {
		t.Errorf("Mode = %q, want lexical", e.Mode)
	}
	if e.Text != "hello world" {
		t.Errorf("Text = %q", e.Text)
	}
	if e.K != 7 {
		t.Errorf("K = %d, want 7", e.K)
	}
	if e.File != "lexical/synth.jsonl" {
		t.Errorf("File = %q", e.File)
	}
	if e.Category != "lexical" {
		t.Errorf("Category = %q, want lexical", e.Category)
	}
	if e.Line != 1 {
		t.Errorf("Line = %d, want 1", e.Line)
	}
	if e.FilterSpec.Source != SourceSlackfake ||
		e.FilterSpec.Scope != ChannelEngInfraEmberwatch ||
		e.FilterSpec.Author != AuthorMiraOkafor {
		t.Errorf("FilterSpec dims mismatch: %+v", e.FilterSpec)
	}
	if e.FilterSpec.After.IsZero() || e.FilterSpec.Before.IsZero() {
		t.Errorf("FilterSpec After/Before not parsed: %+v", e.FilterSpec)
	}
	if len(e.FilterSpec.Pairs) != 1 ||
		e.FilterSpec.Pairs[0].Key != "severity" ||
		e.FilterSpec.Pairs[0].Value != "sev3" {
		t.Errorf("FilterSpec.Pairs = %+v", e.FilterSpec.Pairs)
	}
	if e.Expected.Ordering != OrderingExact {
		t.Errorf("Expected.Ordering = %q", e.Expected.Ordering)
	}
	if len(e.Expected.Items) != 2 ||
		e.Expected.Items[0] != ItemInfraOncallBoot ||
		e.Expected.Items[1] != ItemInfraTerraDrift {
		t.Errorf("Expected.Items = %v", e.Expected.Items)
	}
	if len(e.Expected.ItemIDs) != 2 {
		t.Fatalf("Expected.ItemIDs len = %d", len(e.Expected.ItemIDs))
	}
	if e.Expected.ItemIDs[0] != h.Item(ItemInfraOncallBoot).ID {
		t.Errorf("ItemIDs[0] = %d, want %d",
			e.Expected.ItemIDs[0], h.Item(ItemInfraOncallBoot).ID)
	}
	if e.Expected.ItemIDs[1] != h.Item(ItemInfraTerraDrift).ID {
		t.Errorf("ItemIDs[1] = %d, want %d",
			e.Expected.ItemIDs[1], h.Item(ItemInfraTerraDrift).ID)
	}
}

// TestLoadQueries_OrderingRoundTrip round-trips both non-empty ordering
// modes side-by-side. The two entries live in the same synthetic file
// to also lock the "many entries per file" behavior.
func TestLoadQueries_OrderingRoundTrip(t *testing.T) {
	h := Load(t)
	body := strings.Join([]string{
		fmt.Sprintf(`{"name":"exact-entry","mode":"lexical","text":"x","expected":{"ordering":"exact","items":[%q,%q]}}`,
			ItemInfraOncallBoot, ItemInfraTerraDrift),
		fmt.Sprintf(`{"name":"set-entry","mode":"lexical","text":"x","expected":{"ordering":"set","items":[%q,%q]}}`,
			ItemInfraTerraDrift, ItemInfraOncallBoot),
	}, "\n")

	entries, err := loadOne(t, h, "lexical/ord.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("entries len = %d, want 2", len(entries))
	}
	if entries[0].Expected.Ordering != OrderingExact {
		t.Errorf("first Ordering = %q", entries[0].Expected.Ordering)
	}
	if entries[1].Expected.Ordering != OrderingSet {
		t.Errorf("second Ordering = %q", entries[1].Expected.Ordering)
	}
	// Order-preservation: Items[] must survive verbatim into ItemIDs[]
	// so the runner's exact-order compare uses the file-authored order,
	// not a map-iteration order.
	if entries[0].Expected.Items[0] != ItemInfraOncallBoot ||
		entries[0].Expected.Items[1] != ItemInfraTerraDrift {
		t.Errorf("exact Items order not preserved: %v", entries[0].Expected.Items)
	}
	if entries[1].Expected.Items[0] != ItemInfraTerraDrift ||
		entries[1].Expected.Items[1] != ItemInfraOncallBoot {
		t.Errorf("set Items order not preserved: %v", entries[1].Expected.Items)
	}
}

// TestLoadQueries_EmptyOrderingRoundTrip locks the OrderingEmpty
// contract: items must be empty on load, and an "empty" entry parses
// without needing a text field for text-carrying modes only when the
// mode also requires text. For a lexical negative-token case (the
// pattern shipped as the token-absent entry), text is present.
func TestLoadQueries_EmptyOrderingRoundTrip(t *testing.T) {
	h := Load(t)
	body := `{"name":"empty-entry","mode":"lexical","text":"nonexistent-token","expected":{"ordering":"empty","items":[]}}`
	entries, err := loadOne(t, h, "lexical/empty.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries len = %d", len(entries))
	}
	if entries[0].Expected.Ordering != OrderingEmpty {
		t.Errorf("Ordering = %q, want empty", entries[0].Expected.Ordering)
	}
	if len(entries[0].Expected.Items) != 0 || len(entries[0].Expected.ItemIDs) != 0 {
		t.Errorf("empty entry carries items: Items=%v ItemIDs=%v",
			entries[0].Expected.Items, entries[0].Expected.ItemIDs)
	}
}

// -----------------------------------------------------------------------
// Malformed-input rejections. Each case asserts the error string names
// BOTH the file path and the specific field/name the operator needs to
// see. If any assertion fails, the loader's diagnostics have regressed
// and a corpus authoring mistake would surface as a mystery.
// -----------------------------------------------------------------------

type badCase struct {
	name        string
	relPath     string
	body        string
	wantSubs    []string // every substring must appear in err.Error()
	wantFileTag bool     // if true, relPath must appear in err.Error()
}

func TestLoadQueries_MalformedRejections(t *testing.T) {
	h := Load(t)

	cases := []badCase{
		{
			name:    "unknown mode",
			relPath: "lexical/bad-mode.jsonl",
			body: fmt.Sprintf(
				`{"name":"unknown-mode","mode":"telepathic","text":"x","expected":{"ordering":"set","items":[%q]}}`,
				ItemInfraOncallBoot),
			wantSubs:    []string{"unknown-mode", "mode", "telepathic"},
			wantFileTag: true,
		},
		{
			name:    "missing expected ordering",
			relPath: "lexical/bad-expected.jsonl",
			body: fmt.Sprintf(
				`{"name":"no-expected","mode":"lexical","text":"x","expected":{"items":[%q]}}`,
				ItemInfraOncallBoot),
			// resolveExpected reports "expected.ordering: unknown \"\"" —
			// the operator sees both the field and the entry name.
			wantSubs:    []string{"no-expected", "ordering"},
			wantFileTag: true,
		},
		{
			name:    "dangling item reference",
			relPath: "lexical/bad-dangling.jsonl",
			body:    `{"name":"dangling-ref","mode":"lexical","text":"x","expected":{"ordering":"set","items":["corp-does-not-exist"]}}`,
			// The dangling-ID literal is synthetic, not a real corpus ID,
			// so SR-10.1 does not fire.
			wantSubs:    []string{"dangling-ref", "expected.items", "corp-does-not-exist"},
			wantFileTag: true,
		},
		{
			name:    "duplicate entry names",
			relPath: "lexical/bad-dup.jsonl",
			body: fmt.Sprintf("%s\n%s",
				fmt.Sprintf(`{"name":"same-name","mode":"lexical","text":"x","expected":{"ordering":"set","items":[%q]}}`,
					ItemInfraOncallBoot),
				fmt.Sprintf(`{"name":"same-name","mode":"lexical","text":"y","expected":{"ordering":"set","items":[%q]}}`,
					ItemInfraTerraDrift),
			),
			// Duplicate diagnostic should point at BOTH the duplicate
			// name and the first-seen line so the operator can find the
			// original.
			wantSubs:    []string{"same-name", "duplicate", "line 1"},
			wantFileTag: true,
		},
		{
			name:    "empty filter pair key",
			relPath: "lexical/bad-pair.jsonl",
			body: fmt.Sprintf(
				`{"name":"empty-key","mode":"lexical","text":"x","filter":{"pairs":[{"key":"","value":"v"}]},"expected":{"ordering":"set","items":[%q]}}`,
				ItemInfraOncallBoot),
			wantSubs:    []string{"empty-key", "filter", "pairs", "key"},
			wantFileTag: true,
		},
		{
			name:    "empty ordering with items populated",
			relPath: "lexical/bad-empty-with-items.jsonl",
			body: fmt.Sprintf(
				`{"name":"empty-but-items","mode":"lexical","text":"x","expected":{"ordering":"empty","items":[%q]}}`,
				ItemInfraOncallBoot),
			// Locks the loader's "ordering=empty forbids items" guard so
			// a stray ID next to ordering=empty can never silently pass.
			wantSubs:    []string{"empty-but-items", "expected.items"},
			wantFileTag: true,
		},
		{
			name:    "browse mode with text",
			relPath: "browse/bad-with-text.jsonl",
			body: fmt.Sprintf(
				`{"name":"browse-with-text","mode":"browse","text":"nope","expected":{"ordering":"set","items":[%q]}}`,
				ItemInfraOncallBoot),
			// Guards the "browse omits text" invariant the loader promises.
			wantSubs:    []string{"browse-with-text", "text", "browse"},
			wantFileTag: true,
		},
		{
			name:    "lexical mode without text",
			relPath: "lexical/bad-missing-text.jsonl",
			body: fmt.Sprintf(
				`{"name":"lex-no-text","mode":"lexical","expected":{"ordering":"set","items":[%q]}}`,
				ItemInfraOncallBoot),
			wantSubs:    []string{"lex-no-text", "text"},
			wantFileTag: true,
		},
		{
			// E3 tier-portability rule: a semantic entry with
			// ordering=exact must be rejected unless the fake_tier_only
			// marker is set. The error message must name the rule so an
			// operator can find the rationale without archaeology.
			name:    "semantic exact ordering without fake-tier opt-in",
			relPath: "semantic/bad-strict-order.jsonl",
			body: fmt.Sprintf(
				`{"name":"sem-exact","mode":"semantic","text":%q,"expected":{"ordering":"exact","items":[%q,%q]}}`,
				ConceptQueryCostSurprise, ItemInfraCostAlert, ItemInfraBillingSpike),
			wantSubs:    []string{"sem-exact", "tier-portability", "fake_tier_only"},
			wantFileTag: true,
		},
		{
			// Default-mode variant of the same rule: mode omitted +
			// text resolves to semantic, so ordering=exact must be
			// rejected on the same terms.
			name:    "default-mode exact ordering without fake-tier opt-in",
			relPath: "semantic/bad-default-strict-order.jsonl",
			body: fmt.Sprintf(
				`{"name":"def-exact","text":%q,"expected":{"ordering":"exact","items":[%q,%q]}}`,
				ConceptQueryDbCleanup, ItemInfraPostgresVac, ItemInfraStorageCompact),
			wantSubs:    []string{"def-exact", "tier-portability"},
			wantFileTag: true,
		},
		// E6 half_life_days surface-parity rejections (SR-10.4 rejection
		// entry / t3.o7w.8b.og.ep). The testkit loader mirrors the CLI
		// guard in cmd/recall/query.go so a mis-authored entry file
		// cannot slip an invalid decay parameter through to the runner.
		// Zero on-disk is rejected as a mis-authored disabled sentinel
		// — the "half-life absent" case is expressed by omitting the
		// field entirely (rawEntry.HalfLifeDays is a *float64, so nil
		// means omitted; an explicit `"half_life_days":0` is a real
		// field carrying zero and is treated as a validation failure).
		{
			name:    "half_life_days = 0 (explicit disabled sentinel on-disk)",
			relPath: "recency/bad-hl-zero.jsonl",
			body: fmt.Sprintf(
				`{"name":"hl-zero","mode":"lexical","text":"x","half_life_days":0,"expected":{"ordering":"set","items":[%q]}}`,
				ItemInfraOncallBoot),
			wantSubs:    []string{"hl-zero", "half_life_days", "> 0"},
			wantFileTag: true,
		},
		{
			name:    "half_life_days negative",
			relPath: "recency/bad-hl-neg.jsonl",
			body: fmt.Sprintf(
				`{"name":"hl-neg","mode":"lexical","text":"x","half_life_days":-2.5,"expected":{"ordering":"set","items":[%q]}}`,
				ItemInfraOncallBoot),
			wantSubs:    []string{"hl-neg", "half_life_days", "> 0"},
			wantFileTag: true,
		},
		{
			name:    "recency_delta without half_life_days",
			relPath: "recency/bad-delta-missing-hl.jsonl",
			body: fmt.Sprintf(
				`{"name":"delta-nohl","mode":"lexical","text":"x","expected":{"ordering":"recency_delta","items":[%q]}}`,
				ItemInfraOncallBoot),
			// The ordering-requires-hl guard names the ordering AND the
			// field so the operator knows both which entry to fix and
			// which field is missing.
			wantSubs:    []string{"delta-nohl", "half_life_days", "recency_delta"},
			wantFileTag: true,
		},
		{
			name:    "recency_noop with expected.items populated",
			relPath: "recency/bad-noop-with-items.jsonl",
			body: fmt.Sprintf(
				`{"name":"noop-with-items","mode":"browse","half_life_days":1,"expected":{"ordering":"recency_noop","items":[%q]}}`,
				ItemInfraOncallBoot),
			wantSubs:    []string{"noop-with-items", "expected.items", "recency_noop"},
			wantFileTag: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadOne(t, h, tc.relPath, tc.body)
			if err == nil {
				t.Fatalf("want load error, got nil")
			}
			msg := err.Error()
			if tc.wantFileTag && !strings.Contains(msg, tc.relPath) {
				t.Errorf("error %q does not name file %q", msg, tc.relPath)
			}
			for _, sub := range tc.wantSubs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error %q missing required substring %q", msg, sub)
				}
			}
		})
	}
}

// TestLoadQueries_UnknownJSONField locks the DisallowUnknownFields
// promise the loader docstring makes — a typo in an entry file surfaces
// at load with a clear message rather than as a silent no-op.
func TestLoadQueries_UnknownJSONField(t *testing.T) {
	h := Load(t)
	// "modes" instead of "mode": a real authoring typo whose failure
	// mode without DisallowUnknownFields would be a mysteriously-passing
	// browse entry.
	body := `{"name":"typo","modes":"lexical","text":"x","expected":{"ordering":"empty","items":[]}}`
	_, err := loadOne(t, h, "lexical/typo.jsonl", body)
	if err == nil {
		t.Fatalf("want load error, got nil")
	}
	if !strings.Contains(err.Error(), "typo") &&
		!strings.Contains(err.Error(), "unknown field") {
		t.Errorf("error %q does not describe an unknown-field parse failure", err)
	}
	if !strings.Contains(err.Error(), "lexical/typo.jsonl") {
		t.Errorf("error %q does not name file", err)
	}
}

// TestLoadQueries_CommentsAndBlanksSkipped proves the leading '#' + blank
// line handling documented in queries.go — otherwise fixture authoring
// notes would trip the parser.
func TestLoadQueries_CommentsAndBlanksSkipped(t *testing.T) {
	h := Load(t)
	body := "\n" +
		"# a comment\n" +
		"\n" +
		fmt.Sprintf(`{"name":"live","mode":"lexical","text":"x","expected":{"ordering":"set","items":[%q]}}`, ItemInfraOncallBoot) + "\n" +
		"# trailing note\n"
	entries, err := loadOne(t, h, "lexical/comm.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries len = %d, want 1", len(entries))
	}
	// Line is 1-based within the file including comment/blank lines —
	// so the live entry is on line 4.
	if entries[0].Line != 4 {
		t.Errorf("Line = %d, want 4 (comment/blank offsets)", entries[0].Line)
	}
}

// TestLoadQueriesInCategory_FiltersToOneSubdir asserts that requesting a
// category returns entries only from that top-level subdirectory and
// that an unknown category yields an empty result rather than fataling
// on nothing to load (the current shipped fixture set has both browse
// and lexical dirs; an empty category is not an error surface — see
// loader docstring).
func TestLoadQueriesInCategory_FiltersToOneSubdir(t *testing.T) {
	h := Load(t)
	all := LoadQueries(t, h)
	if len(all) == 0 {
		t.Fatalf("no shipped entries")
	}

	// Pick a category actually present so the assertion is not vacuous.
	pickCat := ""
	for _, e := range all {
		if e.Category != "" {
			pickCat = e.Category
			break
		}
	}
	if pickCat == "" {
		t.Skip("no shipped entry has a category — nothing meaningful to scope")
	}

	scoped := LoadQueriesInCategory(t, h, pickCat)
	if len(scoped) == 0 {
		t.Fatalf("LoadQueriesInCategory(%q) returned zero entries", pickCat)
	}
	for _, e := range scoped {
		if e.Category != pickCat {
			t.Errorf("entry %s: Category=%q, want %q", e.Name, e.Category, pickCat)
		}
	}
}

// TestLoadQueries_SemanticFakeTierOnlyOptIn asserts the escape hatch:
// a semantic entry that opts in via fake_tier_only=true is allowed to
// pin ordering=exact. Locks the loader-side acceptance of the marker
// field alongside the rejection paths above.
func TestLoadQueries_SemanticFakeTierOnlyOptIn(t *testing.T) {
	h := Load(t)
	body := fmt.Sprintf(
		`{"name":"sem-exact-opt-in","mode":"semantic","text":%q,"fake_tier_only":true,"expected":{"ordering":"exact","items":[%q,%q]}}`,
		ConceptQueryCostSurprise, ItemInfraCostAlert, ItemInfraBillingSpike)
	entries, err := loadOne(t, h, "semantic/opt-in.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries len = %d, want 1", len(entries))
	}
	if !entries[0].FakeTierOnly {
		t.Errorf("FakeTierOnly not surfaced on QueryEntry")
	}
	if entries[0].Expected.Ordering != OrderingExact {
		t.Errorf("Ordering = %q, want exact", entries[0].Expected.Ordering)
	}
}

// TestLoadQueries_DefaultModeParsesAsUnspecified asserts the E3
// sentinel-removal behavior at the loader boundary: mode omitted +
// text present parses into RetrievalModeUnspecified (empty string),
// leaving mode-resolution to core.Query.resolveMode.
func TestLoadQueries_DefaultModeParsesAsUnspecified(t *testing.T) {
	h := Load(t)
	body := fmt.Sprintf(
		`{"name":"def-mode","text":%q,"expected":{"ordering":"set","items":[%q]}}`,
		ConceptQueryCostSurprise, ItemInfraCostAlert)
	entries, err := loadOne(t, h, "semantic/def.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries len = %d, want 1", len(entries))
	}
	if entries[0].Mode != coretype.RetrievalModeUnspecified {
		t.Errorf("Mode = %q, want RetrievalModeUnspecified (empty)", entries[0].Mode)
	}
}

// -----------------------------------------------------------------------
// E9 setup_annotations loader coverage.
//
// The loader validates each raw step (empty item, dangling item ref,
// empty tag, empty key, zero-payload step) and resolves the (source,
// external-id) reference against the corpus Handle at load time. The
// tests below drive synthetic well-formed AND malformed setup blocks
// through the fs.FS seam so no shipped fixture is mutated. They also
// pin the backward-compat invariant: every pre-E9 entry (browse,
// lexical, semantic) still loads unmodified — i.e. the setup field is
// truly optional, and its absence is not silently defaulted to
// anything user-visible.
// -----------------------------------------------------------------------

// TestLoadQueries_SetupAnnotationsRoundTrip pins the well-formed shape:
// a browse entry with two setup steps (one tag-only, one entries-only)
// parses into SetupAnnotation values with resolved ItemID and the
// payload preserved verbatim.
func TestLoadQueries_SetupAnnotationsRoundTrip(t *testing.T) {
	h := Load(t)
	body := fmt.Sprintf(
		`{"name":"setup-round-trip","mode":"browse","k":5,`+
			`"setup_annotations":[`+
			`{"item":%q,"tags":[%q]},`+
			`{"item":%q,"entries":[{"key":%q,"value":""}]}`+
			`],`+
			`"filter":{"pairs":[{"key":%q,"value":""}]},`+
			`"expected":{"ordering":"set","items":[%q]}}`,
		ItemInfraCanaryFlag, AnnotationTagPositive,
		ItemInfraDeployRetro, AnnotationEmptyMarkerKey,
		AnnotationTagPositive, ItemInfraCanaryFlag)
	entries, err := loadOne(t, h, "annotation/round.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries len = %d, want 1", len(entries))
	}
	e := entries[0]
	if len(e.SetupAnnotations) != 2 {
		t.Fatalf("SetupAnnotations len = %d, want 2", len(e.SetupAnnotations))
	}
	s0 := e.SetupAnnotations[0]
	if s0.Item != ItemInfraCanaryFlag {
		t.Errorf("SetupAnnotations[0].Item = %q, want %q", s0.Item, ItemInfraCanaryFlag)
	}
	if s0.ItemID != h.Item(ItemInfraCanaryFlag).ID {
		t.Errorf("SetupAnnotations[0].ItemID = %d, want %d (loader must resolve external → internal)",
			s0.ItemID, h.Item(ItemInfraCanaryFlag).ID)
	}
	if len(s0.Tags) != 1 || s0.Tags[0] != AnnotationTagPositive {
		t.Errorf("SetupAnnotations[0].Tags = %v", s0.Tags)
	}
	if len(s0.Entries) != 0 {
		t.Errorf("SetupAnnotations[0].Entries len = %d, want 0", len(s0.Entries))
	}
	s1 := e.SetupAnnotations[1]
	if s1.Item != ItemInfraDeployRetro {
		t.Errorf("SetupAnnotations[1].Item = %q, want %q", s1.Item, ItemInfraDeployRetro)
	}
	if s1.ItemID != h.Item(ItemInfraDeployRetro).ID {
		t.Errorf("SetupAnnotations[1].ItemID = %d, want %d",
			s1.ItemID, h.Item(ItemInfraDeployRetro).ID)
	}
	if len(s1.Entries) != 1 ||
		s1.Entries[0].Key != AnnotationEmptyMarkerKey ||
		s1.Entries[0].Value != "" {
		t.Errorf("SetupAnnotations[1].Entries = %+v", s1.Entries)
	}
}

// TestLoadQueries_SetupAnnotationsMalformed enumerates the malformed
// setup-block shapes the loader must reject at load time with a
// diagnostic naming the file + offending field. The name-and-field
// contract is exercised the same way the pre-E9 malformed cases are.
func TestLoadQueries_SetupAnnotationsMalformed(t *testing.T) {
	h := Load(t)
	cases := []badCase{
		{
			name:    "dangling item reference in setup",
			relPath: "annotation/bad-setup-dangling.jsonl",
			body: fmt.Sprintf(
				`{"name":"setup-dangling","mode":"browse","k":5,`+
					`"setup_annotations":[{"item":"corp-does-not-exist","tags":[%q]}],`+
					`"filter":{"pairs":[{"key":%q,"value":""}]},`+
					`"expected":{"ordering":"empty","items":[]}}`,
				AnnotationTagPositive, AnnotationTagPositive),
			wantSubs:    []string{"setup-dangling", "setup_annotations", "item", "corp-does-not-exist"},
			wantFileTag: true,
		},
		{
			name:    "empty item field in setup",
			relPath: "annotation/bad-setup-empty-item.jsonl",
			body: fmt.Sprintf(
				`{"name":"setup-empty-item","mode":"browse","k":5,`+
					`"setup_annotations":[{"item":"","tags":[%q]}],`+
					`"filter":{"pairs":[{"key":%q,"value":""}]},`+
					`"expected":{"ordering":"empty","items":[]}}`,
				AnnotationTagPositive, AnnotationTagPositive),
			wantSubs:    []string{"setup-empty-item", "setup_annotations", "item"},
			wantFileTag: true,
		},
		{
			name:    "empty tag in setup",
			relPath: "annotation/bad-setup-empty-tag.jsonl",
			body: fmt.Sprintf(
				`{"name":"setup-empty-tag","mode":"browse","k":5,`+
					`"setup_annotations":[{"item":%q,"tags":[""]}],`+
					`"filter":{"pairs":[{"key":%q,"value":""}]},`+
					`"expected":{"ordering":"empty","items":[]}}`,
				ItemInfraCanaryFlag, AnnotationTagPositive),
			wantSubs:    []string{"setup-empty-tag", "setup_annotations", "tags"},
			wantFileTag: true,
		},
		{
			name:    "empty key in setup entries",
			relPath: "annotation/bad-setup-empty-key.jsonl",
			body: fmt.Sprintf(
				`{"name":"setup-empty-key","mode":"browse","k":5,`+
					`"setup_annotations":[{"item":%q,"entries":[{"key":"","value":"v"}]}],`+
					`"filter":{"pairs":[{"key":%q,"value":""}]},`+
					`"expected":{"ordering":"empty","items":[]}}`,
				ItemInfraCanaryFlag, AnnotationTagPositive),
			wantSubs:    []string{"setup-empty-key", "setup_annotations", "entries", "key"},
			wantFileTag: true,
		},
		{
			name:    "zero-payload setup step",
			relPath: "annotation/bad-setup-zero-payload.jsonl",
			body: fmt.Sprintf(
				`{"name":"setup-zero-payload","mode":"browse","k":5,`+
					`"setup_annotations":[{"item":%q}],`+
					`"filter":{"pairs":[{"key":%q,"value":""}]},`+
					`"expected":{"ordering":"empty","items":[]}}`,
				ItemInfraCanaryFlag, AnnotationTagPositive),
			wantSubs:    []string{"setup-zero-payload", "setup_annotations"},
			wantFileTag: true,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadOne(t, h, tc.relPath, tc.body)
			if err == nil {
				t.Fatalf("want load error, got nil")
			}
			msg := err.Error()
			if tc.wantFileTag && !strings.Contains(msg, tc.relPath) {
				t.Errorf("error %q does not name file %q", msg, tc.relPath)
			}
			for _, sub := range tc.wantSubs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error %q missing required substring %q", msg, sub)
				}
			}
		})
	}
}

// TestLoadQueries_PreE9EntriesUnaffectedByOptionalSetup is the
// backward-compat pin: every entry shipped under the browse / lexical /
// semantic categories (all pre-E9) loads with SetupAnnotations left
// nil. If a future loader change silently defaults setup_annotations to
// a non-nil slice, this test flips red — otherwise the runner would
// start applying phantom setup steps to entries that never asked for
// any.
func TestLoadQueries_PreE9EntriesUnaffectedByOptionalSetup(t *testing.T) {
	h := Load(t)
	all := LoadQueries(t, h)
	if len(all) == 0 {
		t.Fatalf("no shipped entries")
	}
	preE9 := map[string]struct{}{
		"browse":   {},
		"lexical":  {},
		"semantic": {},
	}
	checked := 0
	for _, e := range all {
		if _, ok := preE9[e.Category]; !ok {
			continue
		}
		checked++
		if e.SetupAnnotations != nil {
			t.Errorf("%s (%s:%d) category=%q: SetupAnnotations must be nil for pre-E9 entries, got %+v",
				e.Name, e.File, e.Line, e.Category, e.SetupAnnotations)
		}
	}
	if checked == 0 {
		t.Fatalf("no pre-E9 (browse/lexical/semantic) entries checked — category drift?")
	}
}

// TestLoadQueries_SemanticSetIsDefaultAccepted proves the non-opt-in
// happy path — a semantic entry with ordering=set is accepted without
// any marker. Guards against a regression where the tier-portability
// gate over-tightens and rejects the tier-portable posture too.
func TestLoadQueries_SemanticSetIsDefaultAccepted(t *testing.T) {
	h := Load(t)
	body := fmt.Sprintf(
		`{"name":"sem-set-ok","mode":"semantic","text":%q,"expected":{"ordering":"set","items":[%q,%q]}}`,
		ConceptQueryCostSurprise, ItemInfraCostAlert, ItemInfraBillingSpike)
	entries, err := loadOne(t, h, "semantic/set-ok.jsonl", body)
	if err != nil {
		t.Fatalf("loadQueriesFromFS: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries len = %d, want 1", len(entries))
	}
	if entries[0].Expected.Ordering != OrderingSet || entries[0].FakeTierOnly {
		t.Errorf("expected ordering=set / FakeTierOnly=false, got %q / %v",
			entries[0].Expected.Ordering, entries[0].FakeTierOnly)
	}
}

// collapseJSONL flattens multi-line pretty-printed JSON into the single
// line the loader's per-line scanner expects. It strips newlines and
// their immediately-surrounding indentation whitespace only —
// intra-string spaces (e.g. inside a "text" value) are preserved.
func collapseJSONL(s string) string {
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		lines[i] = strings.TrimSpace(line)
	}
	return strings.Join(lines, "")
}
