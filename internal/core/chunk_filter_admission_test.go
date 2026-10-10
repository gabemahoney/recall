package core_test

// Regression coverage for b.x4h: the two DIRECT chunk retrieval legs in
// query_chunk.go, the chunk FTS leg (appendChunkLexicalHits) and the
// chunk KNN leg (appendChunkSemanticHits), must apply the SR-5.2
// admission rule (chunkify.go "# Admission (SR-5.2)") for every active
// filter dimension, not only the chunk-level source/scope/time-span SQL
// pre-filter:
//
//   - a chunk envelope is emitted iff >= 1 constituent passes ALL active
//     filters (--author, --poster, every --filter pair, --after/--before)
//     on that SAME constituent;
//   - MatchedConstituents is exactly the passing constituents in
//     constituent order (on the FTS leg, further narrowed to the
//     token-matching ones);
//   - non-passing constituents stay in Constituents as context;
//   - a chunk with zero passing constituents is suppressed.
//
// Two further tests, on their own fixture of whole chunks (seedFF), pin
// the legs' depth:
//
//   - TestChunkFilterFirst_KIsTakenOverAdmissibleChunks: with --author,
//     --poster or a --filter pair active, k is taken over the admissible
//     chunks, not
//     spent on higher-ranked chunks admission then rejects, and the chunk
//     FTS leg's window walk carries admitted hits and remaining slots
//     across windows.
//   - TestChunkFTSLeg_DuplicateHitSpendsASlot: a chunk FTS hit already
//     folded in from an item hit still spends one of the k slots.
//
// Everything is driven through core.Query against bare t.TempDir()
// stores of hand-written chunks. The admission matrix uses one chunk
// {A, B, C} plus two singletons. No fixture uses the testkit corpus.
//
// # The poster dimension (SR-9.1)
//
// Every item's author is a poster ID, and each store also holds poster
// records written through the store API (accrued names only), so a
// --poster value resolves to a poster set: by poster ID, by a name one
// poster holds, or by a name several posters share. Admission applies
// the resolved set per constituent like --author: a poster filter
// evaluated per chunk would admit every constituent of a chunk that holds
// any selected poster, and would admit a chunk whose selected poster and
// other passing filter sit on different constituents.
// The file deliberately does not cover the item->chunk fold path
// (the chunkify fold, foldItemHits) on its own; the acceptance suite
// (queries_chunking_behavioral_test.go) owns that.
//
// # Isolating each leg
//
//   - Items carry NO embeddings; only the chunk has a vector. So in
//     semantic mode a chunk envelope can only come from the chunk KNN
//     leg.
//   - Query "site movies": lexical mode ANDs tokens on items (no single
//     item has both) but ORs them on chunks, so in lexical mode a chunk
//     envelope can only come from the chunk FTS leg.
//   - Hybrid "site movies": hybrid's item lexical leg is OR, so a
//     token-matching constituent (A, B) that passes the filter folds in
//     through the chunkify fold. The direct legs decide every row where
//     no token-matching constituent passes: the chunk FTS leg must
//     suppress the chunk, then the chunk KNN leg must admit exactly the
//     passing non-token-matching constituent (C) or nothing.
//   - Hybrid "zebra" matches no FTS row at all, so the chunk KNN leg is
//     the only producer in hybrid mode. Its expectation equals the
//     semantic column.
//   - Neither singleton carries a query token and no item has a vector,
//     so no row returns a singleton envelope; every row asserts that.
//
// # Anchors
//
// The semantic item leg embeds the query only when >= 1 item passes the
// filter. With none, the chunk KNN leg never runs and a row could not
// tell a leaking leg from a correct one. Singletons D and E sit outside
// the chunk so every row expecting suppression still admits some item,
// forcing the KNN leg to run. Every semantic and hybrid row asserts this
// through an EmbedOne counter (at least one call). The After > Before row
// is exempt: every mode short-circuits it before any leg runs.
//
// Every row runs twice: pairs attached as annotations (the store's
// AttachAnnotations write path, which the direct legs must hydrate) and
// as ingest metadata (Item.MetadataJSON).

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	modelIDCA = "chunk-admission-test-model-v1"
	sourceCA  = "slackfake"
	scopeCA   = "chunk-admission-scope"

	pairsAsAnnotationsCA = "pairs-as-annotations"
	pairsAsMetadataCA    = "pairs-as-metadata"
)

// t0CA is constituent A's timestamp. Offsets below are chosen so that
// singleton D falls inside the chunk span between A and B (the anchor
// for the "window holds no constituent" row).
var t0CA = time.Date(2027, 6, 1, 9, 0, 0, 0, time.UTC)

// itemSpecCA describes one fixture item. Name is a single letter so
// expectations read as constituent-ordered strings ("AB", "C", "").
type itemSpecCA struct {
	name    string
	author  string
	offset  time.Duration
	text    string
	pairs   []store.AnnotationEntry
	inChunk bool
}

// Fixture authors are poster IDs, so --author and --poster select the
// same items. Each is named for the constituent it posts: poster A
// posts A and E, posters B, C and D post B, C and D.
const (
	posterACA = "work:U0CAADMA"
	posterBCA = "work:U0CAADMB"
	posterCCA = "work:U0CAADMC"
	posterDCA = "work:U0CAADMD"
)

// Accrued poster names. A name in several posters' lists is shared: a
// --poster value equal to it selects every one of them.
const (
	nameAOnlyCA    = "Osprey CA"
	nameBOnlyCA    = "Heron CA"
	nameDOnlyCA    = "Plover CA"
	nameABSharedCA = "Gull CA"
	nameACSharedCA = "Tern CA"
)

// posterNamesCA lists each poster's accrued names. Poster C is selected
// by poster ID in the matrix; its one name exists so the A+C shared-name row
// resolves to two posters.
var posterNamesCA = []struct {
	id    string
	names []string
}{
	{posterACA, []string{nameAOnlyCA, nameABSharedCA, nameACSharedCA}},
	{posterBCA, []string{nameBOnlyCA, nameABSharedCA}},
	{posterCCA, []string{nameACSharedCA}},
	{posterDCA, []string{nameDOnlyCA}},
}

// fixtureCA is the chunk {A, B, C} (A and B carry the query tokens "site"
// and "movies"; C carries neither) plus anchors D and E.
var fixtureCA = []itemSpecCA{
	{name: "A", author: posterACA, offset: 0, text: "site deadline friday", inChunk: true},
	{name: "B", author: posterBCA, offset: 3 * time.Minute, text: "movies to watch",
		pairs: []store.AnnotationEntry{{Key: "urgent", Value: "high"}}, inChunk: true},
	{name: "C", author: posterCCA, offset: 6 * time.Minute, text: "lunch order at noon",
		pairs: []store.AnnotationEntry{{Key: "team", Value: "ops"}}, inChunk: true},
	{name: "D", author: posterDCA, offset: 90 * time.Second, text: "printer jammed again"},
	{name: "E", author: posterACA, offset: 10 * time.Minute, text: "budget review notes",
		pairs: []store.AnnotationEntry{{Key: "urgent", Value: "low"}, {Key: "team", Value: "ops"}}},
}

// strPtrCA returns a pointer to a copy of v (FilterSpec.Poster).
func strPtrCA(v string) *string { return &v }

// unitEmbedderCA returns the same unit vector for every text. The chunk
// is written with that vector, so the chunk KNN leg always ranks it; the
// test is about admission, not similarity.
type unitEmbedderCA struct{}

func unitVecCA() []float32 {
	v := make([]float32, store.EmbeddingDim)
	v[0] = 1
	return v
}

func (unitEmbedderCA) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = unitVecCA()
	}
	return out, nil
}

func (unitEmbedderCA) EmbedOne(context.Context, string) ([]float32, error) {
	return unitVecCA(), nil
}

func (unitEmbedderCA) Probe(context.Context) (core.ProbeResult, error) {
	return core.ProbeResult{ModelID: modelIDCA, Dim: store.EmbeddingDim}, nil
}

// countingEmbedderCA is unitEmbedderCA with an EmbedOne call counter, so
// a row can prove its anchor made the item semantic leg embed the query,
// which is what lets the chunk KNN leg run.
type countingEmbedderCA struct {
	unitEmbedderCA
	embedOnes int
}

func (c *countingEmbedderCA) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	c.embedOnes++
	return c.unitEmbedderCA.EmbedOne(ctx, text)
}

// seedCA opens a fresh store and writes fixtureCA, attaching each item's
// pairs on the requested side, plus the poster records of posterNamesCA.
// Returns the store and an item-ID -> letter map for readable assertions.
func seedCA(t *testing.T, pairSide string) (*store.Store, map[int64]string) {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetActiveModelID(ctx, modelIDCA); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

	names := make(map[int64]string, len(fixtureCA))
	var chunkIDs []int64
	var chunkTexts, chunkMetadata []string
	var tsStart, tsEnd time.Time
	for _, spec := range fixtureCA {
		it := coretype.Item{
			Source:     sourceCA,
			ExternalID: "ca-" + spec.name,
			Scope:      scopeCA,
			Timestamp:  t0CA.Add(spec.offset),
			Author:     spec.author,
			SourceRef:  "https://example.test/ca-" + spec.name,
			Text:       spec.text,
		}
		if pairSide == pairsAsMetadataCA && len(spec.pairs) > 0 {
			meta := make(map[string]string, len(spec.pairs))
			for _, p := range spec.pairs {
				meta[p.Key] = p.Value
			}
			blob, err := json.Marshal(meta)
			if err != nil {
				t.Fatalf("marshal metadata for %s: %v", spec.name, err)
			}
			it.MetadataJSON = string(blob)
		}
		got, err := s.InsertItem(ctx, it)
		if err != nil {
			t.Fatalf("InsertItem %s: %v", spec.name, err)
		}
		if pairSide == pairsAsAnnotationsCA && len(spec.pairs) > 0 {
			if _, err := s.AttachAnnotations(ctx, got.ID, nil, spec.pairs); err != nil {
				t.Fatalf("AttachAnnotations %s: %v", spec.name, err)
			}
		}
		names[got.ID] = spec.name
		if spec.inChunk {
			if len(chunkIDs) == 0 {
				tsStart = got.Timestamp
			}
			tsEnd = got.Timestamp
			chunkIDs = append(chunkIDs, got.ID)
			chunkTexts = append(chunkTexts, spec.text)
			chunkMetadata = append(chunkMetadata, got.MetadataJSON)
		}
	}

	if _, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
		Source:              sourceCA,
		Scope:               scopeCA,
		ConstituentItemIDs:  chunkIDs,
		ConstituentTexts:    chunkTexts,
		ConstituentMetadata: chunkMetadata,
		ChunkText:           strings.Join(chunkTexts, "\n"),
		TSStart:             tsStart,
		TSEnd:               tsEnd,
		ModelID:             modelIDCA,
		Vector:              unitVecCA(),
	}); err != nil || skipped {
		t.Fatalf("WriteChunk: skipped=%v err=%v", skipped, err)
	}
	for _, p := range posterNamesCA {
		for _, n := range p.names {
			if err := s.RecordNameObservation(ctx, p.id, n, t0CA); err != nil {
				t.Fatalf("RecordNameObservation %s %q: %v", p.id, n, err)
			}
		}
	}
	return s, names
}

// lettersCA renders constituents as their fixture letters, in order.
func lettersCA(cs []coretype.Constituent, names map[int64]string) string {
	var b strings.Builder
	for _, c := range cs {
		name, ok := names[c.ItemID]
		if !ok {
			name = "?"
		}
		b.WriteString(name)
	}
	return b.String()
}

// TestChunkAdmission_DirectLegsHonorAuthorAndFilter pins SR-5.2 chunk
// admission on both direct chunk legs in lexical, semantic and hybrid
// modes, for --author, --poster (by poster ID, by one poster's name and by
// a name two posters share), --filter (bare key and key=value,
// annotation- and metadata-backed), their combinations, and
// per-constituent time bounds. Each want column is the chunk envelope's
// MatchedConstituents as fixture letters in constituent order; "" means
// the chunk envelope must be suppressed.
//
// Every poster row selects at least one poster, so no row hits the
// no-match short-circuit and every leg runs. Each row expecting
// suppression keeps an anchor admitted: D for poster D, E (poster A,
// urgent=low, after B) for the poster A rows.
func TestChunkAdmission_DirectLegsHonorAuthorAndFilter(t *testing.T) {
	urgent := core.KV{Key: "urgent"}
	teamOps := core.KV{Key: "team", Value: "ops", ValueSet: true}
	urgentLow := core.KV{Key: "urgent", Value: "low", ValueSet: true}
	aTS := t0CA
	bTS := t0CA.Add(3 * time.Minute)
	cTS := t0CA.Add(6 * time.Minute)

	cases := []struct {
		name                      string
		spec                      core.FilterSpec
		lexical, semantic, hybrid string
	}{
		{"no filter admits every constituent", core.FilterSpec{}, "AB", "ABC", "AB"},
		{"author on a token-matching constituent", core.FilterSpec{Author: posterBCA}, "B", "B", "B"},
		{"author on the first constituent", core.FilterSpec{Author: posterACA}, "A", "A", "A"},
		{"author on the non-token-matching constituent", core.FilterSpec{Author: posterCCA}, "", "C", "C"},
		{"author on no constituent", core.FilterSpec{Author: posterDCA}, "", "", ""},
		{"bare key on a token-matching constituent", core.FilterSpec{Pairs: []core.KV{urgent}}, "B", "B", "B"},
		{"key=value on the non-token-matching constituent", core.FilterSpec{Pairs: []core.KV{teamOps}}, "", "C", "C"},
		{"key=value no constituent carries", core.FilterSpec{Pairs: []core.KV{urgentLow}}, "", "", ""},
		{"author and pair on the same constituent", core.FilterSpec{Author: posterBCA, Pairs: []core.KV{urgent}}, "B", "B", "B"},
		{"author and pair on different constituents", core.FilterSpec{Author: posterACA, Pairs: []core.KV{urgent}}, "", "", ""},
		{"two pairs on different constituents", core.FilterSpec{Pairs: []core.KV{urgent, teamOps}}, "", "", ""},
		{"after excludes the first constituent", core.FilterSpec{After: bTS}, "B", "BC", "B"},
		{"after is compared at second granularity like the item legs", core.FilterSpec{After: bTS.Add(500 * time.Millisecond)}, "B", "BC", "B"},
		{"before excludes the last constituent", core.FilterSpec{Before: bTS}, "AB", "AB", "AB"},
		{"window overlaps the chunk span but holds no constituent", core.FilterSpec{After: aTS.Add(time.Minute), Before: aTS.Add(2 * time.Minute)}, "", "", ""},
		{"after later than before inside the chunk span", core.FilterSpec{After: cTS, Before: aTS}, "", "", ""},

		// --poster (SR-9.1). Non-selected constituents stay as context
		// (the Constituents check below), and MatchedConstituents is only
		// the selected posters' constituents.
		{"poster name on a token-matching constituent", core.FilterSpec{Poster: strPtrCA(nameBOnlyCA)}, "B", "B", "B"},
		{"poster ID on the non-token-matching constituent", core.FilterSpec{Poster: strPtrCA(posterCCA)}, "", "C", "C"},
		{"poster selected on no constituent", core.FilterSpec{Poster: strPtrCA(nameDOnlyCA)}, "", "", ""},
		{"shared poster name selecting two adjacent constituents", core.FilterSpec{Poster: strPtrCA(nameABSharedCA)}, "AB", "AB", "AB"},
		{"shared poster name selecting a token-matching and a non-token-matching constituent", core.FilterSpec{Poster: strPtrCA(nameACSharedCA)}, "A", "AC", "A"},
		{"poster and pair on the same constituent", core.FilterSpec{Poster: strPtrCA(nameBOnlyCA), Pairs: []core.KV{urgent}}, "B", "B", "B"},
		{"poster and pair on different constituents", core.FilterSpec{Poster: strPtrCA(nameAOnlyCA), Pairs: []core.KV{urgent}}, "", "", ""},
		{"poster and author on the same constituent", core.FilterSpec{Poster: strPtrCA(nameABSharedCA), Author: posterBCA}, "B", "B", "B"},
		{"shared poster name and after narrow to one constituent", core.FilterSpec{Poster: strPtrCA(nameABSharedCA), After: bTS}, "B", "B", "B"},
		{"poster and after on different constituents", core.FilterSpec{Poster: strPtrCA(nameAOnlyCA), After: bTS}, "", "", ""},
	}

	type scenario struct {
		name string
		mode coretype.RetrievalMode
		text string
		want func(i int) string
	}
	scenarios := []scenario{
		{"lexical (chunk FTS leg)", coretype.RetrievalModeLexical, "site movies", func(i int) string { return cases[i].lexical }},
		{"semantic (chunk KNN leg)", coretype.RetrievalModeSemantic, "site movies", func(i int) string { return cases[i].semantic }},
		{"hybrid (fold, chunk FTS and KNN legs)", coretype.RetrievalModeHybrid, "site movies", func(i int) string { return cases[i].hybrid }},
		{"hybrid no FTS match (chunk KNN leg only)", coretype.RetrievalModeHybrid, "zebra", func(i int) string { return cases[i].semantic }},
	}

	for _, pairSide := range []string{pairsAsAnnotationsCA, pairsAsMetadataCA} {
		t.Run(pairSide, func(t *testing.T) {
			s, names := seedCA(t, pairSide)
			for i, tc := range cases {
				f, err := core.NewFilter(tc.spec)
				if err != nil {
					t.Fatalf("%s: NewFilter: %v", tc.name, err)
				}
				for _, sc := range scenarios {
					t.Run(tc.name+"/"+sc.name, func(t *testing.T) {
						emb := &countingEmbedderCA{}
						envs, err := core.Query(context.Background(), s, core.QueryRequest{
							Filter: f, K: 10, Text: sc.text, Mode: sc.mode,
						}, testkit.OpenVisibility, core.WithEmbedder(emb))
						if err != nil {
							t.Fatalf("core.Query: %v", err)
						}
						// Isolation guard: an anchor always admits an item, so
						// the item semantic leg embeds the query and the chunk
						// KNN leg runs. The After > Before row short-circuits
						// before any leg runs.
						if sc.mode != coretype.RetrievalModeLexical && !f.TrivialEmpty() && emb.embedOnes < 1 {
							t.Fatalf("EmbedOne never called; the anchors must make the item semantic leg embed, so the chunk KNN leg runs")
						}
						// Isolation guard: no item leg hit in this fixture is a
						// singleton (D and E never carry a query token, and no
						// item has an embedding), so every envelope must be the
						// chunk.
						var chunks []coretype.Envelope
						for _, e := range envs {
							if e.TimestampRange == nil {
								t.Fatalf("singleton envelope %q returned; the fixture admits none, so a leg is leaking",
									lettersCA(e.Constituents, names))
							}
							chunks = append(chunks, e)
						}
						want := sc.want(i)
						if want == "" {
							if len(chunks) != 0 {
								t.Fatalf("chunk envelope not suppressed: MatchedConstituents = %q, want no chunk (no constituent passes every filter)",
									lettersCA(chunks[0].MatchedConstituents, names))
							}
							return
						}
						if len(chunks) != 1 {
							t.Fatalf("got %d chunk envelopes, want 1 with MatchedConstituents %q", len(chunks), want)
						}
						if got := lettersCA(chunks[0].MatchedConstituents, names); got != want {
							t.Errorf("MatchedConstituents = %q, want %q (exactly the passing constituents, in constituent order)", got, want)
						}
						if got := lettersCA(chunks[0].Constituents, names); got != "ABC" {
							t.Errorf("Constituents = %q, want %q (non-passing constituents stay as context)", got, "ABC")
						}
					})
				}
			}
		})
	}
}

// msgFF is one constituent message of a chunkFF. urgent attaches the
// "urgent=high" annotation. author is a short poster role label (pa, pb,
// pc, pd; pb is the selected target poster throughout); the item's author
// is posterIDFF(author), a poster whose one accrued name is
// posterNameFF(author).
type msgFF struct {
	author, text string
	urgent       bool
}

// posterIDFF is the poster ID of the seedFF author labelled a.
func posterIDFF(a string) string { return "work:U0FF" + strings.ToUpper(a) }

// posterNameFF is the one accrued name of the seedFF author labelled a.
func posterNameFF(a string) string { return "FF poster " + a }

// chunkFF is one hand-written chunk: constituents in order, plus its
// chunk vector.
type chunkFF struct {
	msgs []msgFF
	vec  []float32
}

// tiltedVecFF is (e0+e1)/sqrt(2): a non-zero distance from the query
// vector unitVecCA returns, so any chunk carrying unitVecCA outranks it.
func tiltedVecFF() []float32 {
	v := make([]float32, store.EmbeddingDim)
	v[0], v[1] = float32(1/math.Sqrt2), float32(1/math.Sqrt2)
	return v
}

// targetFF is the admissible chunk: pb's message carries the token
// "movies" (so it token-matches on the FTS leg) and the urgent pair;
// pd's does neither and is non-passing context. Its vector is tilted,
// so it ranks below every unitVecCA chunk on the KNN leg.
var targetFF = chunkFF{msgs: []msgFF{{"pb", "movies", true}, {"pd", "lunch soon", false}}, vec: tiltedVecFF()}

// groupFF is n copies of one chunk, labelled <label>1 .. <label>n.
type groupFF struct {
	label string
	chunk chunkFF
	n     int
}

// seedFF opens a fresh store and writes every group's chunks in argument
// order, each chunk an hour after the last, so earlier groups hold lower
// chunk IDs and lose any FTS score tie (LexicalSearchChunks breaks ties
// by chunk ID DESC), and records each author's poster name. It returns
// the store and an item ID -> "<chunk label>/<author label>" map.
func seedFF(t *testing.T, groups ...groupFF) (*store.Store, map[int64]string) {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetActiveModelID(ctx, modelIDCA); err != nil {
		t.Fatalf("SetActiveModelID: %v", err)
	}

	type labelled struct {
		label string
		chunkFF
	}
	var all []labelled
	for _, g := range groups {
		for i := 1; i <= g.n; i++ {
			all = append(all, labelled{fmt.Sprintf("%s%d", g.label, i), g.chunk})
		}
	}

	labels := make(map[int64]string)
	for ci, ch := range all {
		start := t0CA.Add(time.Duration(ci) * time.Hour)
		var ids []int64
		var texts, metadata []string
		for mi, m := range ch.msgs {
			it, err := s.InsertItem(ctx, coretype.Item{
				Source:     sourceCA,
				ExternalID: fmt.Sprintf("ff-%s-%d", ch.label, mi),
				Scope:      scopeCA,
				Timestamp:  start.Add(time.Duration(mi) * time.Minute),
				Author:     posterIDFF(m.author),
				SourceRef:  fmt.Sprintf("https://example.test/ff-%s-%d", ch.label, mi),
				Text:       m.text,
			})
			if err != nil {
				t.Fatalf("InsertItem %s/%s: %v", ch.label, m.author, err)
			}
			if m.urgent {
				if _, err := s.AttachAnnotations(ctx, it.ID, nil, []store.AnnotationEntry{{Key: "urgent", Value: "high"}}); err != nil {
					t.Fatalf("AttachAnnotations %s/%s: %v", ch.label, m.author, err)
				}
			}
			if err := s.RecordNameObservation(ctx, posterIDFF(m.author), posterNameFF(m.author), t0CA); err != nil {
				t.Fatalf("RecordNameObservation %s/%s: %v", ch.label, m.author, err)
			}
			labels[it.ID] = ch.label + "/" + m.author
			ids = append(ids, it.ID)
			texts = append(texts, m.text)
			metadata = append(metadata, it.MetadataJSON)
		}
		if _, skipped, err := s.WriteChunk(ctx, store.ChunkWrite{
			Source:              sourceCA,
			Scope:               scopeCA,
			ConstituentItemIDs:  ids,
			ConstituentTexts:    texts,
			ConstituentMetadata: metadata,
			ChunkText:           strings.Join(texts, "\n"),
			TSStart:             start,
			TSEnd:               start.Add(time.Duration(len(ids)-1) * time.Minute),
			ModelID:             modelIDCA,
			Vector:              ch.vec,
		}); err != nil || skipped {
			t.Fatalf("WriteChunk %s: skipped=%v err=%v", ch.label, skipped, err)
		}
	}
	return s, labels
}

// renderFF renders a chunk envelope as "<chunk label>[<matched authors>]",
// e.g. "T1[pb]".
func renderFF(e coretype.Envelope, labels map[int64]string) string {
	chunk, _, _ := strings.Cut(labels[e.Constituents[0].ItemID], "/")
	var authors []string
	for _, c := range e.MatchedConstituents {
		_, author, _ := strings.Cut(labels[c.ItemID], "/")
		authors = append(authors, author)
	}
	return chunk + "[" + strings.Join(authors, ",") + "]"
}

// modeFF is one retrieval mode and the query text it runs.
type modeFF struct {
	name string
	mode coretype.RetrievalMode
	text string
}

// queryFF runs one core.Query at depth k against a seedFF store and
// returns its envelopes rendered by renderFF, in result order. Every item
// in a seedFF store is a two-message chunk's constituent, so a singleton
// envelope fails the test, as does a chunk envelope that dropped its
// non-passing constituent.
func queryFF(t *testing.T, s *store.Store, labels map[int64]string, f core.Filter, k int, m modeFF) []string {
	t.Helper()
	envs, err := core.Query(context.Background(), s, core.QueryRequest{
		Filter: f, K: k, Text: m.text, Mode: m.mode,
	}, testkit.OpenVisibility, core.WithEmbedder(unitEmbedderCA{}))
	if err != nil {
		t.Fatalf("core.Query: %v", err)
	}
	var got []string
	for _, e := range envs {
		if e.TimestampRange == nil {
			t.Fatalf("singleton envelope returned; every item here is a chunk constituent")
		}
		if len(e.Constituents) != 2 {
			t.Errorf("chunk has %d constituents, want 2 (non-passing constituents stay as context)", len(e.Constituents))
		}
		got = append(got, renderFF(e, labels))
	}
	return got
}

// TestChunkFilterFirst_KIsTakenOverAdmissibleChunks pins filter-first
// retrieval on both direct chunk legs (query_chunk.go, "Filter-first
// retrieval"): with --author, --poster (pb by name) or a --filter pair
// active, a leg's k is
// spent on chunks that admit, so an admissible chunk ranked below k
// inadmissible ones in the UNFILTERED ranking is still returned, and a
// leg never returns more than k chunks.
//
// Every row runs with k=2 against six lead chunks that outrank the weak
// target(s) T on the leg under test:
//
//   - "noise" leads are pa/pc only, token-heavy, and carry the
//     query vector itself, so they fill the unfiltered top-k of the FTS
//     and KNN legs. None admits, so a leg that ranks first and filters
//     after returns nothing (or, unfiltered, returns noise).
//   - "walk" leads each carry pb, so they pass the store's constituent
//     pre-filter, but pb's "ok sure" matches no query token: the FTS
//     leg's token intersection suppresses every one. The FTS leg must
//     walk past all six to reach a weak target. The KNN leg would rightly
//     admit them (every constituent is a hit), so walk rows are lexical
//     only. A premise row runs the filter through the KNN leg to prove
//     the leads pass the pre-filter: were they excluded, the walk rows
//     would pin filter-first again rather than the walk.
//
// The walk fixture adds one strong target S1, admissible and ranked
// above every lead on the FTS leg (the unfiltered premise checks it). The
// leg walks k hits per window, so S1 is admitted in the first window and
// a weak target only in the last: the rows pin that admitted hits and
// the remaining slots carry across windows.
//
// Items carry no embeddings and no admitted item token-matches every
// query token (lexical ANDs), so the item legs contribute nothing. Hybrid
// uses "zebra", which matches no FTS row, leaving only the chunk KNN leg.
//
// With one weak target the row pins depth. With three it pins the cap:
// exactly k chunks, all admissible. The one-target KNN rows also pin
// store.KNNSearch's lone-candidate pre-filter: filter-first leaves
// exactly one KNN candidate.
func TestChunkFilterFirst_KIsTakenOverAdmissibleChunks(t *testing.T) {
	const k = 2
	e0 := unitVecCA()
	noise := chunkFF{msgs: []msgFF{
		{"pa", "movies tonight movies tonight", false},
		{"pc", "tonight movies tonight", false},
	}, vec: e0}
	walk := chunkFF{msgs: []msgFF{
		{"pa", "movies movies tonight movies", false},
		{"pb", "ok sure", true},
	}, vec: e0}
	// strong is admissible for both filters and is the densest FTS match,
	// yet neither message holds both query tokens, so the lexical item leg
	// (AND) never folds it in. Its tilted vector keeps it out of the walk
	// leads' KNN top-k.
	strong := chunkFF{msgs: []msgFF{
		{"pb", "movies movies movies", true},
		{"pd", "tonight tonight tonight", false},
	}, vec: tiltedVecFF()}

	lexical := modeFF{"lexical (chunk FTS leg)", coretype.RetrievalModeLexical, "movies tonight"}
	semantic := modeFF{"semantic (chunk KNN leg)", coretype.RetrievalModeSemantic, "movies tonight"}
	hybrid := modeFF{"hybrid no FTS match (chunk KNN leg only)", coretype.RetrievalModeHybrid, "zebra"}

	fixtures := []struct {
		name       string
		lead       chunkFF
		strong     int // copies of strong, labelled S1..
		leadsAdmit bool
		modes      []modeFF
	}{
		{"noise outranks the target on both legs", noise, 0, false, []modeFF{lexical, semantic, hybrid}},
		{"FTS leg walks past hits the token rule suppresses", walk, 1, true, []modeFF{lexical}},
	}
	filters := []struct {
		name string
		spec core.FilterSpec
	}{
		{"author", core.FilterSpec{Author: posterIDFF("pb")}},
		{"pair", core.FilterSpec{Pairs: []core.KV{{Key: "urgent"}}}},
		// pb by name: the resolved poster set narrows both legs' store
		// pre-filter, so k is taken over admissible chunks for --poster too.
		{"poster", core.FilterSpec{Poster: strPtrCA(posterNameFF("pb"))}},
	}

	for _, fx := range fixtures {
		for _, targets := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s/%d targets", fx.name, targets), func(t *testing.T) {
				s, labels := seedFF(t, groupFF{"T", targetFF, targets}, groupFF{"L", fx.lead, 6}, groupFF{"S", strong, fx.strong})
				// Premise: unfiltered, the leads (and S1) fill the top-k, so
				// the filtered rows below only pass if the leg looks past
				// them; S1 in it means S1 falls in the walk's first window.
				unfiltered, err := core.NewFilter(core.FilterSpec{})
				if err != nil {
					t.Fatalf("NewFilter: %v", err)
				}
				for _, m := range fx.modes {
					t.Run("unfiltered premise/"+m.name, func(t *testing.T) {
						got := queryFF(t, s, labels, unfiltered, k, m)
						if len(got) == 0 {
							t.Fatalf("unfiltered query returned no chunk; want the leads")
						}
						strongSeen := false
						for _, g := range got {
							if strings.HasPrefix(g, "T") {
								t.Fatalf("unfiltered chunk envelopes = %v, want no weak target: the fixture no longer buries them", got)
							}
							strongSeen = strongSeen || strings.HasPrefix(g, "S1[")
						}
						if fx.strong > 0 && !strongSeen {
							t.Fatalf("unfiltered chunk envelopes = %v, want S1 among them: S1 must outrank the leads", got)
						}
					})
				}
				// Filtered: S1 first (it outscores every weak target), then
				// distinct weak targets up to k.
				wantWeak := min(targets, k-fx.strong)
				want := fmt.Sprintf("%d distinct weak target(s) T*[pb]", wantWeak)
				if fx.strong > 0 {
					want = "S1[pb], then " + want
				}
				for _, fl := range filters {
					f, err := core.NewFilter(fl.spec)
					if err != nil {
						t.Fatalf("%s: NewFilter: %v", fl.name, err)
					}
					if fx.leadsAdmit {
						t.Run(fl.name+"/pre-filter premise/"+semantic.name, func(t *testing.T) {
							// The KNN leg ranks only the pre-filtered chunks, and
							// the leads carry the query vector itself.
							got := queryFF(t, s, labels, f, k, semantic)
							if len(got) != k {
								t.Fatalf("chunk envelopes = %v, want %d leads each [pb] (the leads must pass the constituent pre-filter)", got, k)
							}
							for _, g := range got {
								if !strings.HasPrefix(g, "L") || !strings.HasSuffix(g, "[pb]") {
									t.Fatalf("chunk envelopes = %v, want %d leads each [pb] (the leads must pass the constituent pre-filter)", got, k)
								}
							}
						})
					}
					for _, m := range fx.modes {
						t.Run(fl.name+"/"+m.name, func(t *testing.T) {
							got := queryFF(t, s, labels, f, k, m)
							if len(got) != fx.strong+wantWeak {
								t.Fatalf("chunk envelopes = %v, want %s (k is taken over admissible chunks)", got, want)
							}
							seen := make(map[string]bool, len(got))
							for i, g := range got {
								ok := g == "S1[pb]"
								if i >= fx.strong {
									ok = strings.HasPrefix(g, "T") && strings.HasSuffix(g, "[pb]") && !seen[g]
								}
								if !ok {
									t.Fatalf("chunk envelopes = %v, want %s (MatchedConstituents is the passing constituent)", got, want)
								}
								seen[g] = true
							}
						})
					}
				}
			})
		}
	}
}

// TestChunkFTSLeg_DuplicateHitSpendsASlot pins the other kind of slot on
// the chunk FTS leg's walk (appendChunkLexicalHits): a hit already
// represented in the result, folded in from an item hit by the chunkify
// fold (foldItemHits), spends one of the k slots just as an admitted hit
// does, so the walk does not reach past it.
//
// X1 outranks T1 on the FTS leg, and pb's own X1 message holds every
// query token, so the lexical item leg (AND) hits it and X1 is folded in
// before the chunk FTS leg runs. T1 is admissible and token-matching, so
// the leg admits it whenever it reaches it: at k=2 it does, and at k=1
// X1's duplicate hit takes the only slot.
func TestChunkFTSLeg_DuplicateHitSpendsASlot(t *testing.T) {
	x := chunkFF{msgs: []msgFF{
		{"pb", "movies tonight", false},
		{"pc", "tonight movies tonight movies", false},
	}, vec: unitVecCA()}
	s, labels := seedFF(t, groupFF{"T", targetFF, 1}, groupFF{"X", x, 1})
	f, err := core.NewFilter(core.FilterSpec{Author: posterIDFF("pb")})
	if err != nil {
		t.Fatalf("NewFilter: %v", err)
	}
	lexical := modeFF{"lexical", coretype.RetrievalModeLexical, "movies tonight"}

	for _, tc := range []struct {
		k    int
		want []string // sorted
	}{
		{1, []string{"X1[pb]"}},
		{2, []string{"T1[pb]", "X1[pb]"}},
	} {
		t.Run(fmt.Sprintf("k=%d", tc.k), func(t *testing.T) {
			got := queryFF(t, s, labels, f, tc.k, lexical)
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("chunk envelopes = %v, want %v (the folded X1 hit spends a slot)", got, tc.want)
			}
		})
	}
}
