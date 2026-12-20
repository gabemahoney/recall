package core

// Unit-level pins for the precision fix:
// lexicalMatchedConstituents and allConstituents (query_chunk.go).
//
// # Motivation
//
// The precision regression (exact-token queries graded C instead of A)
// was caused by chunk envelopes including ALL constituent items in
// MatchedConstituents, even items whose own text did not contain the query
// token. The fix restricts MatchedConstituents for FTS chunk hits to only
// the constituents whose own text contains at least one query token (case-
// insensitive substring match).
//
// These tests pin:
//   - lexicalMatchedConstituents: FTS precision policy (only token-matching
//     items get into MatchedConstituents)
//   - allConstituents: KNN policy (all constituents marked matched)
//   - Fallback behaviour: when no constituent matches (edge case), the
//     caller falls back to allConstituents (tested via integration path)
// Also pins excerpt boundaries, distinct-term anchor priority and the
// allocation-free path for bodies that need no excerpt.
// Conversation snapshots cover every constituent construction path and pair
// agreement, including unknown values, independently of ranking.

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/coretype"
)

func TestConversationSnapshots(t *testing.T) {
	type snapshot struct{ metadata, name, kind string }
	public := snapshot{`{"conversation_name":"then","conversation_kind":"public_channel"}`, "then", "public_channel"}
	private := snapshot{`{"conversation_name":"then","conversation_kind":"private_channel"}`, "then", "private_channel"}
	dm := snapshot{`{"conversation_kind":"dm"}`, "", "dm"}
	group := snapshot{`{"conversation_kind":"group_dm"}`, "", "group_dm"}
	for _, tc := range []struct {
		name               string
		left, right        snapshot
		wantName, wantKind string
	}{
		{"agree", public, public, "then", "public_channel"},
		{"rename", private, snapshot{`{"conversation_name":"now","conversation_kind":"private_channel"}`, "now", "private_channel"}, "", ""},
		{"conversion", public, private, "", ""},
		{"known and unknown", dm, snapshot{`{"conversation_name":"known","conversation_kind":"dm"}`, "known", "dm"}, "", ""},
		{"both unknown names", group, group, "", "group_dm"},
		{"nonstring name stays unknown", snapshot{`{"conversation_name":false,"conversation_kind":"dm"}`, "", "dm"}, dm, "", "dm"},
		{"unrelated number stays opaque", snapshot{`{"conversation_name":"then","conversation_kind":"public_channel","other":1e9999}`, "then", "public_channel"}, public, "then", "public_channel"},
		{"legacy", snapshot{`{"channel":"legacy"}`, "", ""}, snapshot{`{}`, "", ""}, "", ""},
		{"malformed and nonstrings", snapshot{`not json`, "", ""}, snapshot{`{"conversation_name":2,"conversation_kind":[]}`, "", ""}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items := map[int64]coretype.Item{
				1: {ID: 1, Text: "needle", SourceRef: "one", MetadataJSON: tc.left.metadata},
				2: {ID: 2, Text: "context", SourceRef: "two", MetadataJSON: tc.right.metadata},
			}
			want := []coretype.Constituent{
				{ItemID: 1, SourceRef: "one", ConversationName: tc.left.name, ConversationKind: tc.left.kind},
				{ItemID: 2, SourceRef: "two", ConversationName: tc.right.name, ConversationKind: tc.right.kind},
			}
			ch := buildChunkForMatchedTest([]int64{1, 2})
			env, err := buildChunkEnvelope(ch, items, coretype.RetrievalModeLexical, QueryRequest{Text: "needle"})
			if err != nil {
				t.Fatal(err)
			}
			if env.ConversationName != tc.wantName || env.ConversationKind != tc.wantKind || !reflect.DeepEqual(env.Constituents, want) {
				t.Fatalf("chunk snapshot = %q/%q, constituents %+v; want %q/%q, %+v", env.ConversationName, env.ConversationKind, env.Constituents, tc.wantName, tc.wantKind, want)
			}
			if got := lexicalMatchedConstituents(ch, items, []string{"needle"}); !reflect.DeepEqual(got, want[:1]) {
				t.Fatalf("lexical matches = %+v, want %+v", got, want[:1])
			}
			if got := allConstituents(ch, items); !reflect.DeepEqual(got, want) {
				t.Fatalf("semantic matches = %+v, want %+v", got, want)
			}
			var hits []coretype.Envelope
			for i, c := range want {
				hit := singleton(items[c.ItemID], 1, coretype.RetrievalModeBrowse)
				if hit.ConversationName != c.ConversationName || hit.ConversationKind != c.ConversationKind || !reflect.DeepEqual(hit.Constituents, want[i:i+1]) || !reflect.DeepEqual(hit.MatchedConstituents, want[i:i+1]) {
					t.Fatalf("singleton = %+v, want snapshot %+v", hit, c)
				}
				hits = append(hits, hit)
			}
			folded, err := (chunkifySnapshot{chunkForItem: map[int64]*coretype.Chunk{1: ch, 2: ch}, items: items}).fold(hits[:1], coretype.RetrievalModeHybrid, QueryRequest{})
			if err != nil {
				t.Fatal(err)
			}
			if len(folded) != 1 || !reflect.DeepEqual(folded[0].MatchedConstituents, want[:1]) || !reflect.DeepEqual(folded[0].Constituents, want) || folded[0].ConversationName != tc.wantName || folded[0].ConversationKind != tc.wantKind {
				t.Fatalf("folded snapshot = %+v", folded)
			}
			// JSON omissions must remain omissions at both envelope and item level.
			raw, err := json.Marshal(env)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(raw, &fields); err != nil {
				t.Fatal(err)
			}
			for key, value := range map[string]string{"conversation_name": tc.wantName, "conversation_kind": tc.wantKind} {
				if _, present := fields[key]; present != (value != "") {
					t.Errorf("%s presence = %v, want %v", key, present, value != "")
				}
			}
		})
	}
}

func TestBoundedBody(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		limit      int
		terms      []string
		want       string
	}{
		{"unchanged", "a\nb", 3, nil, "a\nb"},
		{"line", "one\ntwo three", 10, nil, "one…"},
		{"word", "one two three", 10, nil, "one two…"},
		{"runes", "界界界界界", 4, nil, "界界界…"},
		{"empty", "long", 0, nil, ""},
		{"marker", "long", 1, nil, "…"},
		{"late anchor", "prefix filler needle tail text", 12, []string{"needle"}, "…needle…"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := boundedBody(tc.text, tc.limit, tc.terms)
			if got != tc.want || utf8.RuneCountInString(got) > tc.limit || !utf8.ValidString(got) {
				t.Errorf("bounded body = %q, want %q within %d runes", got, tc.want, tc.limit)
			}
		})
	}
}

// TestBoundedBody_UnchangedNoAllocation guards against rune-slice allocation: bodies below the
// excerpt limit must return unchanged without allocating a rune slice.
func TestBoundedBody_UnchangedNoAllocation(t *testing.T) {
	// More than 32 runes prevents the old conversion's stack-buffer shortcut
	// from hiding the allocation, while staying well below the excerpt limit.
	text := strings.Repeat("short body ", 8)
	var got string
	allocs := testing.AllocsPerRun(100, func() {
		got = boundedBody(text, queryTextLimit, nil)
	})
	if got != text {
		t.Fatalf("unchanged body = %q, want %q", got, text)
	}
	t.Logf("unchanged %d-rune body: %.0f allocations/call", utf8.RuneCountInString(text), allocs)
	if allocs != 0 {
		t.Errorf("unchanged body allocates %.0f times/call, want 0 (avoid allocating a rune slice)", allocs)
	}
}

func TestChunkExcerpt_PrioritizesDistinctTerms(t *testing.T) {
	texts := []string{
		"common " + strings.Repeat("routine ", 300),
		"context before",
		"common specific passage " + strings.Repeat("detail ", 300),
		"context after",
	}
	ch := buildChunkForMatchedTest([]int64{1, 2, 3, 4})
	ch.ChunkText = strings.Join(texts, "\n")
	items := make(map[int64]coretype.Item)
	for i, text := range texts {
		items[int64(i+1)] = coretype.Item{ID: int64(i + 1), Text: text}
	}
	got := chunkExcerpt(ch, items, QueryRequest{Text: "common common specific"}, coretype.RetrievalModeHybrid)
	if !strings.HasPrefix(got, "common specific passage ") || utf8.RuneCountInString(got) > queryTextLimit {
		t.Fatal("excerpt did not prioritize the constituent matching two distinct query terms")
	}
}

// buildChunkForMatchedTest builds a coretype.Chunk with the supplied
// constituent IDs and a ConstituentItemIDs list. It intentionally omits
// the full Chunk row fields (ID, Source, etc.) because
// lexicalMatchedConstituents only touches ConstituentItemIDs.
func buildChunkForMatchedTest(constituentIDs []int64) *coretype.Chunk {
	return &coretype.Chunk{
		ConstituentItemIDs: constituentIDs,
	}
}

// buildItemsMap is a convenience for tests: turns a list of (id, text)
// pairs into the map[int64]coretype.Item shape lexicalMatchedConstituents
// expects.
func buildItemsMap(pairs []struct {
	id   int64
	text string
}) map[int64]coretype.Item {
	out := make(map[int64]coretype.Item, len(pairs))
	for _, p := range pairs {
		out[p.id] = coretype.Item{ID: p.id, Text: p.text}
	}
	return out
}

// TestLexicalMatchedConstituents_OnlyTokenMatchersIncluded pins the core
// precision policy: constituents whose text contains at least one query
// token appear in MatchedConstituents; constituents that contain NONE of
// the query tokens are excluded.
func TestLexicalMatchedConstituents_OnlyTokenMatchersIncluded(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{1, 2, 3})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{1, "Error: connect ECONNREFUSED 127.0.0.1:5432"},      // contains both query tokens
		{2, "rolling back the deploy"},                         // contains neither "econnrefused" nor "127.0.0.1:5432"
		{3, "ECONNREFUSED is the postgres unreachable signal"}, // contains the first query token
	})
	tokens := []string{"econnrefused", "127.0.0.1:5432"}

	matched := lexicalMatchedConstituents(ch, items, tokens)

	// Items 1 and 3 contain "econnrefused"; item 2 does not.
	if len(matched) != 2 {
		t.Fatalf("want 2 matched constituents (items 1+3), got %d: %v", len(matched), matched)
	}
	ids := map[int64]struct{}{}
	for _, c := range matched {
		ids[c.ItemID] = struct{}{}
	}
	if _, ok := ids[1]; !ok {
		t.Errorf("item 1 (ECONNREFUSED + IP) should be in MatchedConstituents")
	}
	if _, ok := ids[2]; ok {
		t.Errorf("item 2 (rollback text, no query token) should NOT be in MatchedConstituents")
	}
	if _, ok := ids[3]; !ok {
		t.Errorf("item 3 (contains ECONNREFUSED) should be in MatchedConstituents")
	}
}

// TestLexicalMatchedConstituents_CaseInsensitive pins the case-insensitive
// token match: an uppercase token in the item text must match a lowercase
// query token, and vice versa.
func TestLexicalMatchedConstituents_CaseInsensitive(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{10, 11})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{10, "TypeScript error TS2345: type mismatch"}, // "ts2345" matches case-insensitively
		{11, "no error here, all fine"},                // no match
	})
	tokens := []string{"ts2345"} // lowercase query token

	matched := lexicalMatchedConstituents(ch, items, tokens)

	if len(matched) != 1 {
		t.Fatalf("want 1 matched constituent (item 10), got %d", len(matched))
	}
	if matched[0].ItemID != 10 {
		t.Errorf("matched constituent = item %d, want item 10", matched[0].ItemID)
	}
}

// TestLexicalMatchedConstituents_EmptyWhenNoMatch pins the edge-case
// where NO constituent contains any query token. The function returns
// nil (not an error). Callers (appendChunkLexicalHits) fall back to
// allConstituents in this case — tested here to document the contract,
// not to test the fallback itself.
func TestLexicalMatchedConstituents_EmptyWhenNoMatch(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{20, 21})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{20, "standup sync, no issues"},
		{21, "lgtm, merging"},
	})
	tokens := []string{"econnrefused"}

	matched := lexicalMatchedConstituents(ch, items, tokens)
	if len(matched) != 0 {
		t.Errorf("want empty MatchedConstituents when no constituent matches, got %v", matched)
	}
}

// TestLexicalMatchedConstituents_AllMatchWhenEveryConstituentContainsToken
// pins the "all-pass" case: every constituent text matches the token.
// This is the typical case for chunk envelopes formed from a homogeneous
// thread (e.g. the TS2345 thread where every item discusses TS2345).
func TestLexicalMatchedConstituents_AllMatchWhenAllContainToken(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{30, 31, 32})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{30, "error TS2345 on line 1"},
		{31, "TS2345 means type mismatch"},
		{32, "fixed the TS2345 by narrowing the type"},
	})
	tokens := []string{"ts2345"}

	matched := lexicalMatchedConstituents(ch, items, tokens)
	if len(matched) != 3 {
		t.Errorf("want 3 matched (all contain ts2345), got %d", len(matched))
	}
}

// TestLexicalMatchedConstituents_MissingItemSkipped pins that a
// constituent ID absent from the items map is silently skipped (defense
// against store invariant violations).
func TestLexicalMatchedConstituents_MissingItemSkipped(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{40, 41, 999 /* not in items map */})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{40, "ECONNREFUSED error in logs"},
		{41, "unrelated text"},
	})
	tokens := []string{"econnrefused"}

	matched := lexicalMatchedConstituents(ch, items, tokens)
	// Item 40 matches; item 41 does not; item 999 is absent (skipped).
	if len(matched) != 1 {
		t.Fatalf("want 1 matched (item 40), got %d: %v", len(matched), matched)
	}
	if matched[0].ItemID != 40 {
		t.Errorf("want item 40, got item %d", matched[0].ItemID)
	}
}

// TestAllConstituents_IncludesEveryConstituentInOrder pins the KNN
// policy: allConstituents returns ALL constituent items in
// ConstituentItemIDs order, regardless of query tokens.
func TestAllConstituents_IncludesEveryConstituentInOrder(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{50, 51, 52})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{50, "item 50 text"},
		{51, "item 51 text"},
		{52, "item 52 text"},
	})

	all := allConstituents(ch, items)
	if len(all) != 3 {
		t.Fatalf("allConstituents: want 3, got %d", len(all))
	}
	// Order must match ConstituentItemIDs order.
	for i, id := range []int64{50, 51, 52} {
		if all[i].ItemID != id {
			t.Errorf("allConstituents[%d] = item %d, want %d", i, all[i].ItemID, id)
		}
	}
}

// TestAllConstituents_MissingItemSkipped mirrors the
// lexicalMatchedConstituents missing-item test for KNN.
func TestAllConstituents_MissingItemSkipped(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{60, 61, 999})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{60, "present"},
		{61, "also present"},
		// 999 absent
	})

	all := allConstituents(ch, items)
	if len(all) != 2 {
		t.Fatalf("allConstituents: want 2 (999 absent), got %d", len(all))
	}
}

// TestLexicalMatchedConstituents_MultiTokenAnyMatch pins the OR semantics:
// an item is included if it contains AT LEAST ONE of the query tokens
// (not all of them). This matches the "find constituents relevant to the
// query" intent.
func TestLexicalMatchedConstituents_MultiTokenAnyMatch(t *testing.T) {
	ch := buildChunkForMatchedTest([]int64{70, 71, 72})
	items := buildItemsMap([]struct {
		id   int64
		text string
	}{
		{70, "ECONNREFUSED on port 5432"}, // contains token 1 only
		{71, "configmap had wrong value"}, // contains token 2 only (simulated)
		{72, "no relevant content"},       // neither token
	})
	// Two query tokens; each item matches a different one.
	tokens := []string{"econnrefused", "configmap"}

	matched := lexicalMatchedConstituents(ch, items, tokens)
	if len(matched) != 2 {
		t.Fatalf("want 2 matched (items 70+71, each matching one token), got %d: %v", len(matched), matched)
	}
	ids := map[int64]struct{}{}
	for _, c := range matched {
		ids[c.ItemID] = struct{}{}
	}
	if _, ok := ids[70]; !ok {
		t.Errorf("item 70 (contains econnrefused) should be matched")
	}
	if _, ok := ids[71]; !ok {
		t.Errorf("item 71 (contains configmap) should be matched")
	}
	if _, ok := ids[72]; ok {
		t.Errorf("item 72 (no token) should NOT be matched")
	}
}
