// Internal tests of the bounds the ChunkWorker keeps, which no
// test through the worker reaches in reasonable time or at all:
//
//   - boundaryBatchLen, how many of a job's unresolved boundaries one
//     Resolver call takes: as many as fit boundaryBatchMax and
//     boundaryBatchBytes of rendered items (renderItemForPrompt), and
//     at least one, over realistic texts, sizes built to the byte, and
//     pseudo-random sizes checked against the invariants;
//   - a runSet (ChunkWorker.givenUp, the pieces given up, and
//     ChunkWorker.knownSplits, the boundaries left as splits with one
//     item alone on each side) forgets its oldest run past
//     maxRunSetMembers, forgets on forgetChanged each member one of
//     whose items has been edited, deleted or regrouped, and remove
//     leaves no trace of a member, its place in the insertion order included;
//   - carryVerdicts (the verdicts of failed attempts kept for the next
//     one) empties ChunkWorker.carried rather than let it grow past
//     maxRememberedRuns.
//
// What the worker does with them is covered through the worker in
// retry_test.go: the Resolver calls a job's boundaries make, and what
// an edit, deletion or thread re-key makes the worker ask or send again.
package worker

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// batchTestTime is the first item's timestamp in the boundaryBatchLen
// tests; renderItemForPrompt renders every timestamp in 20 bytes.
var batchTestTime = time.Date(2029, 6, 1, 12, 0, 0, 0, time.UTC)

// batchTestAuthors alternate in convBoundaries. Each is as long as a
// Slack user ID, 11 bytes.
var batchTestAuthors = [2]string{"U0000000001", "U0000000002"}

// digits is n bytes of digits, the text a tokenizer makes nearly one
// token a byte.
func digits(n int) string {
	return strings.Repeat("0123456789", n/10+1)[:n]
}

// convBoundaries is the n boundaries of a conversation of n+1 messages
// in a row, alternating batchTestAuthors (author overrides both when
// set), message i reading text(i): boundary i lies between messages i
// and i+1, so neighbouring boundaries share a message, as a job's do.
func convBoundaries(n int, author string, text func(i int) string) []UnresolvedBoundary {
	items := make([]coretype.Item, n+1)
	for i := range items {
		a := batchTestAuthors[i%2]
		if author != "" {
			a = author
		}
		items[i] = coretype.Item{
			ID: int64(i + 1), Source: "src", Scope: "scope", Author: a, Text: text(i),
			Timestamp: batchTestTime.Add(time.Duration(i) * 15 * time.Minute),
		}
	}
	bs := make([]UnresolvedBoundary, n)
	for i := range bs {
		bs[i] = UnresolvedBoundary{Left: items[i], Right: items[i+1]}
	}
	return bs
}

// sizedBoundaries is a boundary per size whose two items render in
// exactly that many bytes (boundaryItemBytes), each at least the size of
// two items with no text. An item's text stays within
// boundaryItemTextMax, so none is truncated; the rest goes in its
// author.
func sizedBoundaries(t *testing.T, sizes ...int) []UnresolvedBoundary {
	t.Helper()
	item := func(id int64, size int) coretype.Item {
		it := coretype.Item{ID: id, Source: "src", Scope: "scope", Author: batchTestAuthors[0], Timestamp: batchTestTime}
		pad := size - len(renderItemForPrompt(it))
		if pad > boundaryItemTextMax {
			it.Author += strings.Repeat("x", pad-boundaryItemTextMax)
			pad = boundaryItemTextMax
		}
		it.Text = digits(pad)
		return it
	}
	bs := make([]UnresolvedBoundary, len(sizes))
	for i, size := range sizes {
		bs[i] = UnresolvedBoundary{Left: item(int64(2*i+1), size/2), Right: item(int64(2*i+2), size-size/2)}
		if got := boundaryItemBytes(bs[i]); got != size {
			t.Fatalf("boundary %d renders in %d bytes, want %d", i, got, size)
		}
	}
	return bs
}

// batchCalls steps through bs as resolveUnresolved does, each call
// taking boundaryBatchLen of the boundaries left, and returns the
// calls' lengths. A call that takes none or more than are left fails
// the test (the job would never end, or overrun).
func batchCalls(t *testing.T, bs []UnresolvedBoundary) []int {
	t.Helper()
	var out []int
	for start := 0; start < len(bs); {
		n := boundaryBatchLen(bs[start:])
		if n < 1 || start+n > len(bs) {
			t.Fatalf("boundaryBatchLen at boundary %d of %d = %d, want 1 to %d", start, len(bs), n, len(bs)-start)
		}
		out = append(out, n)
		start += n
	}
	return out
}

// TestBoundaryBatchLen_FitsCountAndBytes pins how a job's boundaries are
// cut into Resolver calls: each takes the next boundaries while at most
// boundaryBatchMax (4) of them render (renderItemForPrompt) in at most
// boundaryBatchBytes (1,800) bytes, cap included, and at least one
// however large. Ordinary chat is bounded by the count; text near one
// token a byte at the most an item's prompt text holds (400 bytes, more
// truncated to it) pairs up, its call ~1,750 bytes; a boundary over the
// cap alone (an author of hundreds of bytes) still gets its call, so the
// job advances.
func TestBoundaryBatchLen_FitsCountAndBytes(t *testing.T) {
	ordinary := func(int) string {
		return "Sounds good, I'll pick up the review after lunch and post the numbers in the channel."
	}
	cases := []struct {
		name string
		bs   []UnresolvedBoundary
		want []int
	}{
		{name: "none", bs: nil, want: nil},
		{name: "ordinary_chat_four_per_call", bs: convBoundaries(9, "", ordinary), want: []int{4, 4, 1}},
		{
			name: "max_size_digits_two_per_call",
			bs:   convBoundaries(5, "", func(int) string { return digits(boundaryItemTextMax) }),
			want: []int{2, 2, 1},
		},
		{
			name: "texts_over_the_item_cap_counted_truncated",
			bs:   convBoundaries(5, "", func(int) string { return digits(10 * boundaryItemTextMax) }),
			want: []int{2, 2, 1},
		},
		{
			name: "huge_author_one_per_call",
			bs:   convBoundaries(3, strings.Repeat("a", 1000), ordinary),
			want: []int{1, 1, 1},
		},
		{name: "exactly_the_byte_cap", bs: sizedBoundaries(t, 450, 450, 450, 450), want: []int{4}},
		{name: "one_byte_over_the_byte_cap", bs: sizedBoundaries(t, 450, 450, 450, 451), want: []int{3, 1}},
		{name: "three_per_call", bs: sizedBoundaries(t, 600, 600, 600, 600, 600, 600, 600, 600, 600), want: []int{3, 3, 3}},
		{name: "large_then_small", bs: sizedBoundaries(t, 1200, 700, 100, 100, 100), want: []int{1, 4}},
		{name: "small_then_over_the_cap", bs: sizedBoundaries(t, 100, 2500, 100), want: []int{1, 1, 1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := batchCalls(t, c.bs); fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Fatalf("call lengths = %v, want %v", got, c.want)
			}
		})
	}
	if got := boundaryBatchLen(nil); got != 0 {
		t.Fatalf("boundaryBatchLen(nil) = %d, want 0", got)
	}
}

// TestBoundaryBatchLen_Invariants steps through a long job of
// pseudo-random boundary sizes, mostly ordinary chat, some near the
// most an item's text renders and a few over the byte cap alone, and
// checks every call: it takes one to boundaryBatchMax boundaries; one
// of two or more renders in at most boundaryBatchBytes; and it stops
// only at the count, at the end of the job, or where the next boundary
// would take it over the byte cap. Every call length occurs.
func TestBoundaryBatchLen_Invariants(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	sizes := make([]int, 3000)
	for i := range sizes {
		switch r := rng.IntN(100); {
		case r < 70:
			sizes[i] = 80 + rng.IntN(400)
		case r < 95:
			sizes[i] = 480 + rng.IntN(400)
		default:
			sizes[i] = 1800 + rng.IntN(1500)
		}
	}
	bs := sizedBoundaries(t, sizes...)

	seen := map[int]int{}
	for start := 0; start < len(bs); {
		n := boundaryBatchLen(bs[start:])
		if n < 1 || n > boundaryBatchMax || start+n > len(bs) {
			t.Fatalf("call at boundary %d takes %d, want 1 to %d", start, n, min(boundaryBatchMax, len(bs)-start))
		}
		size := 0
		for _, s := range sizes[start : start+n] {
			size += s
		}
		if n > 1 && size > boundaryBatchBytes {
			t.Fatalf("call at boundary %d of sizes %v renders %d bytes, over the %d-byte cap",
				start, sizes[start:start+n], size, boundaryBatchBytes)
		}
		if next := start + n; n < boundaryBatchMax && next < len(bs) && size+sizes[next] <= boundaryBatchBytes {
			t.Fatalf("call at boundary %d of sizes %v stops before boundary %d of %d bytes, which fits",
				start, sizes[start:next], next, sizes[next])
		}
		seen[n]++
		start += n
	}
	for n := 1; n <= boundaryBatchMax; n++ {
		if seen[n] == 0 {
			t.Fatalf("no call of %d boundaries among %v; the sizes do not exercise every length", n, seen)
		}
	}
}

// testRun is run i of a runSet test: a run of the two items 2i and
// 2i+1, the key and IDs a given-up piece is added with.
func testRun(i int64) (runKey, []int64) {
	return runKey{source: "src", scope: "scope", first: 2 * i, last: 2*i + 1}, []int64{2 * i, 2*i + 1}
}

// TestRunSet_ForgetsOldestPastMax fills a runSet to maxRunSetMembers
// runs of two items each. Adding a member again changes nothing; adding
// one more run forgets the oldest run and its items, and keeps the rest
// and the newest.
func TestRunSet_ForgetsOldestPastMax(t *testing.T) {
	s := newRunSet()
	for i := int64(0); i < maxRunSetMembers; i++ {
		s.add(testRun(i))
	}
	s.add(testRun(0))
	for i := int64(0); i < maxRunSetMembers; i++ {
		k, ids := testRun(i)
		if !s.has(k) || !s.hasItem(ids[0]) || !s.hasItem(ids[1]) {
			t.Fatalf("run %d or its items missing at the bound", i)
		}
	}

	s.add(testRun(maxRunSetMembers))

	oldest, oldestIDs := testRun(0)
	if s.has(oldest) || s.hasItem(oldestIDs[0]) || s.hasItem(oldestIDs[1]) {
		t.Fatalf("oldest run or its items still remembered past the bound")
	}
	for _, i := range []int64{1, maxRunSetMembers - 1, maxRunSetMembers} {
		k, ids := testRun(i)
		if !s.has(k) || !s.hasItem(ids[0]) || !s.hasItem(ids[1]) {
			t.Fatalf("run %d or its items forgotten; only the oldest should be", i)
		}
	}
	if got := len(s.runs); got != maxRunSetMembers {
		t.Fatalf("runs = %d, want %d", got, maxRunSetMembers)
	}
}

// TestRunSet_ForgetChanged covers forgetChanged over one conversation's
// items, given up on as pieces a (items 1-2) and b (items 4-6), with
// piece c (items 101-102) of another conversation. A piece is forgotten,
// its items with it, when one of its items has a new text (an edit keeps
// the item's ID; a text of the same length too), a new thread signal, or
// is missing from the conversation (deleted); every other piece keeps
// its place in the insertion order: unchanged, changed only around it,
// or with no item in the conversation. Metadata cases change the middle item of piece b;
// only its effective thread signal matters, not the whole JSON blob.
func TestRunSet_ForgetChanged(t *testing.T) {
	conv := func() []coretype.Item {
		var out []coretype.Item
		for id := int64(1); id <= 6; id++ {
			out = append(out, coretype.Item{
				ID: id, Source: "src", Scope: "scope", Author: batchTestAuthors[0],
				Text: fmt.Sprintf("message %d", id), Timestamp: batchTestTime.Add(time.Duration(id) * time.Minute),
			})
		}
		return out
	}
	other := []coretype.Item{
		{ID: 101, Source: "src", Scope: "other", Text: "message 101", Timestamp: batchTestTime},
		{ID: 102, Source: "src", Scope: "other", Text: "message 102", Timestamp: batchTestTime.Add(time.Minute)},
	}
	edit := func(id int64) func([]coretype.Item) []coretype.Item {
		return func(batch []coretype.Item) []coretype.Item {
			batch[id-1].Text = strings.ToUpper(batch[id-1].Text)
			return batch
		}
	}
	del := func(id int64) func([]coretype.Item) []coretype.Item {
		return func(batch []coretype.Item) []coretype.Item {
			return slices.DeleteFunc(batch, func(it coretype.Item) bool { return it.ID == id })
		}
	}
	const connector = `{"` + coretype.MetaConversationKind + `":"public_channel"}`
	const threaded = `{"` + coretype.MetaConversationKind + `":"public_channel","` + coretype.MetaThreadKey + `":"root"}`
	const legacy = `{"thread_ts":"root"}`
	cases := []struct {
		name                          string
		change                        []func([]coretype.Item) []coretype.Item
		metadataBefore, metadataAfter string // item 5, inside piece b
		kept                          string // the pieces kept, in insertion order
	}{
		{name: "unchanged_all_kept", kept: "abc"},
		{name: "edit_in_piece_forgets_it", change: []func([]coretype.Item) []coretype.Item{edit(2)}, kept: "bc"},
		{name: "edit_outside_pieces_keeps_them", change: []func([]coretype.Item) []coretype.Item{edit(3)}, kept: "abc"},
		{name: "delete_in_piece_forgets_it", change: []func([]coretype.Item) []coretype.Item{del(5)}, kept: "ac"},
		{name: "delete_outside_pieces_keeps_them", change: []func([]coretype.Item) []coretype.Item{del(3)}, kept: "abc"},
		{name: "edit_and_delete_forget_both", change: []func([]coretype.Item) []coretype.Item{edit(1), del(6)}, kept: "c"},
		{name: "connector_thread_added_forgets_piece", metadataBefore: connector, metadataAfter: threaded, kept: "ac"},
		{name: "connector_thread_changed_forgets_piece", metadataBefore: threaded,
			metadataAfter: strings.Replace(threaded, `"root"`, `"other"`, 1), kept: "ac"},
		{name: "connector_flag_changed_with_same_key_forgets_piece", metadataBefore: legacy, metadataAfter: threaded, kept: "ac"},
		{name: "legacy_thread_changed_forgets_piece", metadataBefore: legacy, metadataAfter: `{"thread_ts":"other"}`, kept: "ac"},
		{name: "equivalent_and_unrelated_connector_metadata_keeps_piece", metadataBefore: threaded,
			metadataAfter: ` { "author_name": "renamed", "` + coretype.MetaThreadKey + `": "root", "` + coretype.MetaConversationKind + `": "private_channel", "thread_ts": "ignored" } `, kept: "abc"},
		{name: "connector_without_key_ignores_legacy_thread", metadataBefore: connector,
			metadataAfter: `{"` + coretype.MetaConversationKind + `":"public_channel","thread_ts":"root"}`, kept: "abc"},
		{name: "legacy_ignores_connector_thread_key", metadataBefore: legacy,
			metadataAfter: `{"thread_ts":"root","` + coretype.MetaThreadKey + `":"other"}`, kept: "abc"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			items := conv()
			items[4].MetadataJSON = c.metadataBefore
			pieces := map[byte][]coretype.Item{'a': items[0:2], 'b': items[3:6], 'c': other}
			s := newRunSet()
			keys := map[byte]runKey{}
			for _, p := range []byte("abc") {
				keys[p] = runKeyOf(pieces[p]...)
				var ids []int64
				for _, it := range pieces[p] {
					ids = append(ids, it.ID)
				}
				s.add(keys[p], ids)
			}
			batch := slices.Clone(items)
			batch[4].MetadataJSON = c.metadataAfter
			for _, ch := range c.change {
				batch = ch(batch)
			}

			s.forgetChanged(batch)

			var wantOrder []runKey
			wantItems := 0
			for _, p := range []byte("abc") {
				kept := strings.IndexByte(c.kept, p) >= 0
				if kept {
					wantOrder = append(wantOrder, keys[p])
					wantItems += len(pieces[p])
				}
				if s.has(keys[p]) != kept {
					t.Errorf("piece %c kept = %v, want %v", p, s.has(keys[p]), kept)
				}
				for _, it := range pieces[p] {
					if s.hasItem(it.ID) != kept {
						t.Errorf("piece %c's item %d still held = %v, want %v", p, it.ID, s.hasItem(it.ID), kept)
					}
				}
			}
			if !slices.Equal(s.order, wantOrder) {
				t.Fatalf("insertion order = %v, want %v", s.order, wantOrder)
			}
			if len(s.runs) != len(wantOrder) || len(s.items) != wantItems {
				t.Fatalf("runs = %d, items = %d; want %d and %d, the kept pieces' (%s)",
					len(s.runs), len(s.items), len(wantOrder), wantItems, c.kept)
			}
		})
	}
}

// TestRunSet_Remove covers remove on a runSet filled to
// maxRunSetMembers: the member, its items and its place in the insertion
// order go, the other members keep theirs, and removing a run that is
// not a member changes nothing. The set then has room for one more
// member before it forgets its oldest, as it would had the removed one
// never been added: a place left in the order would make it forget the
// oldest one member early.
func TestRunSet_Remove(t *testing.T) {
	key := func(i int64) runKey {
		k, _ := testRun(i)
		return k
	}
	s := newRunSet()
	for i := int64(0); i < maxRunSetMembers; i++ {
		s.add(testRun(i))
	}
	_, removedIDs := testRun(100)

	s.remove(key(100))
	s.remove(runKey{source: "src", scope: "scope", first: -2, last: -1})

	if s.has(key(100)) || s.hasItem(removedIDs[0]) || s.hasItem(removedIDs[1]) {
		t.Fatalf("removed run or its items still held")
	}
	if want := []runKey{key(99), key(101)}; !slices.Equal(s.order[99:101], want) {
		t.Fatalf("insertion order around the removed run = %v, want %v", s.order[99:101], want)
	}
	if len(s.order) != maxRunSetMembers-1 || len(s.runs) != maxRunSetMembers-1 || len(s.items) != 2*(maxRunSetMembers-1) {
		t.Fatalf("order = %d, runs = %d, items = %d; want %d, %d, %d",
			len(s.order), len(s.runs), len(s.items), maxRunSetMembers-1, maxRunSetMembers-1, 2*(maxRunSetMembers-1))
	}
	for _, i := range []int64{0, 99, 101, maxRunSetMembers - 1} {
		if k, ids := testRun(i); !s.has(k) || !s.hasItem(ids[0]) || !s.hasItem(ids[1]) {
			t.Fatalf("run %d or its items lost by removing another", i)
		}
	}

	s.add(testRun(maxRunSetMembers))
	if !s.has(key(0)) {
		t.Fatalf("oldest run forgotten by the add that refills the set to its bound")
	}
	s.add(testRun(maxRunSetMembers + 1))
	if s.has(key(0)) || !s.has(key(1)) {
		t.Fatalf("past the bound: oldest run kept = %v, second-oldest kept = %v; want only the oldest forgotten",
			s.has(key(0)), s.has(key(1)))
	}
}

// TestCarryVerdicts_EmptiesCarriedPastMax covers the bound on
// ChunkWorker.carried: a failed attempt's verdicts join those already
// carried while the total stays within maxRememberedRuns; past it the
// carried verdicts are dropped first, so the map holds the new attempt's
// verdicts only, all of them even when they alone exceed the bound.
func TestCarryVerdicts_EmptiesCarriedPastMax(t *testing.T) {
	cases := []struct {
		name       string
		held, add  int  // verdicts already carried, and the attempt's
		keepsHeld  bool // the carried verdicts survive
		wantLength int
	}{
		{name: "fills_to_the_bound", held: maxRememberedRuns - 2, add: 2, keepsHeld: true, wantLength: maxRememberedRuns},
		{name: "one_past_the_bound_empties_first", held: maxRememberedRuns - 1, add: 2, wantLength: 2},
		{name: "one_attempt_over_the_bound_kept_whole", held: 1, add: maxRememberedRuns + 1, wantLength: maxRememberedRuns + 1},
	}
	key := func(source string, i int) runKey {
		return runKey{source: source, scope: "scope", first: int64(2 * i), last: int64(2*i + 1)}
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := &ChunkWorker{carried: map[runKey]bool{}}
			for i := 0; i < c.held; i++ {
				w.carried[key("held", i)] = true
			}
			verdicts := map[runKey]bool{}
			for i := 0; i < c.add; i++ {
				verdicts[key("new", i)] = i%2 == 0
			}

			w.carryVerdicts(verdicts)

			if got := len(w.carried); got != c.wantLength {
				t.Fatalf("carried verdicts = %d, want %d", got, c.wantLength)
			}
			for k, split := range verdicts {
				if got, ok := w.carried[k]; !ok || got != split {
					t.Fatalf("carried[%v] = %v, %v; want %v, true", k, got, ok, split)
				}
			}
			if _, ok := w.carried[key("held", 0)]; ok != c.keepsHeld {
				t.Fatalf("an earlier carried verdict kept = %v, want %v", ok, c.keepsHeld)
			}
			if c.keepsHeld {
				for i := 0; i < c.held; i++ {
					if !w.carried[key("held", i)] {
						t.Fatalf("earlier carried verdict %d lost", i)
					}
				}
			}
		})
	}
}
