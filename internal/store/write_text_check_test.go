package store

// The write-time text check of the store's ordinary vector writes
// (b.ug1). The embed worker reads an item's text, and the chunk worker
// the texts of a span's items, embeds it, and only then calls
// WriteEmbedding or WriteChunk, so an edit (PropagateEdit) or a delete
// (PropagateDelete) can land in between. Inside the write's
// transaction, after the active-model and upgrade checks:
//
//   - WriteEmbedding writes a vector only while its entry, an item's
//     text or a chunk's chunk_text, still holds exactly Embedding.Text;
//   - WriteChunk writes a chunk (its row, its FTS row, its vector and its
//     summary job) only while every constituent still exists and holds
//     exactly its ConstituentTexts entry.
//
// Otherwise the write is skipped: skipped is true, the error nil, and
// nothing is written, so a deleted item gets no orphan vector and an
// edited one no vector or chunk of its old text. A gate's refusal (an
// upgrade in progress, a model not active, no active model) wins over a
// skip, and WriteChunk's argument and one-source / one-scope errors stay
// errors.
//
// The same transaction holds WriteChunk's thread grouping check (b.4xb):
// a chunk is written only while every constituent holds exactly its
// ConstituentMetadata entry ("" standing for "{}", read or stored), so a
// late root re-keyed by its first reply since the read is skipped, and
// only while the (source, scope)'s thread grouping generation is still
// ThreadGroupingGeneration, so a chunk read before a root stored after
// its replies is skipped although no constituent changed. The skip
// shares the text check's rules: the argument, source and scope errors
// and the gates win over it.
//
// Out of scope: the same check on the upgrade's write
// (WriteUpgradeEmbeddings, vec_test.go), the gates with every entry
// current (upgrade_gate_test.go, vec_test.go), what the workers do
// with a skip (internal/worker/text_race_test.go), and
// ThreadGroupingGeneration's own counting: which inserts move which
// (source, scope)'s generation (thread_keys_test.go).

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
)

// tcWrites is what the writes leave in the store: vectors by kind,
// chunk rows, chunk FTS rows and summary jobs.
type tcWrites struct {
	itemVectors, chunkVectors, chunks, chunkFTS, summaryJobs int
}

func readTCWrites(t *testing.T, s *Store) tcWrites {
	t.Helper()
	ctx := context.Background()
	var w tcWrites
	rows, err := s.DB().QueryContext(ctx, `SELECT kind FROM embeddings`)
	if err != nil {
		t.Fatalf("list vector kinds: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			t.Fatalf("scan vector kind: %v", err)
		}
		switch EmbeddingKind(kind) {
		case EmbeddingKindItem:
			w.itemVectors++
		case EmbeddingKindChunk:
			w.chunkVectors++
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("vector kinds: %v", err)
	}
	for _, c := range []struct {
		query string
		n     *int
	}{
		{`SELECT COUNT(*) FROM chunks`, &w.chunks},
		{`SELECT COUNT(*) FROM search_fts WHERE kind = 'chunk'`, &w.chunkFTS},
	} {
		if err := s.DB().QueryRowContext(ctx, c.query).Scan(c.n); err != nil {
			t.Fatalf("%s: %v", c.query, err)
		}
	}
	summary, err := s.CountPending(ctx, coretype.PendingSummary)
	if err != nil {
		t.Fatalf("CountPending(summary): %v", err)
	}
	w.summaryJobs = summary.Pending + summary.InProgress + summary.Done + summary.Failed
	return w
}

// hasRowKeyTC reports whether a vector is stored at rowKey.
func hasRowKeyTC(t *testing.T, s *Store, rowKey string) bool {
	t.Helper()
	var n int
	if err := s.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM embeddings WHERE row_key = ?`, rowKey).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", rowKey, err)
	}
	return n > 0
}

// openTC opens a store with testModelVec active and three items of one
// conversation, in order.
func openTC(t *testing.T) (*Store, context.Context, []coretype.Item) {
	t.Helper()
	s, ctx := openVecStore(t)
	items := []coretype.Item{
		seedItemVec(t, s, ctx, "ug1-a", "ug1 item a"),
		seedItemVec(t, s, ctx, "ug1-b", "ug1 item b"),
		seedItemVec(t, s, ctx, "ug1-c", "ug1 item c"),
	}
	return s, ctx, items
}

// editTC and deleteTC land an edit or a delete of item id, as the
// edit and delete workers do.
func editTC(t *testing.T, s *Store, id int64, text string) {
	t.Helper()
	if err := s.PropagateEdit(context.Background(), EditPropagation{ItemID: id, NewText: text}); err != nil {
		t.Fatalf("PropagateEdit(%d): %v", id, err)
	}
}

func deleteTC(t *testing.T, s *Store, id int64) {
	t.Helper()
	if err := s.PropagateDelete(context.Background(), DeletePropagation{ItemID: id}); err != nil {
		t.Fatalf("PropagateDelete(%d): %v", id, err)
	}
}

// tcGone is an ID no item or chunk row has.
const tcGone = 1_000_000

// TestWriteEmbedding_WritesOnlyWhileTheEntryHoldsItsText writes, for
// each case, one vector under the active model for an entry whose text
// was read before an edit or a delete landed (or nothing did). Each case
// has a store holding items a, b and c and a chunk over a and b with its
// own vector. A vector is written at the entry's row_key only while the
// entry holds exactly the text given; otherwise the write is skipped
// with no error, no vector is at the row_key and the store is as the
// edit or delete left it. The text is read from the table of the
// entry's kind, so an item's text does not pass for a chunk's.
func TestWriteEmbedding_WritesOnlyWhileTheEntryHoldsItsText(t *testing.T) {
	type entry struct {
		kind EmbeddingKind
		id   int64
		text string // the text read before the embed
	}
	cases := []struct {
		name string
		// read returns the entry as read before the embed, then lands
		// what happens between that read and the write.
		read    func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry
		written bool
	}{
		{"item holding its text: written", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			return entry{EmbeddingKindItem, items[2].ID, items[2].Text}
		}, true},
		{"item edited since its text was read: skipped", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			editTC(t, s, items[2].ID, "ug1 item c after an edit")
			return entry{EmbeddingKindItem, items[2].ID, items[2].Text}
		}, false},
		{"item whose text differs only in letter case: skipped", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			return entry{EmbeddingKindItem, items[2].ID, strings.ToUpper(items[2].Text)}
		}, false},
		{"item deleted since its text was read: skipped, no orphan vector", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			deleteTC(t, s, items[2].ID)
			return entry{EmbeddingKindItem, items[2].ID, items[2].Text}
		}, false},
		{"item that was never stored: skipped", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			return entry{EmbeddingKindItem, tcGone, items[2].Text}
		}, false},
		{"chunk holding its chunk text: written", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			return entry{EmbeddingKindChunk, ch.ID, ch.ChunkText}
		}, true},
		{"chunk dissolved by an edit of a constituent since its text was read: skipped", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			editTC(t, s, items[1].ID, "ug1 item b after an edit")
			return entry{EmbeddingKindChunk, ch.ID, ch.ChunkText}
		}, false},
		{"chunk dissolved by a delete of a constituent since its text was read: skipped", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			deleteTC(t, s, items[0].ID)
			return entry{EmbeddingKindChunk, ch.ID, ch.ChunkText}
		}, false},
		{"chunk-kind vector under an item's ID with the item's text: skipped", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			return entry{EmbeddingKindChunk, items[2].ID, items[2].Text}
		}, false},
		{"item-kind vector under the chunk's ID with the chunk text: skipped", func(t *testing.T, s *Store, items []coretype.Item, ch coretype.Chunk) entry {
			return entry{EmbeddingKindItem, ch.ID, ch.ChunkText}
		}, false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx, items := openTC(t)
			ch := writeChunkVec(t, s, ctx, "ug1 chunk over a and b", items[0], items[1])
			e := tc.read(t, s, items, ch)
			before := readTCWrites(t, s)
			vec := mkVec(100+i, 1)
			rowKey := embeddingRowKey(e.kind, e.id, testModelVec)

			skipped, err := s.WriteEmbedding(ctx, Embedding{
				ID: e.id, Kind: e.kind, Source: testEmbeddingSource, Scope: testEmbeddingScope,
				ModelID: testModelVec, Text: e.text, Vector: vec,
			})
			if err != nil || skipped == tc.written {
				t.Fatalf("WriteEmbedding = (skipped %v, %v); want (skipped %v, nil)", skipped, err, !tc.written)
			}
			if tc.written {
				if got := readVecEmbedding(t, s, rowKey); !slices.Equal(got, vec) {
					t.Errorf("vector at %q has its 1 at %d; want the vector written, with its 1 at %d", rowKey, slices.Index(got, 1), 100+i)
				}
				return
			}
			if hasRowKeyTC(t, s, rowKey) {
				t.Errorf("a vector is stored at %q; want none (the write skipped)", rowKey)
			}
			if after := readTCWrites(t, s); after != before {
				t.Errorf("store holds %+v after the skipped write; want %+v, as the edit or delete left it", after, before)
			}
		})
	}
}

// TestWriteChunk_WritesOnlyWhileEveryConstituentHoldsItsText writes,
// for each case, one chunk built from the texts of a span's items as
// read before an edit or a delete landed (or nothing did). The chunk
// (its row, FTS row, vector and summary job) is written only while every
// constituent exists and holds exactly its ConstituentTexts entry, paired
// by position with ConstituentItemIDs; otherwise the write is skipped
// with no error and nothing written. A constituent ID with no item is
// skipped too (it was ErrChunkUnknownItem): the store cannot tell it from
// one deleted since the read. ConstituentTexts not one per ID is an
// error, and so is a constituent of another source or scope, also when
// another constituent is gone or edited, so a caller's bug is never
// hidden behind a skip. Nothing is written on an error either.
func TestWriteChunk_WritesOnlyWhileEveryConstituentHoldsItsText(t *testing.T) {
	cases := []struct {
		name string
		// build returns the write as built from the texts read, then
		// lands what happens between that read and the write. items
		// holds a, b and c of the conversation, then an item of
		// another source and one of another scope.
		build   func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite
		want    tcOutcome
		wantErr error // with refused: the error it wraps, or nil for the count error naming the texts
	}{
		{"every constituent holding its text: written", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			return chunkWriteTC(items[:3]...)
		}, written, nil},
		{"a constituent edited since its text was read: skipped", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:3]...)
			editTC(t, s, items[1].ID, "ug1 item b after an edit")
			return w
		}, skipped, nil},
		{"a constituent deleted since its text was read: skipped", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:3]...)
			deleteTC(t, s, items[1].ID)
			return w
		}, skipped, nil},
		{"a constituent ID no item has: skipped", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:2]...)
			w.ConstituentItemIDs[1] = tcGone
			return w
		}, skipped, nil},
		{"a constituent text differing only in letter case: skipped", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:3]...)
			w.ConstituentTexts[2] = strings.ToUpper(w.ConstituentTexts[2])
			return w
		}, skipped, nil},
		{"constituent texts out of the IDs' order: skipped", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:3]...)
			w.ConstituentTexts[0], w.ConstituentTexts[1] = w.ConstituentTexts[1], w.ConstituentTexts[0]
			return w
		}, skipped, nil},
		{"a constituent text missing: an error", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:3]...)
			w.ConstituentTexts = w.ConstituentTexts[:2]
			return w
		}, refused, nil},
		{"a constituent text too many: an error", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:3]...)
			w.ConstituentTexts = append(w.ConstituentTexts, items[2].Text)
			return w
		}, refused, nil},
		{"no constituent texts: an error", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[:3]...)
			w.ConstituentTexts = nil
			return w
		}, refused, nil},
		{"a constituent of another source: ErrChunkSourceMismatch", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			return chunkWriteTC(items[0], items[1], items[3])
		}, refused, ErrChunkSourceMismatch},
		{"a constituent of another scope: ErrChunkScopeMismatch", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			return chunkWriteTC(items[0], items[1], items[4])
		}, refused, ErrChunkScopeMismatch},
		{"a constituent of another source beside a deleted one: still ErrChunkSourceMismatch", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[0], items[1], items[3])
			deleteTC(t, s, items[1].ID)
			return w
		}, refused, ErrChunkSourceMismatch},
		// The edited constituent's ID is below the mismatched one's, so a
		// check that skips on its text before the later constituent's
		// source or scope is read hides the error.
		{"a constituent of another source beside an edited one: still ErrChunkSourceMismatch", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[0], items[1], items[3])
			editTC(t, s, items[1].ID, "ug1 item b after an edit")
			return w
		}, refused, ErrChunkSourceMismatch},
		{"a constituent of another scope beside an edited one: still ErrChunkScopeMismatch", func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite {
			w := chunkWriteTC(items[0], items[1], items[4])
			editTC(t, s, items[1].ID, "ug1 item b after an edit")
			return w
		}, refused, ErrChunkScopeMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx, items := openTC(t)
			for _, o := range []struct{ ext, source, scope string }{
				{"ug1-other-source", tcOtherSource, testEmbeddingScope},
				{"ug1-other-scope", testEmbeddingSource, tcOtherScope},
			} {
				it, err := s.InsertItem(ctx, coretype.Item{
					Source: o.source, ExternalID: o.ext, Scope: o.scope,
					Timestamp: time.Unix(1_700_000_000, 0).UTC(), Text: "ug1 " + o.ext,
				})
				if err != nil {
					t.Fatalf("InsertItem(%q): %v", o.ext, err)
				}
				items = append(items, it)
			}
			// An error with no sentinel is the count check's, which names
			// the constituent texts.
			checkChunkWriteTC(t, s, tc.build(t, s, items), tc.want, tc.wantErr, "constituent texts")
		})
	}
}

// tcOutcome is what a WriteChunk case expects.
type tcOutcome int

const (
	written tcOutcome = iota
	skipped
	refused // an error
)

// The other source and scope of the WriteChunk cases.
const (
	tcOtherSource = "vec-src-other"
	tcOtherScope  = "vec-scope-other"
)

// checkChunkWriteTC calls WriteChunk with w and checks its outcome:
// written (the chunk returned with its ID, and its row, FTS row, vector
// under the active model and summary job added), skipped (skipped true,
// no error) or refused (an error wrapping wantErr, or, with wantErr nil,
// one naming errText). A skipped or refused write returns the zero Chunk
// and writes nothing.
func checkChunkWriteTC(t *testing.T, s *Store, w ChunkWrite, want tcOutcome, wantErr error, errText string) {
	t.Helper()
	before := readTCWrites(t, s)

	ch, skip, err := s.WriteChunk(context.Background(), w)

	after := readTCWrites(t, s)
	switch want {
	case written:
		if err != nil || skip {
			t.Fatalf("WriteChunk = (skipped %v, %v); want written", skip, err)
		}
		if ch.ID <= 0 || !slices.Equal(ch.ConstituentItemIDs, w.ConstituentItemIDs) || ch.ChunkText != w.ChunkText {
			t.Errorf("WriteChunk returned %+v; want the chunk written, with its ID", ch)
		}
		want := before
		want.chunks++
		want.chunkFTS++
		want.chunkVectors++
		want.summaryJobs++
		if after != want {
			t.Errorf("store holds %+v; want %+v (the chunk row, its FTS row, its vector and its summary job)", after, want)
		}
		if !hasRowKeyTC(t, s, embeddingRowKey(EmbeddingKindChunk, ch.ID, testModelVec)) {
			t.Errorf("no vector for chunk %d under the active model", ch.ID)
		}
		return
	case skipped:
		if err != nil || !skip {
			t.Fatalf("WriteChunk = (skipped %v, %v); want (skipped true, nil)", skip, err)
		}
	case refused:
		if err == nil || skip ||
			(wantErr != nil && !errors.Is(err, wantErr)) ||
			(wantErr == nil && !strings.Contains(err.Error(), errText)) {
			t.Fatalf("WriteChunk = (skipped %v, %v); want (skipped false, an error wrapping %v, or naming %q)", skip, err, wantErr, errText)
		}
	}
	if !reflect.DeepEqual(ch, coretype.Chunk{}) {
		t.Errorf("WriteChunk returned %+v; want the zero Chunk", ch)
	}
	if after != before {
		t.Errorf("store holds %+v; want %+v (nothing written: no chunk row, FTS row, vector or summary job)", after, before)
	}
}

// chunkWriteTC is the write of a chunk over items under testModelVec,
// built from them as read: the IDs, texts and metadata in order, the
// chunk text the texts' join, and generation 0 (no thread of the
// conversation regrouped yet; readTC reads it).
func chunkWriteTC(items ...coretype.Item) ChunkWrite {
	w := ChunkWrite{
		Source: string(items[0].Source), Scope: items[0].Scope,
		TSStart: items[0].Timestamp, TSEnd: items[len(items)-1].Timestamp,
		ModelID: testModelVec, Vector: mkVec(0, 1),
	}
	for _, it := range items {
		w.ConstituentItemIDs = append(w.ConstituentItemIDs, it.ID)
		w.ConstituentTexts = append(w.ConstituentTexts, it.Text)
		w.ConstituentMetadata = append(w.ConstituentMetadata, it.MetadataJSON)
	}
	w.ChunkText = strings.Join(w.ConstituentTexts, "\n")
	return w
}

// readTC is chunkWriteTC under the conversation's thread grouping
// generation as stored now, read before the items as the chunk worker
// reads it.
func readTC(t *testing.T, s *Store, items ...coretype.Item) ChunkWrite {
	t.Helper()
	gen, err := s.ThreadGroupingGeneration(context.Background(), items[0].Source, items[0].Scope)
	if err != nil {
		t.Fatalf("ThreadGroupingGeneration: %v", err)
	}
	w := chunkWriteTC(items...)
	w.ThreadGroupingGeneration = gen
	return w
}

// tcThreadKey is the thread key of the replies in threadTC, whose root
// is not stored.
const tcThreadKey = "b4xb-thread"

// tcMeta is a connector item's metadata: the conversation kind, whose
// presence marks a connector item, and the thread key key unless it is "".
func tcMeta(t *testing.T, key string) string {
	t.Helper()
	m := map[string]string{coretype.MetaConversationKind: "public_channel"}
	if key != "" {
		m[coretype.MetaThreadKey] = key
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("marshal metadata: %v", err)
	}
	return string(raw)
}

// threadTCItems are the items threadTC stores.
type threadTCItems struct {
	plain       coretype.Item // a connector item outside any thread
	root        coretype.Item // a connector item with no thread key yet: a late root
	r1, r2      coretype.Item // replies of tcThreadKey
	bare        coretype.Item // an item stored with no metadata ("{}")
	otherSource coretype.Item // a reply of tcThreadKey under tcOtherSource
	otherScope  coretype.Item // a reply of tcThreadKey in tcOtherScope
}

// threadTC opens a store with testModelVec active and threadTCItems
// stored, the first five in the conversation (testEmbeddingSource,
// testEmbeddingScope).
func threadTC(t *testing.T) (*Store, threadTCItems) {
	t.Helper()
	s, ctx := openVecStore(t)
	n := 0
	item := func(source, scope, metadata string) coretype.Item {
		n++
		ext := "b4xb-item-" + string(rune('a'-1+n))
		it, err := s.InsertItem(ctx, coretype.Item{
			Source: source, ExternalID: ext, Scope: scope,
			Timestamp: time.Unix(1_700_000_000, 0).UTC(), Text: "b4xb " + ext, MetadataJSON: metadata,
		})
		if err != nil {
			t.Fatalf("InsertItem(%q): %v", ext, err)
		}
		return it
	}
	var x threadTCItems
	x.plain = item(testEmbeddingSource, testEmbeddingScope, tcMeta(t, ""))
	x.root = item(testEmbeddingSource, testEmbeddingScope, tcMeta(t, ""))
	x.r1 = item(testEmbeddingSource, testEmbeddingScope, tcMeta(t, tcThreadKey))
	x.r2 = item(testEmbeddingSource, testEmbeddingScope, tcMeta(t, tcThreadKey))
	x.bare = item(testEmbeddingSource, testEmbeddingScope, "")
	x.otherSource = item(tcOtherSource, testEmbeddingScope, tcMeta(t, tcThreadKey))
	x.otherScope = item(testEmbeddingSource, tcOtherScope, tcMeta(t, tcThreadKey))
	return s, x
}

// connectorInsertTC stores a new connector item of the conversation
// carrying metadata through the store call of the connector message
// path, with root (a late-root re-key) or regroup (the regroup of a
// root stored after its replies) set.
func connectorInsertTC(t *testing.T, s *Store, ext, metadata string, root *ThreadRootRekey, regroup string) {
	t.Helper()
	ctx := context.Background()
	source, scope := testEmbeddingSource, testEmbeddingScope
	if err := s.UpsertConversation(ctx, ConversationDescriptor{Instance: source, NativeID: scope, Kind: "public_channel"}); err != nil {
		t.Fatalf("UpsertConversation: %v", err)
	}
	ref, err := ident.ConversationRef(source, scope)
	if err != nil {
		t.Fatalf("ConversationRef: %v", err)
	}
	if _, err := s.InsertConnectorItem(ctx, ConnectorItemInsert{
		Item: coretype.Item{
			Source: source, ExternalID: ext, Scope: scope,
			Timestamp: time.Unix(1_700_000_100, 0).UTC(), Text: "b4xb " + ext, MetadataJSON: metadata,
		},
		ConversationRef: ref, RawTextHash: "b4xb-hash-" + ext,
		ThreadRoot: root, RegroupThreadKey: regroup,
	}); err != nil {
		t.Fatalf("InsertConnectorItem(%q): %v", ext, err)
	}
}

// rekeyTC stores the first reply of the late root root, an item of the
// conversation, which re-keys it, and fails the test unless root's
// metadata changed.
func rekeyTC(t *testing.T, s *Store, root coretype.Item) {
	t.Helper()
	key := root.ExternalID
	connectorInsertTC(t, s, root.ExternalID+"-reply", tcMeta(t, key),
		&ThreadRootRekey{ExternalID: root.ExternalID, ThreadKey: key}, "")
	var got string
	if err := s.DB().QueryRowContext(context.Background(), `SELECT metadata_json FROM items WHERE id = ?`, root.ID).Scan(&got); err != nil {
		t.Fatalf("read root metadata: %v", err)
	}
	if got == root.MetadataJSON {
		t.Fatalf("premise: the re-key left root %d's metadata %q unchanged", root.ID, got)
	}
}

// regroupTC stores the root of tcThreadKey in the conversation, whose
// insert regroups its stored replies, the conversation's first regroup,
// and fails the test unless the conversation's thread grouping
// generation is then 1.
func regroupTC(t *testing.T, s *Store) {
	t.Helper()
	connectorInsertTC(t, s, tcThreadKey+"-root", tcMeta(t, tcThreadKey), nil, tcThreadKey)
	if gen, err := s.ThreadGroupingGeneration(context.Background(), testEmbeddingSource, testEmbeddingScope); err != nil || gen != 1 {
		t.Fatalf("premise: the conversation's thread grouping generation after the regroup = %d, %v; want 1", gen, err)
	}
}

// storeBlankMetadataTC sets item id's stored metadata_json to "": no
// insert stores it (an insert stores "{}" for none), but the column
// admits it.
func storeBlankMetadataTC(t *testing.T, s *Store, id int64) {
	t.Helper()
	if _, err := s.DB().ExecContext(context.Background(), `UPDATE items SET metadata_json = '' WHERE id = ?`, id); err != nil {
		t.Fatalf("store item %d's metadata as \"\": %v", id, err)
	}
}

// TestWriteChunk_WritesOnlyWhileItsThreadGroupingHolds writes, for each
// case, one chunk built from its items as read (texts, metadata and the
// conversation's thread grouping generation) before a thread regroup
// landed (or nothing did). The chunk is written only while every
// constituent holds exactly its ConstituentMetadata entry and the
// generation is still ThreadGroupingGeneration; otherwise the write is
// skipped with no error and nothing written:
//
//   - a late root re-keyed by its first reply: a chunk holding it is
//     skipped;
//   - a root stored after its replies: a chunk of the replies read
//     before it is skipped, although none of them changed; one read
//     after it is written;
//   - a metadata of "", read or stored, stands for "{}", what an insert
//     with none stores, and for nothing else; metadata is paired by
//     position with ConstituentItemIDs.
//
// ConstituentMetadata not one per ID is an error, and so is a
// constituent of another source or scope beside a re-keyed root or
// after a regroup.
func TestWriteChunk_WritesOnlyWhileItsThreadGroupingHolds(t *testing.T) {
	cases := []struct {
		name string
		// build returns the write as built from what was read, then lands
		// what happens between that read and the write.
		build   func(t *testing.T, s *Store, x threadTCItems) ChunkWrite
		want    tcOutcome
		wantErr error // with refused: the error it wraps, or nil for the count error naming the metadata
	}{
		{"nothing regrouped since the read: written", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			return readTC(t, s, x.plain, x.root, x.r1, x.r2)
		}, written, nil},
		{"the late root of the chunk re-keyed since the read: skipped", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.plain, x.root)
			rekeyTC(t, s, x.root)
			return w
		}, skipped, nil},
		{"the root of the chunk's replies stored since the generation was read: skipped", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.r1, x.r2)
			regroupTC(t, s)
			return w
		}, skipped, nil},
		{"the generation read after the root was stored: written", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			regroupTC(t, s)
			return readTC(t, s, x.r1, x.r2)
		}, written, nil},
		{"\"\" read as the metadata of an item stored with none: written", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.bare, x.plain)
			if w.ConstituentMetadata[0] != "" {
				t.Fatalf("premise: the bare item reads metadata %q; want \"\"", w.ConstituentMetadata[0])
			}
			return w
		}, written, nil},
		{"\"{}\" read as the metadata of an item stored with none: written", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.bare, x.plain)
			w.ConstituentMetadata[0] = "{}"
			return w
		}, written, nil},
		{"\"\" read as the metadata of an item stored with some: skipped", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.bare, x.plain)
			w.ConstituentMetadata[1] = ""
			return w
		}, skipped, nil},
		{"\"\" read as the metadata of an item stored as \"\": written", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			storeBlankMetadataTC(t, s, x.bare.ID)
			return readTC(t, s, x.bare, x.plain)
		}, written, nil},
		{"\"{}\" read as the metadata of an item stored as \"\": written", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			storeBlankMetadataTC(t, s, x.bare.ID)
			w := readTC(t, s, x.bare, x.plain)
			w.ConstituentMetadata[0] = "{}"
			return w
		}, written, nil},
		{"an item read with metadata, stored as \"\" since the read: skipped", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.bare, x.plain)
			storeBlankMetadataTC(t, s, x.plain.ID)
			return w
		}, skipped, nil},
		{"constituent metadata out of the IDs' order: skipped", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.plain, x.r1)
			w.ConstituentMetadata[0], w.ConstituentMetadata[1] = w.ConstituentMetadata[1], w.ConstituentMetadata[0]
			return w
		}, skipped, nil},
		{"a constituent metadata value missing: an error", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.plain, x.root, x.r1)
			w.ConstituentMetadata = w.ConstituentMetadata[:2]
			return w
		}, refused, nil},
		{"a constituent metadata value too many: an error", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.plain, x.root)
			w.ConstituentMetadata = append(w.ConstituentMetadata, x.r1.MetadataJSON)
			return w
		}, refused, nil},
		{"no constituent metadata: an error", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.plain, x.root)
			w.ConstituentMetadata = nil
			return w
		}, refused, nil},
		// The re-keyed root's ID is below the mismatched constituent's, so
		// a check that skips on its metadata before the later
		// constituent's source is read hides the error.
		{"a constituent of another source beside a re-keyed root: still ErrChunkSourceMismatch", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.plain, x.root, x.otherSource)
			rekeyTC(t, s, x.root)
			return w
		}, refused, ErrChunkSourceMismatch},
		{"a constituent of another scope after a regroup: still ErrChunkScopeMismatch", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.r1, x.r2, x.otherScope)
			regroupTC(t, s)
			return w
		}, refused, ErrChunkScopeMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, x := threadTC(t)
			checkChunkWriteTC(t, s, tc.build(t, s, x), tc.want, tc.wantErr, "constituent metadata")
		})
	}
}

// TestVectorWrites_GateRefusalWinsOverSkip writes, with an entry gone
// since its text was read, one item vector (WriteEmbedding of a deleted
// item) and one chunk (WriteChunk with a deleted constituent) while a
// gate refuses the write: an upgrade in progress, a model that is not the
// active one, no active model. Each write returns the gate's error, not a
// skip, so the caller holds or retries the row and reads the entry again
// then; nothing is written.
func TestVectorWrites_GateRefusalWinsOverSkip(t *testing.T) {
	for _, tc := range tcGates() {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx, items := openTC(t)
			chunk := chunkWriteTC(items...)
			chunk.ModelID = tc.model
			deleteTC(t, s, items[1].ID)
			tc.gate(t, s)
			before := readTCWrites(t, s)

			embSkipped, embErr := s.WriteEmbedding(ctx, Embedding{
				ID: items[1].ID, Kind: EmbeddingKindItem, Source: testEmbeddingSource, Scope: testEmbeddingScope,
				ModelID: tc.model, Text: items[1].Text, Vector: mkVec(1, 1),
			})
			_, chunkSkipped, chunkErr := s.WriteChunk(ctx, chunk)

			if embSkipped || !errors.Is(embErr, tc.want) {
				t.Errorf("WriteEmbedding of a deleted item = (skipped %v, %v); want (false, %v)", embSkipped, embErr, tc.want)
			}
			if chunkSkipped || !errors.Is(chunkErr, tc.want) {
				t.Errorf("WriteChunk with a deleted constituent = (skipped %v, %v); want (false, %v)", chunkSkipped, chunkErr, tc.want)
			}
			if after := readTCWrites(t, s); after != before {
				t.Errorf("store holds %+v; want %+v (nothing written)", after, before)
			}
		})
	}
}

// tcGate is one refusal of the vector writes' gates: gate sets it up,
// and a write under model gets want.
type tcGate struct {
	name  string
	gate  func(t *testing.T, s *Store)
	model string // the model the writes are made under
	want  error
}

// tcGates are the gates' refusals: an upgrade in progress, a model that
// is not the active one, no active model.
func tcGates() []tcGate {
	return []tcGate{
		{"an upgrade in progress", func(t *testing.T, s *Store) {
			if err := availability.NewUpgradeStateWriter(s.DB()).SetInProgressFor(testModelVecAlt, 0, 2); err != nil {
				t.Fatalf("SetInProgressFor: %v", err)
			}
		}, testModelVec, ErrUpgradeInProgress},
		{"a model not active", func(*testing.T, *Store) {}, testModelVecAlt, ErrModelInactive},
		{"no active model", func(t *testing.T, s *Store) {
			if err := s.SetActiveModelID(context.Background(), ""); err != nil {
				t.Fatalf("clear the active model: %v", err)
			}
		}, testModelVec, ErrActiveModelUnset},
	}
}

// TestWriteChunk_GateRefusalWinsOverAThreadRegroupSkip writes a chunk
// read before a thread regroup (its late root re-keyed, or the root of
// its replies stored) while a gate refuses the write. WriteChunk returns
// the gate's error, not the regroup's skip, and writes nothing.
func TestWriteChunk_GateRefusalWinsOverAThreadRegroupSkip(t *testing.T) {
	regroups := []struct {
		name  string
		build func(t *testing.T, s *Store, x threadTCItems) ChunkWrite
	}{
		{"the late root of the chunk re-keyed", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.plain, x.root)
			rekeyTC(t, s, x.root)
			return w
		}},
		{"the root of the chunk's replies stored", func(t *testing.T, s *Store, x threadTCItems) ChunkWrite {
			w := readTC(t, s, x.r1, x.r2)
			regroupTC(t, s)
			return w
		}},
	}
	for _, g := range tcGates() {
		for _, r := range regroups {
			t.Run(g.name+", "+r.name, func(t *testing.T) {
				s, x := threadTC(t)
				w := r.build(t, s, x)
				w.ModelID = g.model
				g.gate(t, s)
				checkChunkWriteTC(t, s, w, refused, g.want, "")
			})
		}
	}
}

// TestWriteChunk_GenerationNotAnIntegerIsAnError: a stored thread
// grouping generation that is not an integer (only a regroup writes the
// row) fails ThreadGroupingGeneration and WriteChunk with an error that
// says so, rather than reading as a generation and writing or skipping
// the chunk; WriteChunk writes nothing.
func TestWriteChunk_GenerationNotAnIntegerIsAnError(t *testing.T) {
	const errText = "thread grouping generation"
	s, x := threadTC(t)
	w := readTC(t, s, x.r1, x.r2)
	if _, err := s.DB().ExecContext(context.Background(), `INSERT INTO service_metadata(key, value) VALUES(?, 'not a number')`,
		threadGroupingKey(testEmbeddingSource, testEmbeddingScope)); err != nil {
		t.Fatalf("store the generation: %v", err)
	}
	if gen, err := s.ThreadGroupingGeneration(context.Background(), testEmbeddingSource, testEmbeddingScope); err == nil || !strings.Contains(err.Error(), errText) {
		t.Errorf("ThreadGroupingGeneration = %d, %v; want an error naming the %s", gen, err, errText)
	}
	checkChunkWriteTC(t, s, w, refused, nil, errText)
}
