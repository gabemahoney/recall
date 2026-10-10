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
// Out of scope: the same check on the upgrade's write
// (WriteUpgradeEmbeddings, vec_test.go), the gates with every entry
// current (upgrade_gate_test.go, vec_test.go), and what the workers do
// with a skip (internal/worker/text_race_test.go).

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/coretype"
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
	const (
		otherSource = "vec-src-other"
		otherScope  = "vec-scope-other"
	)
	type outcome int
	const (
		written outcome = iota
		skipped
		refused // an error
	)
	cases := []struct {
		name string
		// build returns the write as built from the texts read, then
		// lands what happens between that read and the write. items
		// holds a, b and c of the conversation, then an item of
		// another source and one of another scope.
		build   func(t *testing.T, s *Store, items []coretype.Item) ChunkWrite
		want    outcome
		wantErr error // with refused: the error it wraps, or nil for errText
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
				{"ug1-other-source", otherSource, testEmbeddingScope},
				{"ug1-other-scope", testEmbeddingSource, otherScope},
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
			w := tc.build(t, s, items)
			before := readTCWrites(t, s)

			ch, skip, err := s.WriteChunk(ctx, w)

			after := readTCWrites(t, s)
			switch tc.want {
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
				// An error with no sentinel is the count check's, which
				// names the constituent texts.
				const errText = "constituent texts"
				if err == nil || skip ||
					(tc.wantErr != nil && !errors.Is(err, tc.wantErr)) ||
					(tc.wantErr == nil && !strings.Contains(err.Error(), errText)) {
					t.Fatalf("WriteChunk = (skipped %v, %v); want (skipped false, an error wrapping %v, or naming %q)", skip, err, tc.wantErr, errText)
				}
			}
			if !reflect.DeepEqual(ch, coretype.Chunk{}) {
				t.Errorf("WriteChunk returned %+v; want the zero Chunk", ch)
			}
			if after != before {
				t.Errorf("store holds %+v; want %+v (nothing written: no chunk row, FTS row, vector or summary job)", after, before)
			}
		})
	}
}

// chunkWriteTC is the write of a chunk over items under testModelVec,
// built from their texts as read: the IDs and texts in order, the
// chunk text their join.
func chunkWriteTC(items ...coretype.Item) ChunkWrite {
	w := ChunkWrite{
		Source: string(items[0].Source), Scope: items[0].Scope,
		TSStart: items[0].Timestamp, TSEnd: items[len(items)-1].Timestamp,
		ModelID: testModelVec, Vector: mkVec(0, 1),
	}
	for _, it := range items {
		w.ConstituentItemIDs = append(w.ConstituentItemIDs, it.ID)
		w.ConstituentTexts = append(w.ConstituentTexts, it.Text)
	}
	w.ChunkText = strings.Join(w.ConstituentTexts, "\n")
	return w
}

// TestVectorWrites_GateRefusalWinsOverSkip writes, with an entry gone
// since its text was read, one item vector (WriteEmbedding of a deleted
// item) and one chunk (WriteChunk with a deleted constituent) while a
// gate refuses the write: an upgrade in progress, a model that is not the
// active one, no active model. Each write returns the gate's error, not a
// skip, so the caller holds or retries the row and reads the entry again
// then; nothing is written.
func TestVectorWrites_GateRefusalWinsOverSkip(t *testing.T) {
	for _, tc := range []struct {
		name  string
		gate  func(t *testing.T, s *Store)
		model string // the model the writes are made under
		want  error
	}{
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
	} {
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
