package store_test

// Scope: the store side of thread keys (SR-4.5, thread_keys.go),
// through the path the connector message path takes: InsertConnectorItem
// with ConnectorItemInsert.ThreadRoot (late-root re-key) or
// RegroupThreadKey (root stored after its replies) set.
//
//   - late-root dissolution: every chunk holding the root goes, with
//     its FTS row and its vectors under every model; a chunk not
//     holding the root is kept; the root's own FTS row and item vector
//     are kept; the one re-chunk row names the root and is stamped with
//     EnqueuedAt;
//   - the roots the store leaves alone that the connector path cannot
//     produce: an item with no conversation kind (not a connector
//     item), and metadata that is a JSON list or not JSON at all;
//   - one transaction: a ThreadRoot missing its external ID or key
//     fails the insert, and the reply is not stored either;
//   - root-after-replies regroup: exactly the chunks holding a stored
//     reply of the root's key in its (source, scope) go, whole; chunks
//     of another thread, another scope or another source are kept; the
//     replies' metadata, FTS rows and item vectors are kept; no pending
//     row is written; a failure while dissolving rolls back the root's
//     insert, every chunk already dissolved and the generation's advance;
//   - the thread grouping generation (b.4xb): per (source, scope), it
//     counts the regroups that found a stored reply, and a root with no
//     reply or a late-root re-key leaves it alone. WriteChunk's use of it
//     is internal/store/write_text_check_test.go's;
//   - ThreadKeyHasReply tolerating stored metadata that is not JSON;
//   - migration 011's thread-key index (items_by_thread_key): both
//     thread-key lookups, read from thread_keys.go itself, are one
//     search of the index on (source, scope, key), also after ANALYZE
//     over a populated conversation; ThreadKeyHasReply answers as the
//     pre-011 statement (bound JSON path, no index) does, for a reply,
//     an item with no thread key, metadata that is not JSON or not an
//     object, and another conversation or instance; and items whose
//     metadata is not JSON (outside the partial index) are inserted,
//     updated in and out of it and deleted, with the index consistent.
//
// Not here (internal/core/connector_threads_test.go, through
// ApplyMessage): the thread keys the message path decides, with
// ThreadKeyHasReply's conversation and instance bounds and no time
// bound; when the message path asks for a regroup; and the late-root
// rules a reply exercises: the key recorded with every other key kept,
// one re-chunk row, text, annotations and raw hash unchanged, no edit
// or embed work, and nothing re-keyed for a root already keyed or not
// stored. The regrouped chunk itself is asserted end to end in
// test/acceptance/jsonl_threads_metadata_test.go. seedConversation and
// must come from connector_store_test.go.

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// rkAt is the time of message n: n minutes after ContractEpoch.
func rkAt(n int) time.Time { return testkit.ContractEpoch.Add(time.Duration(n) * time.Minute) }

// rkExt is the external ID of message n of the primary conversation.
func rkExt(n int) string {
	return testkit.FakeExternalID(testkit.ContractConversationNative, testkit.ContractMessageID(n))
}

// rkMeta renders metadata from Go values.
func rkMeta(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	must(t, err, "marshal metadata")
	return string(raw)
}

// connectorMeta is an unkeyed connector item's metadata.
func connectorMeta(t *testing.T) string {
	return rkMeta(t, map[string]any{coretype.MetaConversationKind: string(ingest.ConversationPublicChannel)})
}

// rkItem stores message n of the primary conversation.
func rkItem(t *testing.T, s *store.Store, n int, metadata, text string) coretype.Item {
	t.Helper()
	return rkItemIn(t, s, testkit.ContractInstance, testkit.ContractConversationNative, n, metadata, text)
}

// rkItemIn stores message n of conversation scope under source.
func rkItemIn(t *testing.T, s *store.Store, source, scope string, n int, metadata, text string) coretype.Item {
	t.Helper()
	it, err := s.InsertItem(context.Background(), coretype.Item{
		Source: source, ExternalID: testkit.FakeExternalID(scope, testkit.ContractMessageID(n)), Scope: scope,
		Timestamp: rkAt(n), Author: testkit.ContractPosterID, Text: text, MetadataJSON: metadata,
	})
	must(t, err, "InsertItem")
	return it
}

// keyedMeta is a connector item's metadata with thread key key.
func keyedMeta(t *testing.T, key string) string {
	return rkMeta(t, map[string]any{
		coretype.MetaConversationKind: string(ingest.ConversationPublicChannel),
		coretype.MetaThreadKey:        key,
	})
}

// insertReply stores message n of the primary conversation as a
// connector item naming root as its thread root, with no pending rows
// of its own, so every pending row comes from the re-key.
func insertReply(s *store.Store, n int, root store.ThreadRootRekey) error {
	_, err := s.InsertConnectorItem(context.Background(), store.ConnectorItemInsert{
		Item: coretype.Item{
			Source: testkit.ContractInstance, ExternalID: rkExt(n), Scope: testkit.ContractConversationNative,
			Timestamp: rkAt(n), Author: testkit.ContractPosterID, Text: testkit.ContractMessageTextOther,
		},
		ConversationRef: testkit.ContractConversationRef,
		RawTextHash:     core.RawTextHash(testkit.ContractMessageTextOther),
		Posters:         []string{testkit.ContractPosterID},
		ThreadRoot:      &root,
	})
	return err
}

// insertRoot stores message n of the primary conversation as a
// connector item keyed with its own ID, the root of stored replies
// (RegroupThreadKey set), with no pending rows of its own, so any
// pending row would come from the regroup.
func insertRoot(t *testing.T, s *store.Store, n int) error {
	return insertRootIn(t, s, testkit.ContractInstance, testkit.ContractConversationNative, n)
}

// insertRootIn is insertRoot for message n of conversation scope under
// source, which it stores first (an upsert).
func insertRootIn(t *testing.T, s *store.Store, source, scope string, n int) error {
	ctx := context.Background()
	must(t, s.UpsertConversation(ctx, store.ConversationDescriptor{
		Instance: source, NativeID: scope, Kind: string(ingest.ConversationPublicChannel),
	}), "UpsertConversation")
	key := testkit.ContractMessageID(n)
	_, err := s.InsertConnectorItem(ctx, store.ConnectorItemInsert{
		Item: coretype.Item{
			Source: source, ExternalID: testkit.FakeExternalID(scope, key), Scope: scope,
			Timestamp: rkAt(n), Author: testkit.ContractPosterID, Text: testkit.ContractMessageTextOther,
			MetadataJSON: keyedMeta(t, key),
		},
		ConversationRef:  source + ":" + scope,
		RawTextHash:      core.RawTextHash(testkit.ContractMessageTextOther),
		Posters:          []string{testkit.ContractPosterID},
		RegroupThreadKey: key,
	})
	return err
}

func rkMetadata(t *testing.T, s *store.Store, ext string) string {
	t.Helper()
	it, err := s.LookupItemByExternalID(context.Background(), testkit.ContractInstance, ext)
	must(t, err, "LookupItemByExternalID")
	return it.MetadataJSON
}

// chunkLeft reports what is left of a chunk: its row, its FTS row
// count and whether a chunk vector under any model remains.
func chunkLeft(t *testing.T, s *store.Store, id int64) (row bool, fts int, vec bool) {
	t.Helper()
	ctx := context.Background()
	m, err := s.ChunksByIDs(ctx, []int64{id})
	must(t, err, "ChunksByIDs")
	must(t, s.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM search_fts WHERE rowid = ?`, -id).Scan(&fts), "count chunk FTS rows")
	vec, err = s.HasEmbedding(ctx, store.EmbeddingKindChunk, id)
	must(t, err, "HasEmbedding")
	return m[id] != nil, fts, vec
}

func TestInsertConnectorItem_LateRootDissolvesOnlyTheRootsChunks(t *testing.T) {
	ctx := context.Background()
	s := testkit.OpenEmptyStore(t).Store
	seedConversation(t, s)
	other := testkit.ContractMessageTextOther
	prev := rkItem(t, s, 1, connectorMeta(t), other)
	root := rkItem(t, s, 2, connectorMeta(t), testkit.ContractMessageText)
	next := rkItem(t, s, 3, connectorMeta(t), other)
	far1, far2 := rkItem(t, s, 4, connectorMeta(t), other), rkItem(t, s, 5, connectorMeta(t), other)
	testkit.SeedItemEmbedding(t, s, root)
	holding := []coretype.Chunk{testkit.SeedChunk(t, s, prev, root), testkit.SeedChunk(t, s, root, next)}
	kept := testkit.SeedChunk(t, s, far1, far2)
	lexical := func() []int64 {
		hits, err := s.LexicalSearch(ctx, testkit.ContractTextTokenOriginal, store.ListFilter{Source: testkit.ContractInstance}, 0)
		must(t, err, "LexicalSearch")
		var ids []int64
		for _, h := range hits {
			ids = append(ids, h.Item.ID)
		}
		return ids
	}
	if got := lexical(); !reflect.DeepEqual(got, []int64{root.ID}) {
		t.Fatalf("precondition: lexical hits %v, want only the root %d", got, root.ID)
	}

	enqueuedAt := rkAt(9)
	must(t, insertReply(s, 6, store.ThreadRootRekey{ExternalID: root.ExternalID, ThreadKey: testkit.ContractMessageID(2), EnqueuedAt: enqueuedAt}),
		"InsertConnectorItem")

	var meta map[string]any
	must(t, json.Unmarshal([]byte(rkMetadata(t, s, root.ExternalID)), &meta), "decode root metadata")
	if got := meta[coretype.MetaThreadKey]; got != testkit.ContractMessageID(2) {
		t.Fatalf("root thread key = %v, want %s: the re-key did not run", got, testkit.ContractMessageID(2))
	}
	for _, ch := range holding {
		if row, fts, vec := chunkLeft(t, s, ch.ID); row || fts != 0 || vec {
			t.Errorf("chunk %d holding the root: row %v, FTS rows %d, a vector under some model %v; want all gone", ch.ID, row, fts, vec)
		}
	}
	if row, fts, vec := chunkLeft(t, s, kept.ID); !row || fts != 1 || !vec {
		t.Errorf("chunk %d not holding the root: row %v, FTS rows %d, a vector %v; want it kept whole", kept.ID, row, fts, vec)
	}
	if got := lexical(); !reflect.DeepEqual(got, []int64{root.ID}) {
		t.Errorf("lexical hits %v, want the root's own FTS row kept", got)
	}
	if ok, err := s.HasEmbedding(ctx, store.EmbeddingKindItem, root.ID); err != nil || !ok {
		t.Errorf("root item vector present = %v (%v), want kept", ok, err)
	}
	if n := testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, root.ExternalID); n != 1 {
		t.Errorf("re-chunk rows naming the root = %d, want 1", n)
	}
	row, ok, err := s.ClaimPending(ctx, coretype.PendingChunk, nil)
	if err != nil || !ok || !row.EnqueuedAt.Equal(enqueuedAt) {
		t.Errorf("re-chunk row = %+v (ok %v, err %v), want it enqueued at %v", row, ok, err, enqueuedAt)
	}
}

// TestInsertConnectorItem_LateRootLeavesAloneWhatIsNotAnUnkeyedConnectorItem:
// the reply is stored, and the named item's metadata, its chunk and
// the queue are untouched.
func TestInsertConnectorItem_LateRootLeavesAloneWhatIsNotAnUnkeyedConnectorItem(t *testing.T) {
	cases := []struct {
		name     string
		metadata func(t *testing.T) string
	}{
		{"an item with no conversation kind (not a connector item)", func(t *testing.T) string {
			return rkMeta(t, map[string]any{coretype.MetaConversationName: testkit.ContractConversationName})
		}},
		{"metadata that is a JSON list", func(t *testing.T) string {
			return rkMeta(t, []string{coretype.MetaConversationKind})
		}},
		{"metadata that is not JSON", func(*testing.T) string { return testkit.ContractMessageText }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := testkit.OpenEmptyStore(t).Store
			seedConversation(t, s)
			a := rkItem(t, s, 1, tc.metadata(t), testkit.ContractMessageText)
			b := rkItem(t, s, 2, connectorMeta(t), testkit.ContractMessageTextOther)
			ch := testkit.SeedChunk(t, s, a, b)

			must(t, insertReply(s, 3, store.ThreadRootRekey{ExternalID: a.ExternalID, ThreadKey: testkit.ContractMessageID(1)}),
				"InsertConnectorItem")

			if got := rkMetadata(t, s, a.ExternalID); got != a.MetadataJSON {
				t.Errorf("metadata = %q, want unchanged %q", got, a.MetadataJSON)
			}
			if row, fts, vec := chunkLeft(t, s, ch.ID); !row || fts != 1 || !vec {
				t.Errorf("chunk %d: row %v, FTS rows %d, a vector %v; want it kept whole", ch.ID, row, fts, vec)
			}
			if c, err := s.CountPending(ctx, coretype.PendingChunk); err != nil || c.Pending != 0 {
				t.Errorf("re-chunk rows = %+v (%v), want none", c, err)
			}
		})
	}
}

// TestInsertConnectorItem_InvalidThreadRootFailsTheWholeInsert: the
// re-key runs in the reply's transaction, so its error rolls the reply
// back too.
func TestInsertConnectorItem_InvalidThreadRootFailsTheWholeInsert(t *testing.T) {
	cases := []struct {
		name string
		root store.ThreadRootRekey
	}{
		{"no external ID", store.ThreadRootRekey{ThreadKey: testkit.ContractMessageID(1)}},
		{"no thread key", store.ThreadRootRekey{ExternalID: rkExt(1)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := testkit.OpenEmptyStore(t).Store
			seedConversation(t, s)
			root := rkItem(t, s, 1, connectorMeta(t), testkit.ContractMessageText)

			if err := insertReply(s, 2, tc.root); err == nil || !strings.Contains(err.Error(), "required") {
				t.Fatalf("InsertConnectorItem err = %v, want a required-field error", err)
			}
			if _, err := s.LookupItemByExternalID(context.Background(), testkit.ContractInstance, rkExt(2)); err == nil {
				t.Errorf("the reply is stored, want the insert rolled back")
			}
			if got := rkMetadata(t, s, root.ExternalID); got != root.MetadataJSON {
				t.Errorf("root metadata = %q, want unchanged %q", got, root.MetadataJSON)
			}
		})
	}
}

// regroupFixture stores, around a root to come (message rootN of the
// primary conversation), two replies naming it (one older than the
// root), a non-thread item, a thread of another root, and items keyed
// with the root's ID in another conversation and under another
// instance, each pair in a seeded chunk:
//
//   - holding[0] = [non-thread, older reply], holding[1] = [reply, the
//     other thread's first item]: each holds a reply, so each goes;
//   - kept: the other thread's chunk, the other conversation's chunk
//     and the other instance's chunk.
//
// The replies alone carry testkit.ContractMessageText, so a lexical
// search for its token finds exactly their item FTS rows. Both replies
// have an item vector.
func regroupFixture(t *testing.T, s *store.Store, rootN int) (replies []coretype.Item, holding, kept []coretype.Chunk) {
	t.Helper()
	seedConversation(t, s)
	key, otherKey := testkit.ContractMessageID(rootN), testkit.ContractMessageID(rootN+10)
	text, other := testkit.ContractMessageText, testkit.ContractMessageTextOther
	plain := rkItem(t, s, rootN-2, connectorMeta(t), other)
	older := rkItem(t, s, rootN-1, keyedMeta(t, key), text)
	newer := rkItem(t, s, rootN+1, keyedMeta(t, key), text)
	theirs1 := rkItem(t, s, rootN+2, keyedMeta(t, otherKey), other)
	theirs2 := rkItem(t, s, rootN+3, keyedMeta(t, otherKey), other)
	theirs3 := rkItem(t, s, rootN+4, keyedMeta(t, otherKey), other)
	conv := testkit.ContractConversationNativeOther
	inConv := []coretype.Item{
		rkItemIn(t, s, testkit.ContractInstance, conv, rootN+1, keyedMeta(t, key), other),
		rkItemIn(t, s, testkit.ContractInstance, conv, rootN+2, keyedMeta(t, key), other),
	}
	inInstance := []coretype.Item{
		rkItemIn(t, s, testkit.ContractInstanceOther, testkit.ContractConversationNative, rootN+1, keyedMeta(t, key), other),
		rkItemIn(t, s, testkit.ContractInstanceOther, testkit.ContractConversationNative, rootN+2, keyedMeta(t, key), other),
	}
	replies = []coretype.Item{older, newer}
	for _, r := range replies {
		testkit.SeedItemEmbedding(t, s, r)
	}
	holding = []coretype.Chunk{testkit.SeedChunk(t, s, plain, older), testkit.SeedChunk(t, s, newer, theirs1)}
	kept = []coretype.Chunk{
		testkit.SeedChunk(t, s, theirs2, theirs3),
		testkit.SeedChunk(t, s, inConv...),
		testkit.SeedChunk(t, s, inInstance...),
	}
	return replies, holding, kept
}

// lexicalIDs returns the item IDs a lexical search for the replies'
// token finds in the primary instance.
func lexicalIDs(t *testing.T, s *store.Store) []int64 {
	t.Helper()
	hits, err := s.LexicalSearch(context.Background(), testkit.ContractTextTokenOriginal, store.ListFilter{Source: testkit.ContractInstance}, 0)
	must(t, err, "LexicalSearch")
	var ids []int64
	for _, h := range hits {
		ids = append(ids, h.Item.ID)
	}
	return ids
}

func TestInsertConnectorItem_RootAfterRepliesDissolvesOnlyTheirChunks(t *testing.T) {
	ctx := context.Background()
	s := testkit.OpenEmptyStore(t).Store
	const rootN = 3
	replies, holding, kept := regroupFixture(t, s, rootN)
	wantLexical := lexicalIDs(t, s)
	if len(wantLexical) != len(replies) {
		t.Fatalf("precondition: lexical hits %v, want the %d replies", wantLexical, len(replies))
	}

	must(t, insertRoot(t, s, rootN), "InsertConnectorItem")

	for _, ch := range holding {
		if row, fts, vec := chunkLeft(t, s, ch.ID); row || fts != 0 || vec {
			t.Errorf("chunk %d holding a reply: row %v, FTS rows %d, a vector under some model %v; want all gone", ch.ID, row, fts, vec)
		}
	}
	for _, ch := range kept {
		if row, fts, vec := chunkLeft(t, s, ch.ID); !row || fts != 1 || !vec {
			t.Errorf("chunk %d (%s/%s) holding no reply of this thread: row %v, FTS rows %d, a vector %v; want it kept whole",
				ch.ID, ch.Source, ch.Scope, row, fts, vec)
		}
	}
	for _, r := range replies {
		if got := rkMetadata(t, s, r.ExternalID); got != r.MetadataJSON {
			t.Errorf("reply %s metadata = %q, want unchanged %q", r.ExternalID, got, r.MetadataJSON)
		}
		if ok, err := s.HasEmbedding(ctx, store.EmbeddingKindItem, r.ID); err != nil || !ok {
			t.Errorf("reply %s item vector present = %v (%v), want kept", r.ExternalID, ok, err)
		}
	}
	if got := lexicalIDs(t, s); !reflect.DeepEqual(got, wantLexical) {
		t.Errorf("lexical hits %v, want the replies' own FTS rows kept: %v", got, wantLexical)
	}
	for _, kind := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed, coretype.PendingEditPropagate} {
		if c, err := s.CountPending(ctx, kind); err != nil || c.Pending != 0 {
			t.Errorf("%s rows = %+v (%v), want none: the regroup writes no pending row", kind, c, err)
		}
	}
}

// TestInsertConnectorItem_RegroupFailureRollsBackTheInsert: a trigger
// refuses to delete the second chunk holding a reply, after its FTS
// row and vectors are deleted in the transaction. The root's insert
// fails with the regroup's error, the root is not stored, both chunks
// are whole again, whichever the regroup reached first, and the
// conversation's thread grouping generation is still 0.
func TestInsertConnectorItem_RegroupFailureRollsBackTheInsert(t *testing.T) {
	ctx := context.Background()
	s := testkit.OpenEmptyStore(t).Store
	const rootN = 3
	_, holding, _ := regroupFixture(t, s, rootN)
	if _, err := s.DB().ExecContext(ctx, fmt.Sprintf(
		`CREATE TRIGGER regroup_block_chunk_delete BEFORE DELETE ON chunks
		 WHEN OLD.id = %d BEGIN SELECT RAISE(ABORT, 'blocked'); END`, holding[1].ID)); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	err := insertRoot(t, s, rootN)
	if err == nil || !strings.Contains(err.Error(), "store.regroupThread") {
		t.Fatalf("InsertConnectorItem err = %v, want the regroup's error", err)
	}
	if _, err := s.LookupItemByExternalID(ctx, testkit.ContractInstance, rkExt(rootN)); err == nil {
		t.Errorf("the root is stored, want the insert rolled back")
	}
	for _, ch := range holding {
		if row, fts, vec := chunkLeft(t, s, ch.ID); !row || fts != 1 || !vec {
			t.Errorf("chunk %d: row %v, FTS rows %d, a vector %v; want it whole again after the rollback", ch.ID, row, fts, vec)
		}
	}
	if gen, err := s.ThreadGroupingGeneration(ctx, testkit.ContractInstance, testkit.ContractConversationNative); err != nil || gen != 0 {
		t.Errorf("thread grouping generation = %d, %v; want 0, the regroup's advance rolled back", gen, err)
	}
}

// TestThreadGroupingGeneration_CountsRegroupsThatFindReplies steps one
// store through the inserts that touch thread keys. A (source, scope)'s
// thread grouping generation is 0 until a root stored after its replies
// regroups a thread there, and each such regroup raises it by one.
// Nothing else moves it: a root with no stored reply, a late-root
// re-key, or a regroup in another conversation or under another
// instance, each of which has a generation of its own.
func TestThreadGroupingGeneration_CountsRegroupsThatFindReplies(t *testing.T) {
	ctx := context.Background()
	s := testkit.OpenEmptyStore(t).Store
	seedConversation(t, s)
	inst, conv := testkit.ContractInstance, testkit.ContractConversationNative
	instOther, convOther := testkit.ContractInstanceOther, testkit.ContractConversationNativeOther
	key := testkit.ContractMessageID
	other := testkit.ContractMessageTextOther
	rkItem(t, s, 2, keyedMeta(t, key(1)), other) // a reply of root 1
	rkItem(t, s, 4, keyedMeta(t, key(3)), other) // a reply of root 3
	late := rkItem(t, s, 5, connectorMeta(t), other)
	rkItemIn(t, s, inst, convOther, 2, keyedMeta(t, key(1)), other)
	rkItemIn(t, s, instOther, conv, 2, keyedMeta(t, key(1)), other)

	steps := []struct {
		name string
		do   func(t *testing.T)
		want [3]int64 // the primary conversation's, the other conversation's, the other instance's
	}{
		{"no regroup yet", func(*testing.T) {}, [3]int64{0, 0, 0}},
		{"a root stored after its reply", func(t *testing.T) {
			must(t, insertRoot(t, s, 1), "insert root 1")
		}, [3]int64{1, 0, 0}},
		{"a late root re-keyed by its first reply", func(t *testing.T) {
			must(t, insertReply(s, 6, store.ThreadRootRekey{ExternalID: late.ExternalID, ThreadKey: key(5)}), "insert the late root's reply")
			if got := rkMetadata(t, s, late.ExternalID); got == late.MetadataJSON {
				t.Fatalf("premise: the late root's metadata %q is unchanged; want it re-keyed", got)
			}
		}, [3]int64{1, 0, 0}},
		{"a root with no stored reply", func(t *testing.T) {
			must(t, insertRoot(t, s, 7), "insert root 7")
		}, [3]int64{1, 0, 0}},
		{"the root of another thread stored after its reply", func(t *testing.T) {
			must(t, insertRoot(t, s, 3), "insert root 3")
		}, [3]int64{2, 0, 0}},
		{"a root stored after its reply in another conversation", func(t *testing.T) {
			must(t, insertRootIn(t, s, inst, convOther, 1), "insert root 1 in the other conversation")
		}, [3]int64{2, 1, 0}},
		{"a root stored after its reply under another instance", func(t *testing.T) {
			must(t, insertRootIn(t, s, instOther, conv, 1), "insert root 1 under the other instance")
		}, [3]int64{2, 1, 1}},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			st.do(t)
			var got [3]int64
			for i, at := range [][2]string{{inst, conv}, {inst, convOther}, {instOther, conv}} {
				gen, err := s.ThreadGroupingGeneration(ctx, at[0], at[1])
				must(t, err, "ThreadGroupingGeneration")
				got[i] = gen
			}
			if got != st.want {
				t.Fatalf("generations (this conversation, another conversation, another instance) = %v; want %v", got, st.want)
			}
		})
	}
}

// TestThreadKeyHasReply_IgnoresMetadataThatIsNotJSON: a stored item
// whose metadata is not JSON neither matches nor fails the lookup,
// which would stop the conversation's ingest.
func TestThreadKeyHasReply_IgnoresMetadataThatIsNotJSON(t *testing.T) {
	s := testkit.OpenEmptyStore(t).Store
	rkItem(t, s, 2, testkit.ContractMessageText, testkit.ContractMessageText)
	got, err := s.ThreadKeyHasReply(context.Background(), testkit.ContractInstance, testkit.ContractConversationNative,
		testkit.ContractMessageID(1))
	if err != nil || got {
		t.Fatalf("ThreadKeyHasReply = %v, %v; want false, nil", got, err)
	}
}

// ---------------------------------------------------------------------
// Migration 011: the thread-key index (items_by_thread_key).
// ---------------------------------------------------------------------

// tkIndex is the partial expression index migration 011 adds.
const tkIndex = "items_by_thread_key"

// tkStatements returns the SQL text of the two thread-key lookups as
// thread_keys.go spells them, read from the source file so the plan
// test pins the statements the store runs, not a copy that could
// drift: ThreadKeyHasReply's QueryRowContext statement and
// regroupThreadTx's QueryContext statement. Each must be a constant
// expression of string literals, package constants of thread_keys.go
// and coretype.MetaThreadKey; anything else fails the test, naming the
// expression.
func tkStatements(t *testing.T) map[string]string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "thread_keys.go", nil, parser.SkipObjectResolution)
	must(t, err, "parse thread_keys.go")
	consts := map[string]ast.Expr{}
	for _, d := range f.Decls {
		if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.CONST {
			for _, sp := range g.Specs {
				vs := sp.(*ast.ValueSpec)
				for i, n := range vs.Names {
					if i < len(vs.Values) {
						consts[n.Name] = vs.Values[i]
					}
				}
			}
		}
	}
	selectors := map[string]string{"coretype.MetaThreadKey": coretype.MetaThreadKey}
	var eval func(e ast.Expr) (string, error)
	eval = func(e ast.Expr) (string, error) {
		switch x := e.(type) {
		case *ast.BasicLit:
			if x.Kind == token.STRING {
				return strconv.Unquote(x.Value)
			}
		case *ast.ParenExpr:
			return eval(x.X)
		case *ast.BinaryExpr:
			if x.Op == token.ADD {
				l, err := eval(x.X)
				if err != nil {
					return "", err
				}
				r, err := eval(x.Y)
				return l + r, err
			}
		case *ast.Ident:
			if v, ok := consts[x.Name]; ok {
				return eval(v)
			}
		case *ast.SelectorExpr:
			if pkg, ok := x.X.(*ast.Ident); ok {
				if v, ok := selectors[pkg.Name+"."+x.Sel.Name]; ok {
					return v, nil
				}
			}
		}
		return "", fmt.Errorf("not a constant string expression at %s", fset.Position(e.Pos()))
	}
	want := map[string]string{"ThreadKeyHasReply": "QueryRowContext", "regroupThreadTx": "QueryContext"}
	out := map[string]string{}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || want[fn.Name.Name] == "" {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) < 2 {
				return true
			}
			if sel, ok := call.Fun.(*ast.SelectorExpr); !ok || sel.Sel.Name != want[fn.Name.Name] {
				return true
			}
			if _, done := out[fn.Name.Name]; done {
				t.Fatalf("%s makes more than one %s call; tkStatements cannot tell which is the thread-key lookup", fn.Name.Name, want[fn.Name.Name])
			}
			q, err := eval(call.Args[1])
			if err != nil {
				t.Fatalf("%s statement: %v", fn.Name.Name, err)
			}
			out[fn.Name.Name] = q
			return true
		})
	}
	for name, method := range want {
		if out[name] == "" {
			t.Fatalf("thread_keys.go: no %s call found in %s", method, name)
		}
	}
	return out
}

// tkPlan returns the EXPLAIN QUERY PLAN detail lines of query, with a
// placeholder value bound to each parameter.
func tkPlan(t *testing.T, s *store.Store, query string) []string {
	t.Helper()
	args := make([]any, strings.Count(query, "?"))
	for i := range args {
		args[i] = testkit.ContractMessageNative
	}
	rows, err := s.DB().QueryContext(context.Background(), "EXPLAIN QUERY PLAN "+query, args...)
	must(t, err, "EXPLAIN QUERY PLAN")
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		must(t, rows.Scan(&id, &parent, &notUsed, &detail), "scan plan row")
		plan = append(plan, detail)
	}
	must(t, rows.Err(), "plan rows")
	return plan
}

// tkPopulate stores n items in the primary conversation: every fifth a
// reply keyed with message 1's ID, every seventh metadata that is not
// JSON, the rest unkeyed connector items.
func tkPopulate(t *testing.T, s *store.Store, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		meta := connectorMeta(t)
		switch {
		case i%5 == 0:
			meta = keyedMeta(t, testkit.ContractMessageID(1))
		case i%7 == 0:
			meta = testkit.ContractMessageText
		}
		rkItem(t, s, i+1, meta, testkit.ContractMessageTextOther)
	}
}

// TestThreadKeyLookups_SearchTheThreadKeyIndex pins both thread-key
// lookups to migration 011's index (the 011 header's unenforced
// constraint): each statement's plan is exactly one search of
// items_by_thread_key with source, scope and the key all bound, and
// items is never scanned. A statement that binds the JSON path or
// drops the json_valid guard still answers, but searches only the
// (source, scope) prefix of another index and reads every item of the
// conversation. Checked on a fresh store and after ANALYZE over a
// populated conversation, so statistics do not move the plan.
func TestThreadKeyLookups_SearchTheThreadKeyIndex(t *testing.T) {
	stmts := tkStatements(t)
	stores := []struct {
		name  string
		setup func(t *testing.T, s *store.Store)
	}{
		{"fresh store", func(*testing.T, *store.Store) {}},
		{"after ANALYZE over a populated conversation", func(t *testing.T, s *store.Store) {
			tkPopulate(t, s, 60)
			_, err := s.DB().ExecContext(context.Background(), "ANALYZE")
			must(t, err, "ANALYZE")
		}},
	}
	want := "SEARCH items USING INDEX " + tkIndex + " (source=? AND scope=? AND <expr>=?)"
	wantCovering := "SEARCH items USING COVERING INDEX " + tkIndex + " (source=? AND scope=? AND <expr>=?)"
	for _, st := range stores {
		s := testkit.OpenEmptyStore(t).Store
		st.setup(t, s)
		for _, name := range []string{"ThreadKeyHasReply", "regroupThreadTx"} {
			t.Run(st.name+"/"+name, func(t *testing.T) {
				plan := tkPlan(t, s, stmts[name])
				if len(plan) != 1 || (plan[0] != want && plan[0] != wantCovering) {
					t.Fatalf("plan of %s = %q, want exactly [%q]\nstatement: %s", name, plan, want, stmts[name])
				}
			})
		}
	}
}

// TestThreadKeyHasReply_AnswersAsBeforeTheIndex: over one store holding
// every kind of item a conversation can hold, ThreadKeyHasReply gives
// the expected answer for each key, and the same answer as the pre-011
// statement (the JSON path bound as a parameter, the index not used).
func TestThreadKeyHasReply_AnswersAsBeforeTheIndex(t *testing.T) {
	ctx := context.Background()
	s := testkit.OpenEmptyStore(t).Store
	inst, conv := testkit.ContractInstance, testkit.ContractConversationNative
	key := testkit.ContractMessageID
	// Message n's metadata; message 1 is the root the reply names.
	rkItem(t, s, 2, keyedMeta(t, key(1)), testkit.ContractMessageTextOther)        // a reply of root 1
	rkItem(t, s, 3, connectorMeta(t), testkit.ContractMessageTextOther)            // no thread key
	rkItem(t, s, 4, testkit.ContractMessageText, testkit.ContractMessageTextOther) // not JSON
	rkItem(t, s, 5, rkMeta(t, []string{key(6)}), testkit.ContractMessageTextOther) // a JSON list
	rkItem(t, s, 7, rkMeta(t, key(8)), testkit.ContractMessageTextOther)           // a JSON string
	rkItemIn(t, s, inst, testkit.ContractConversationNativeOther, 10, keyedMeta(t, key(9)), testkit.ContractMessageTextOther)
	rkItemIn(t, s, testkit.ContractInstanceOther, conv, 12, keyedMeta(t, key(11)), testkit.ContractMessageTextOther)

	cases := []struct {
		name string
		key  string
		want bool
	}{
		{"a stored reply carries the key", key(1), true},
		{"an item with no thread key is no reply of itself", key(3), false},
		{"metadata that is not JSON matches nothing", key(4), false},
		{"a JSON list naming the key is no thread key", key(6), false},
		{"a JSON string equal to the key is no thread key", key(8), false},
		{"a reply in another conversation does not count", key(9), false},
		{"a reply in another instance does not count", key(11), false},
		{"a key no item carries", key(13), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.ThreadKeyHasReply(ctx, inst, conv, tc.key)
			must(t, err, "ThreadKeyHasReply")
			var one int
			err = s.DB().QueryRowContext(ctx, `
				SELECT COUNT(*) FROM items NOT INDEXED
				WHERE source = ? AND scope = ?
				  AND json_valid(metadata_json)
				  AND json_extract(metadata_json, ?) = ?`,
				inst, conv, "$."+coretype.MetaThreadKey, tc.key).Scan(&one)
			must(t, err, "pre-011 statement")
			if got != tc.want || got != (one > 0) {
				t.Fatalf("ThreadKeyHasReply(%s) = %v; want %v, and the pre-011 statement finds %d items", tc.key, got, tc.want, one)
			}
		})
	}
}

// TestThreadKeyIndex_MetadataThatIsNotJSONStaysOutOfIt: an item whose
// metadata is not JSON is outside the partial index, and every write
// that crosses the index's WHERE succeeds and keeps it consistent:
// insert, update to a keyed object (now found), update back to text
// that is not JSON (no longer found), and delete. PRAGMA
// integrity_check, which compares every index entry with its row, stays
// ok after each step.
func TestThreadKeyIndex_MetadataThatIsNotJSONStaysOutOfIt(t *testing.T) {
	ctx := context.Background()
	s := testkit.OpenEmptyStore(t).Store
	inst, conv, key := testkit.ContractInstance, testkit.ContractConversationNative, testkit.ContractMessageID(1)
	var id int64
	steps := []struct {
		name  string
		do    func(t *testing.T)
		found bool
	}{
		{"insert with metadata that is not JSON", func(t *testing.T) {
			id = rkItem(t, s, 2, testkit.ContractMessageText, testkit.ContractMessageTextOther).ID
		}, false},
		{"update to a keyed object", func(t *testing.T) {
			_, err := s.DB().ExecContext(ctx, `UPDATE items SET metadata_json = ? WHERE id = ?`, keyedMeta(t, key), id)
			must(t, err, "UPDATE to keyed metadata")
		}, true},
		{"update back to text that is not JSON", func(t *testing.T) {
			_, err := s.DB().ExecContext(ctx, `UPDATE items SET metadata_json = ? WHERE id = ?`, testkit.ContractMessageText, id)
			must(t, err, "UPDATE to text")
		}, false},
		{"delete", func(t *testing.T) {
			must(t, s.PropagateDelete(ctx, store.DeletePropagation{ItemID: id}), "PropagateDelete")
		}, false},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			st.do(t)
			got, err := s.ThreadKeyHasReply(ctx, inst, conv, key)
			if err != nil || got != st.found {
				t.Fatalf("ThreadKeyHasReply = %v, %v; want %v, nil", got, err, st.found)
			}
			var check string
			must(t, s.DB().QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&check), "integrity_check")
			if check != "ok" {
				t.Fatalf("integrity_check = %q, want ok", check)
			}
		})
	}
}
