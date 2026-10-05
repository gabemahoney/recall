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
//     insert and every chunk already dissolved;
//   - ThreadKeyHasReply tolerating stored metadata that is not JSON.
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
	"reflect"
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
	key := testkit.ContractMessageID(n)
	_, err := s.InsertConnectorItem(context.Background(), store.ConnectorItemInsert{
		Item: coretype.Item{
			Source: testkit.ContractInstance, ExternalID: rkExt(n), Scope: testkit.ContractConversationNative,
			Timestamp: rkAt(n), Author: testkit.ContractPosterID, Text: testkit.ContractMessageTextOther,
			MetadataJSON: keyedMeta(t, key),
		},
		ConversationRef:  testkit.ContractConversationRef,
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
// fails with the regroup's error, the root is not stored, and both
// chunks are whole again, whichever the regroup reached first.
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
