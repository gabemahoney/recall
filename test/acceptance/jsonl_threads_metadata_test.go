package acceptance

// JSONL threads and source-neutral metadata end to end (Epic 9 AC 6,
// SR-4.5): the main JSONL fixture loaded in-process through the cycle
// runner and core sink (testkit Options.JSONL, with the fake chunker),
// its queues drained with the fakes (Handle.JSONL.DrainQueues), then:
//
//   - thread grouping: the fixture thread's root and reply share one
//     chunk by thread key, and non-thread messages posted right before
//     the root and right after the reply, chunked in the same drain,
//     are not absorbed into it;
//   - late root: before the late-root reply script the root has no
//     thread key and shares a chunk with its non-thread neighbours;
//     after the append and a cycle it carries its key and that chunk
//     is gone, and after a drain it shares a chunk with exactly its
//     reply while its former neighbours regroup without it;
//   - root after its replies: two replies (one older than the root)
//     appended and chunked together before their root; when the root
//     arrives it is keyed with its own ID, the replies' chunk is
//     dissolved, and after a drain the three share one chunk, with the
//     same keys a root-first thread gets;
//   - a thread chunk already written is not reopened by a later reply
//     (the chunker's covered-items rule, as for legacy chunks);
//   - filters: --filter on each neutral key (conversation name, kind,
//     thread key, mentioned poster ID, author name at ingest), with
//     each value the fixture holds and as a bare key, returns exactly
//     the fixture items the constants imply, through core.Query.
//
// Every expected item is resolved through testkit constants. Not here:
// legacy chunking (the existing chunking acceptance tests, unchanged),
// the fixture inventory and append-script end states
// (jsonl_connector_test.go, whose jsonlWantHealthOK this file uses),
// and the core-level key, filter and re-key rules
// (internal/core/connector_threads_test.go).

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/testkit"
)

// jtLoad loads the main fixture (one cycle) with the fake chunker.
func jtLoad(t *testing.T) (*testkit.Handle, *testkit.JSONLHarness) {
	t.Helper()
	h := testkit.Load(t, testkit.Options{
		JSONL:   &testkit.JSONLOptions{},
		Chunker: &testkit.ChunkerOptions{Kind: testkit.LLMFake},
	})
	return h, h.JSONL
}

func jtItem(t *testing.T, j *testkit.JSONLHarness, conv, msg string) coretype.Item {
	t.Helper()
	it, ok := j.Item(t, conv, msg)
	if !ok {
		t.Fatalf("item %s is not stored", testkit.JSONLExternalID(conv, msg))
	}
	return it
}

// jtChunk returns the chunk holding a message (nil when it is in none)
// and its constituents' external IDs, in chunk order.
func jtChunk(t *testing.T, h *testkit.Handle, j *testkit.JSONLHarness, conv, msg string) (*coretype.Chunk, []string) {
	t.Helper()
	ctx := context.Background()
	it := jtItem(t, j, conv, msg)
	m, err := h.Store.ChunksForItems(ctx, []int64{it.ID})
	if err != nil {
		t.Fatalf("ChunksForItems: %v", err)
	}
	c := m[it.ID]
	if c == nil {
		return nil, nil
	}
	items, err := h.Store.ItemsByIDs(ctx, c.ConstituentItemIDs)
	if err != nil {
		t.Fatalf("ItemsByIDs: %v", err)
	}
	var out []string
	for _, id := range c.ConstituentItemIDs {
		out = append(out, items[id].ExternalID)
	}
	return c, out
}

// jtExts composes one conversation's external IDs, in the given order.
func jtExts(conv string, msgs ...string) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, testkit.JSONLExternalID(conv, m))
	}
	return out
}

// jtThreadKey returns a message's thread key and whether it has one.
func jtThreadKey(t *testing.T, j *testkit.JSONLHarness, conv, msg string) (any, bool) {
	t.Helper()
	it := jtItem(t, j, conv, msg)
	var m map[string]any
	if err := json.Unmarshal([]byte(it.MetadataJSON), &m); err != nil {
		t.Fatalf("item %s metadata: %v", it.ExternalID, err)
	}
	v, ok := m[coretype.MetaThreadKey]
	return v, ok
}

// TestJSONLThreads_FixtureThreadGroupsByThreadKey: the fixture
// thread (its root keyed by its reply in the load cycle) with a
// non-thread message appended a minute before the root and one a
// minute after the reply, by the root's author and the reply's, so
// only the thread wall can keep them apart. Chunked in one drain, the
// thread is exactly one chunk and neither neighbour is absorbed into
// it.
func TestJSONLThreads_FixtureThreadGroupsByThreadKey(t *testing.T) {
	t.Parallel()
	h, j := jtLoad(t)
	conv, root, reply := testkit.JSONLChannelTwo, testkit.JSONLMsgThreadRoot, testkit.JSONLMsgThreadReply
	before := testkit.JSONLMessage(conv, testkit.JSONLScratchMessageID(1), testkit.JSONLBotTwo, 6, testkit.JSONLTextFailure)
	after := testkit.JSONLMessage(conv, testkit.JSONLScratchMessageID(2), testkit.JSONLHuman, 9, testkit.JSONLTextFailure)
	j.Append(t, before, after)
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	jsonlWantHealthOK(t, j)
	j.DrainQueues(t)

	want := jtExts(conv, root, reply)
	for _, msg := range []string{root, reply} {
		if _, got := jtChunk(t, h, j, conv, msg); !reflect.DeepEqual(got, want) {
			t.Errorf("chunk of %s = %v, want exactly the thread %v", msg, got, want)
		}
	}
	// The neighbours may chunk with each other (the chunker groups the
	// items no chunk covers yet, the conversation flow around the
	// thread), never with a thread item.
	for _, msg := range []string{before.ID, after.ID} {
		_, got := jtChunk(t, h, j, conv, msg)
		for _, ext := range got {
			if ext == want[0] || ext == want[1] {
				t.Errorf("the non-thread message %s is in chunk %v with the thread, want it outside", msg, got)
			}
		}
	}
}

// TestJSONLThreads_LateRootRegroupsWithItsReply is Epic 9 AC 6's late
// root: the chunk composition changes, not just the queued work.
func TestJSONLThreads_LateRootRegroupsWithItsReply(t *testing.T) {
	t.Parallel()
	h, j := jtLoad(t)
	j.DrainQueues(t)
	conv, root, reply := testkit.JSONLChannelOne, testkit.JSONLMsgLateRoot, testkit.JSONLMsgLateRootReply
	neighbours := jtExts(conv, testkit.JSONLMsgBotOneNoName, testkit.JSONLMsgHumanMention,
		testkit.JSONLMsgAuthorOnly, testkit.JSONLMsgEdited)

	if k, ok := jtThreadKey(t, j, conv, root); ok {
		t.Fatalf("before its reply the root has thread key %v, want none", k)
	}
	oldChunk, got := jtChunk(t, h, j, conv, root)
	if want := append(append([]string(nil), neighbours...), testkit.JSONLExternalID(conv, root)); !reflect.DeepEqual(got, want) {
		t.Fatalf("before its reply the root's chunk = %v, want it with its non-thread neighbours %v", got, want)
	}

	j.AppendScript(t, testkit.JSONLScriptLateRootReply)
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	jsonlWantHealthOK(t, j)
	if k, _ := jtThreadKey(t, j, conv, root); k != root {
		t.Errorf("after its reply the root's thread key = %v, want its own ID %s", k, root)
	}
	if k, _ := jtThreadKey(t, j, conv, reply); k != root {
		t.Errorf("the reply's thread key = %v, want the root's ID %s", k, root)
	}
	if m, err := h.Store.ChunksByIDs(context.Background(), []int64{oldChunk.ID}); err != nil || m[oldChunk.ID] != nil {
		t.Errorf("the root's old chunk %d is still stored (err %v), want it dissolved by the re-key", oldChunk.ID, err)
	}

	j.DrainQueues(t)
	if _, got := jtChunk(t, h, j, conv, root); !reflect.DeepEqual(got, jtExts(conv, root, reply)) {
		t.Errorf("after the drain the root's chunk = %v, want exactly the root and its reply", got)
	}
	if _, got := jtChunk(t, h, j, conv, testkit.JSONLMsgEdited); !reflect.DeepEqual(got, neighbours) {
		t.Errorf("after the drain the former neighbours' chunk = %v, want %v without the thread", got, neighbours)
	}
}

// TestJSONLThreads_RootAfterItsChunkedRepliesJoinsTheirChunk is the
// reply-first order of a thread: its replies, one a minute older than
// the root and one a minute newer, are appended, cycled and chunked
// together first; then the root is appended. The chunk composition
// changes, not just the queued work.
func TestJSONLThreads_RootAfterItsChunkedRepliesJoinsTheirChunk(t *testing.T) {
	t.Parallel()
	h, j := jtLoad(t)
	j.DrainQueues(t)
	conv := testkit.JSONLChannelTwo
	rootID := testkit.JSONLScratchMessageID(1)
	root := testkit.JSONLMessage(conv, rootID, testkit.JSONLBotTwo, 21, testkit.JSONLTextThreadRoot)
	older := testkit.JSONLMessage(conv, testkit.JSONLScratchMessageID(2), testkit.JSONLHuman, 20, testkit.JSONLTextThreadReply)
	newer := testkit.JSONLMessage(conv, testkit.JSONLScratchMessageID(3), testkit.JSONLHuman, 22, testkit.JSONLTextThreadReply)
	older.ThreadRoot, newer.ThreadRoot = rootID, rootID
	cycle := func(recs ...testkit.JSONLRecord) {
		t.Helper()
		j.Append(t, recs...)
		j.Clock.Advance(time.Minute)
		j.Cycle(t)
		jsonlWantHealthOK(t, j)
	}

	cycle(older, newer)
	j.DrainQueues(t)
	repliesChunk, got := jtChunk(t, h, j, conv, older.ID)
	if want := jtExts(conv, older.ID, newer.ID); !reflect.DeepEqual(got, want) {
		t.Fatalf("before their root the replies' chunk = %v, want %v", got, want)
	}

	cycle(root)
	for _, msg := range []string{rootID, older.ID, newer.ID} {
		if k, _ := jtThreadKey(t, j, conv, msg); k != rootID {
			t.Errorf("%s thread key = %v, want the root's ID %s, as a root-first thread has", msg, k, rootID)
		}
	}
	if m, err := h.Store.ChunksByIDs(context.Background(), []int64{repliesChunk.ID}); err != nil || m[repliesChunk.ID] != nil {
		t.Errorf("the replies' chunk %d is still stored (err %v), want it dissolved by the root's insert", repliesChunk.ID, err)
	}

	j.DrainQueues(t)
	want := jtExts(conv, older.ID, rootID, newer.ID)
	for _, msg := range []string{rootID, older.ID, newer.ID} {
		if _, got := jtChunk(t, h, j, conv, msg); !reflect.DeepEqual(got, want) {
			t.Errorf("after the drain the chunk of %s = %v, want the whole thread %v", msg, got, want)
		}
	}
}

// TestJSONLThreads_WrittenThreadChunkIsNotReopenedByALaterReply pins
// the chunker's covered-items rule for threads: the fixture thread's
// chunk, written in the load drain, keeps exactly its root and first
// reply after a second reply arrives and is drained. The second reply
// is keyed with the root's ID but stays outside that chunk.
func TestJSONLThreads_WrittenThreadChunkIsNotReopenedByALaterReply(t *testing.T) {
	t.Parallel()
	h, j := jtLoad(t)
	j.DrainQueues(t)
	conv, root := testkit.JSONLChannelTwo, testkit.JSONLMsgThreadRoot
	thread := jtExts(conv, root, testkit.JSONLMsgThreadReply)
	written, got := jtChunk(t, h, j, conv, root)
	if !reflect.DeepEqual(got, thread) {
		t.Fatalf("precondition: the thread's chunk = %v, want %v", got, thread)
	}

	late := testkit.JSONLMessage(conv, testkit.JSONLScratchMessageID(1), testkit.JSONLBotTwo, 9, testkit.JSONLTextThreadReply)
	late.ThreadRoot = root
	j.Append(t, late)
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	jsonlWantHealthOK(t, j)
	j.DrainQueues(t)

	if k, _ := jtThreadKey(t, j, conv, late.ID); k != root {
		t.Errorf("the later reply's thread key = %v, want the root's ID %s", k, root)
	}
	if c, got := jtChunk(t, h, j, conv, root); c == nil || c.ID != written.ID || !reflect.DeepEqual(got, thread) {
		t.Errorf("the thread's chunk after a later reply = %v %v, want chunk %d with %v unchanged", c, got, written.ID, thread)
	}
	_, got = jtChunk(t, h, j, conv, late.ID)
	for _, ext := range got {
		if ext == thread[0] || ext == thread[1] {
			t.Errorf("the later reply is in chunk %v with the written thread, want it outside", got)
		}
	}
}

// jtExpectedMeta derives each stored fixture item's neutral metadata
// values from the constants: external ID -> key -> values (one, or
// the mentioned poster IDs). Deleted messages are left out; an absent
// value has no entry.
func jtExpectedMeta(t *testing.T, j *testkit.JSONLHarness) map[string]map[string][]string {
	t.Helper()
	deleted := map[string]bool{}
	for _, r := range testkit.JSONLMainRecords {
		if r.Kind == jsonl.KindDelete {
			deleted[r.ID] = true
		}
	}
	isRoot := map[string]bool{}
	for _, e := range testkit.JSONLExpectedItems {
		if e.ThreadRoot != "" {
			isRoot[e.ThreadRoot] = true
		}
	}
	convs := map[string]testkit.JSONLConversationExpectation{}
	for _, c := range testkit.JSONLExpectedConversations {
		convs[c.ID] = c
	}
	out := map[string]map[string][]string{}
	for _, e := range testkit.JSONLExpectedItems {
		if deleted[e.ID] {
			continue
		}
		c := convs[e.Conversation]
		vals := map[string][]string{coretype.MetaConversationKind: {string(c.Kind)}}
		if c.Name != "" {
			vals[coretype.MetaConversationName] = []string{c.Name}
		}
		switch {
		case e.ThreadRoot != "":
			vals[coretype.MetaThreadKey] = []string{e.ThreadRoot}
		case isRoot[e.ID]:
			vals[coretype.MetaThreadKey] = []string{e.ID}
		}
		for _, native := range e.Mentions {
			pid, err := j.Instance().PosterID(native)
			if err != nil {
				t.Fatalf("PosterID(%s): %v", native, err)
			}
			vals[coretype.MetaMentions] = append(vals[coretype.MetaMentions], pid)
		}
		if e.AuthorName != "" {
			vals[coretype.MetaAuthorName] = []string{e.AuthorName}
		}
		out[testkit.JSONLExternalID(e.Conversation, e.ID)] = vals
	}
	return out
}

// TestJSONLMetadata_FilterOnEachNeutralKey: for each neutral key, every
// value the fixture holds selects exactly the items holding it, and the
// bare key exactly the items holding any value.
func TestJSONLMetadata_FilterOnEachNeutralKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h, j := jtLoad(t)
	j.DrainQueues(t)
	extByID := map[int64]string{}
	for ext, it := range j.Items(t) {
		extByID[it.ID] = ext
	}
	expected := jtExpectedMeta(t, j)

	run := func(t *testing.T, pair core.KV, want []string) {
		t.Helper()
		f, err := core.NewFilter(core.FilterSpec{Source: j.InstanceName, Pairs: []core.KV{pair}})
		if err != nil {
			t.Fatalf("NewFilter: %v", err)
		}
		envs, err := core.Query(ctx, h.Store, core.QueryRequest{Filter: f, K: 100}, testkit.OpenVisibility)
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		var got []string
		for _, env := range envs {
			got = append(got, extByID[env.Constituents[0].ItemID])
		}
		sort.Strings(got)
		sort.Strings(want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("--filter %s (value %q, set %v) = %v, want %v", pair.Key, pair.Value, pair.ValueSet, got, want)
		}
	}

	for _, key := range []string{
		coretype.MetaConversationName, coretype.MetaConversationKind, coretype.MetaThreadKey,
		coretype.MetaMentions, coretype.MetaAuthorName,
	} {
		t.Run(key, func(t *testing.T) {
			byValue := map[string][]string{}
			var holders []string
			for ext, vals := range expected {
				if len(vals[key]) == 0 {
					continue
				}
				holders = append(holders, ext)
				for _, v := range vals[key] {
					byValue[v] = append(byValue[v], ext)
				}
			}
			if len(byValue) == 0 {
				t.Fatalf("the fixture holds no value under %s", key)
			}
			for v, want := range byValue {
				run(t, core.KV{Key: key, Value: v, ValueSet: true}, want)
			}
			run(t, core.KV{Key: key}, holders)
		})
	}
}
