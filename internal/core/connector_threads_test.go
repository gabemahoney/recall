package core_test

// Scope: thread handling at the connector core, through the real store:
//
//   - the source-neutral metadata keys a new connector item records
//     (coretype.Meta*): each present, or absent rather than empty;
//     mentions as poster IDs, de-duplicated in first-seen order; the
//     author name trimmed and NFC; and later deliveries never
//     rewriting them;
//   - query and fetch return the conversation snapshot after later renames;
//   - thread keys: a reply, a root the connector reports, a message
//     that is neither, a root stored after its reply (also a reply
//     older than its root; conversation and instance bounds included),
//     and the same final keys for every arrival order of a thread;
//   - the late-root re-key a new reply makes inside its own insert:
//     the root's key recorded, its chunk dissolved, one re-chunk row
//     for it, its text, annotations and raw hash unchanged and no edit
//     or embed work; and the deliveries that re-key nothing (refused
//     by the gate, a re-delivered or edited reply, a second reply);
//   - a root stored after its replies, reported as a root or not:
//     the chunk holding its replies dissolved in its insert, a chunk
//     of other messages kept, and the replies not edited (metadata,
//     text, chunk and embed rows unchanged, no edit work);
//   - an invalid thread root refused as malformed before any write;
//   - the --filter rule for the mentions key (any element matches)
//     through core.Query, with the guard that every other key,
//     including a list under another key, matches as before.
//
// Not here: the store side of the re-key and of the regroup (full
// chunk dissolution with every model's vectors, the FTS rows and item
// vectors kept, the scope and source bounds of the regroup, the roots
// the connector path cannot produce, the transaction) in
// internal/store/thread_keys_test.go; the root found through the
// connector's own external-ID composition (internal/connector); the
// chunker's thread wall (internal/worker); the regrouped chunks
// themselves after a drain, and per-key filters over the JSONL fixture
// (test/acceptance/jsonl_threads_metadata_test.go). The msgEnv helpers
// come from connector_messages_test.go.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// threadAt is the time of message n: n minutes after ContractEpoch.
func threadAt(n int) time.Time {
	return testkit.ContractEpoch.Add(time.Duration(n) * time.Minute)
}

// threadMsg is message n of conv by the primary poster, posted at
// threadAt(n), replying to message root (0: no thread root).
func threadMsg(conv string, n, root int) ingest.Message {
	m := testkit.FakeNewMessage(conv, testkit.ContractMessageID(n), testkit.ContractPosterNative, testkit.ContractMessageText)
	m.Timestamp = threadAt(n)
	if root > 0 {
		m.ThreadRootID = testkit.ContractMessageID(root)
	}
	return m
}

// threadExt is the external ID of message n of conv.
func threadExt(conv string, n int) string {
	return testkit.FakeExternalID(conv, testkit.ContractMessageID(n))
}

// threadEnv is a msgEnv whose instance includes convs.
func threadEnv(t *testing.T, convs ...ingest.Conversation) *msgEnv {
	t.Helper()
	rig := testkit.NewConnectorRig(t)
	ci := rig.Instance(t, testkit.ContractInstance)
	if err := ci.SyncConversations(context.Background(), convs); err != nil {
		t.Fatalf("SyncConversations: %v", err)
	}
	return &msgEnv{t: t, rig: rig, ci: ci}
}

// stored reads a stored item of the instance, with its annotations.
func (e *msgEnv) stored(ext string) coretype.Item {
	e.t.Helper()
	list, err := e.rig.Handle.Store.ListItems(context.Background(),
		store.ListFilter{Source: testkit.ContractInstance, Limit: 1 << 20, WithAnnotations: true})
	if err != nil {
		e.t.Fatalf("ListItems: %v", err)
	}
	for _, it := range list {
		if it.ExternalID == ext {
			return it
		}
	}
	e.t.Fatalf("item %s is not stored", ext)
	return coretype.Item{}
}

// meta decodes a stored item's metadata.
func (e *msgEnv) meta(ext string) map[string]any {
	e.t.Helper()
	it := e.stored(ext)
	var m map[string]any
	if err := json.Unmarshal([]byte(it.MetadataJSON), &m); err != nil {
		e.t.Fatalf("item %s metadata %q: %v", ext, it.MetadataJSON, err)
	}
	return m
}

func posterIDOf(native string) string { return testkit.ContractInstance + ":" + native }

func TestConnectorMetadata_KeysAtIngest(t *testing.T) {
	conv := testkit.ContractConversationNative
	third := testkit.ContractPosterNativeThird
	named := ingest.Conversation{ID: conv, Kind: ingest.ConversationPrivateChannel, Name: testkit.ContractConversationName}
	dm := ingest.Conversation{ID: conv, Kind: ingest.ConversationDM}
	cases := []struct {
		name string
		conv ingest.Conversation
		set  func(*ingest.Message)
		want map[string]any
	}{
		{"every value known: name, kind, own key, mentions de-duplicated in first-seen order, NFC author name", named,
			func(m *ingest.Message) {
				m.ThreadRootID = m.ID
				m.MentionIDs = []string{third, testkit.ContractPosterNativeOther, third}
				m.AuthorName = testkit.ContractNameDecomposed
			},
			map[string]any{
				coretype.MetaConversationKind: string(ingest.ConversationPrivateChannel),
				coretype.MetaConversationName: testkit.ContractConversationName,
				coretype.MetaThreadKey:        testkit.ContractMessageNative,
				coretype.MetaMentions:         []any{posterIDOf(third), testkit.ContractPosterIDOther},
				coretype.MetaAuthorName:       testkit.ContractNameComposed,
			}},
		{"nothing optional known: the kind alone", testkit.FakeConversation(conv), nil,
			map[string]any{coretype.MetaConversationKind: string(ingest.ConversationPublicChannel)}},
		{"a whitespace-only author name and an empty mention list are absent, not empty", dm,
			func(m *ingest.Message) {
				m.AuthorName = testkit.ContractNameBlank
				m.MentionIDs = []string{}
			},
			map[string]any{coretype.MetaConversationKind: string(ingest.ConversationDM)}},
		{"a padded author name is recorded trimmed", testkit.FakeConversation(conv),
			func(m *ingest.Message) { m.AuthorName = testkit.ContractNameAPadded },
			map[string]any{
				coretype.MetaConversationKind: string(ingest.ConversationPublicChannel),
				coretype.MetaAuthorName:       testkit.ContractNameA,
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := threadEnv(t, tc.conv)
			m := original()
			if tc.set != nil {
				tc.set(&m)
			}
			e.expect(m, core.MessageCreated)
			if got := e.meta(threadExt(conv, 1)); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("metadata = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestConnectorMetadata_LaterDeliveriesDoNotRewriteIt: a re-delivery
// with another author name and mentions, then one with new raw text
// (an edit, propagated), leave the metadata as first written.
func TestConnectorMetadata_LaterDeliveriesDoNotRewriteIt(t *testing.T) {
	e := newMsgEnv(t)
	ext := threadExt(testkit.ContractConversationNative, 1)
	m := original()
	m.AuthorName = testkit.ContractNameA
	m.MentionIDs = []string{testkit.ContractPosterNativeOther}
	e.expect(m, core.MessageCreated)
	before := e.meta(ext)

	again := m
	again.AuthorName = testkit.ContractNameB
	again.MentionIDs = []string{testkit.ContractPosterNativeThird}
	e.expect(again, core.MessageUnchanged)
	again.Text = testkit.ContractMessageTextEdited
	e.expect(again, core.MessageEdited)
	e.drainEdits()
	if got := e.meta(ext); !reflect.DeepEqual(got, before) {
		t.Fatalf("metadata after re-delivery and edit = %v, want it unchanged: %v", got, before)
	}
}

func TestConnectorMetadata_QueryAndFetchSnapshots(t *testing.T) {
	conv := testkit.FakeConversation(testkit.ContractConversationNative)
	e := threadEnv(t, conv)
	e.expect(threadMsg(conv.ID, 1, 0), core.MessageCreated)
	conv.Name, conv.Kind = testkit.ContractConversationName, ingest.ConversationPrivateChannel
	if err := e.ci.UpsertConversation(t.Context(), conv); err != nil {
		t.Fatal(err)
	}
	e.expect(threadMsg(conv.ID, 2, 0), core.MessageCreated)
	conv.Name, conv.Kind = testkit.ContractNameB, ingest.ConversationGroupDM
	if err := e.ci.UpsertConversation(t.Context(), conv); err != nil {
		t.Fatal(err)
	}
	edit := threadMsg(conv.ID, 1, 0)
	e.expect(edit, core.MessageUnchanged)
	edit.Text = testkit.ContractMessageTextEdited
	e.expect(edit, core.MessageEdited)
	e.drainEdits()
	// An annotation is not an ingest snapshot, even when its key has the same name.
	old := e.stored(threadExt(conv.ID, 1))
	if _, err := e.rig.Handle.Store.AttachAnnotations(t.Context(), old.ID, nil, []store.AnnotationEntry{
		{Key: coretype.MetaConversationName, Value: testkit.ContractNameB},
		{Key: coretype.MetaConversationKind, Value: string(ingest.ConversationDM)},
	}); err != nil {
		t.Fatal(err)
	}
	filter, err := core.NewFilter(core.FilterSpec{Source: testkit.ContractInstance})
	if err != nil {
		t.Fatal(err)
	}
	page, err := core.QueryPage(t.Context(), e.rig.Handle.Store, core.PageRequest{Filter: filter, K: 2, KHasValue: true}, testkit.OpenVisibility)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Results) != 2 {
		t.Fatalf("results = %d, want 2", len(page.Results))
	}
	for i, want := range []struct{ name, kind string }{
		{testkit.ContractConversationName, string(ingest.ConversationPrivateChannel)},
		{"", string(ingest.ConversationPublicChannel)},
	} {
		env := page.Results[i]
		if env.ConversationName != want.name || env.ConversationKind != want.kind {
			t.Fatalf("query snapshot = %q/%q, want %+v", env.ConversationName, env.ConversationKind, want)
		}
		ids := []int64{env.Constituents[0].ItemID}
		got, err := core.Fetch(t.Context(), e.rig.Handle.Store, core.FetchRequest{IDs: &ids}, testkit.OpenVisibility)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Messages) != 1 || got.Messages[0].ConversationName != want.name || got.Messages[0].ConversationKind != want.kind {
			t.Fatalf("fetch snapshot = %+v, want %+v", got.Messages, want)
		}
	}
}

func TestThreadKeys(t *testing.T) {
	one, two := testkit.ContractConversationNative, testkit.ContractConversationNativeOther
	id := testkit.ContractMessageID
	reportedRoot := threadMsg(one, 1, 1)
	sameSecondReply := threadMsg(one, 2, 1)
	sameSecondReply.Timestamp = threadAt(1)
	cases := []struct {
		name  string
		steps []ingest.Message
		want  map[string]string // external ID -> thread key; "" for none
	}{
		{"neither a reply nor a root: no key",
			[]ingest.Message{threadMsg(one, 1, 0)},
			map[string]string{threadExt(one, 1): ""}},
		{"a root the connector reports keys itself",
			[]ingest.Message{reportedRoot},
			map[string]string{threadExt(one, 1): id(1)}},
		{"a reply whose root is not stored keys its root's ID",
			[]ingest.Message{threadMsg(one, 2, 1)},
			map[string]string{threadExt(one, 2): id(1)}},
		{"a stored root is keyed by its first reply",
			[]ingest.Message{threadMsg(one, 1, 0), threadMsg(one, 2, 1)},
			map[string]string{threadExt(one, 1): id(1), threadExt(one, 2): id(1)}},
		{"a root stored after its reply keys itself",
			[]ingest.Message{threadMsg(one, 2, 1), threadMsg(one, 1, 0)},
			map[string]string{threadExt(one, 1): id(1), threadExt(one, 2): id(1)}},
		{"a root stored after a reply in the same second keys itself",
			[]ingest.Message{sameSecondReply, threadMsg(one, 1, 0)},
			map[string]string{threadExt(one, 1): id(1), threadExt(one, 2): id(1)}},
		{"a root stored after a reply older than it keys itself",
			[]ingest.Message{threadMsg(one, 1, 2), threadMsg(one, 2, 0)},
			map[string]string{threadExt(one, 1): id(2), threadExt(one, 2): id(2)}},
		{"a reply in another conversation does not key a stored message",
			[]ingest.Message{threadMsg(one, 1, 0), threadMsg(two, 2, 1)},
			map[string]string{threadExt(one, 1): "", threadExt(two, 2): id(1)}},
		{"a reply in another conversation does not key a message stored after it",
			[]ingest.Message{threadMsg(two, 3, 2), threadMsg(one, 2, 0)},
			map[string]string{threadExt(two, 3): id(2), threadExt(one, 2): ""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := threadEnv(t, testkit.FakeConversation(one), testkit.FakeConversation(two))
			for _, m := range tc.steps {
				out, err := e.ci.ApplyMessage(context.Background(), testkit.FakeExternalID(m.ConversationID, m.ID), m)
				if err != nil || out != core.MessageCreated {
					t.Fatalf("ApplyMessage(%s) = %q, %v; want created", m.ID, out, err)
				}
			}
			for ext, want := range tc.want {
				got, has := e.meta(ext)[coretype.MetaThreadKey]
				if want == "" && has {
					t.Errorf("%s thread key = %v, want none", ext, got)
				}
				if want != "" && got != want {
					t.Errorf("%s thread key = %v (present %v), want %q", ext, got, has, want)
				}
			}
		})
	}
}

// TestThreadKeys_EveryArrivalOrderGivesTheSameKeys: a thread of a root
// (message 2, which the connector does not report as a root), a reply
// older than it (1) and a reply newer than it (3), and a non-thread
// message (4), applied in every order: the final keys are the same.
func TestThreadKeys_EveryArrivalOrderGivesTheSameKeys(t *testing.T) {
	conv := testkit.ContractConversationNative
	msgs := []ingest.Message{threadMsg(conv, 1, 2), threadMsg(conv, 2, 0), threadMsg(conv, 3, 2), threadMsg(conv, 4, 0)}
	roles := []string{"older reply", "root", "newer reply", "non-thread message"}
	root := testkit.ContractMessageID(2)
	want := map[string]any{threadExt(conv, 1): root, threadExt(conv, 2): root, threadExt(conv, 3): root}
	var permute func(order, rest []int)
	permute = func(order, rest []int) {
		if len(rest) == 0 {
			names := make([]string, len(order))
			for i, k := range order {
				names[i] = roles[k]
			}
			t.Run(strings.Join(names, ", then "), func(t *testing.T) {
				e := threadEnv(t, testkit.FakeConversation(conv))
				for _, k := range order {
					e.expect(msgs[k], core.MessageCreated)
				}
				got := map[string]any{}
				for n := 1; n <= len(msgs); n++ {
					if k, has := e.meta(threadExt(conv, n))[coretype.MetaThreadKey]; has {
						got[threadExt(conv, n)] = k
					}
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("thread keys = %v, want %v whatever the order", got, want)
				}
			})
			return
		}
		for i := range rest {
			next := append(append([]int(nil), rest[:i]...), rest[i+1:]...)
			permute(append(append([]int(nil), order...), rest[i]), next)
		}
	}
	permute(nil, []int{0, 1, 2, 3})
}

// TestThreadKeys_AnotherInstanceIsAnotherThread: two instances holding
// the same conversation and message IDs share the scope, not the
// source, so a reply in one never keys a message of the other, whether
// that message is stored before the reply or after it.
func TestThreadKeys_AnotherInstanceIsAnotherThread(t *testing.T) {
	conv := testkit.ContractConversationNative
	e := threadEnv(t, testkit.FakeConversation(conv))
	other := e.rig.Instance(t, testkit.ContractInstanceOther)
	if err := other.SyncConversations(context.Background(), []ingest.Conversation{testkit.FakeConversation(conv)}); err != nil {
		t.Fatalf("SyncConversations(%s): %v", testkit.ContractInstanceOther, err)
	}
	e.expect(threadMsg(conv, 1, 0), core.MessageCreated) // stored before the other instance's reply
	reply := threadMsg(conv, 2, 1)
	if out, err := other.ApplyMessage(context.Background(), threadExt(conv, 2), reply); err != nil || out != core.MessageCreated {
		t.Fatalf("%s reply = %q, %v; want created", testkit.ContractInstanceOther, out, err)
	}
	reply = threadMsg(conv, 4, 3)
	if out, err := other.ApplyMessage(context.Background(), threadExt(conv, 4), reply); err != nil || out != core.MessageCreated {
		t.Fatalf("%s reply = %q, %v; want created", testkit.ContractInstanceOther, out, err)
	}
	e.expect(threadMsg(conv, 3, 0), core.MessageCreated) // stored after the other instance's reply
	for _, n := range []int{1, 3} {
		if k, has := e.meta(threadExt(conv, n))[coretype.MetaThreadKey]; has {
			t.Errorf("%s message %d thread key = %v, want none", testkit.ContractInstance, n, k)
		}
	}
}

// Annotation values attached to a late root; synthetic, not corpus.
const (
	lateRootTag      = "late-root-tag"
	lateRootKey      = "late-root-key"
	lateRootKeyValue = "late-root-value"
)

// lateRootFixture stores messages, annotates message root and seeds a
// chunk over root and next, as the chunker would have grouped them
// before any reply named root.
func lateRootFixture(t *testing.T, e *msgEnv, msgs []ingest.Message, root, next int) (coretype.Item, coretype.Chunk) {
	t.Helper()
	conv := testkit.ContractConversationNative
	for _, m := range msgs {
		e.apply(m)
	}
	r, n := e.stored(threadExt(conv, root)), e.stored(threadExt(conv, next))
	if _, err := e.rig.Handle.Store.AttachAnnotations(context.Background(), r.ID,
		[]string{lateRootTag}, []store.AnnotationEntry{{Key: lateRootKey, Value: lateRootKeyValue}}); err != nil {
		t.Fatalf("AttachAnnotations: %v", err)
	}
	return e.stored(r.ExternalID), testkit.SeedChunk(t, e.rig.Handle.Store, r, n)
}

// chunkOf returns the ID of the chunk holding item id, or 0.
func (e *msgEnv) chunkOf(id int64) int64 {
	e.t.Helper()
	m, err := e.rig.Handle.Store.ChunksForItems(context.Background(), []int64{id})
	if err != nil {
		e.t.Fatalf("ChunksForItems: %v", err)
	}
	if c := m[id]; c != nil {
		return c.ID
	}
	return 0
}

// TestLateRoot_FirstReplyReKeysTheRootWithoutAnEdit: the root's key is
// recorded and every other metadata key kept; the chunk holding it is
// dissolved and one re-chunk row is queued for it; its text,
// annotations and connector data (raw hash) are unchanged; no edit or
// embed work is queued for it.
func TestLateRoot_FirstReplyReKeysTheRootWithoutAnEdit(t *testing.T) {
	conv := testkit.ContractConversationNative
	e := newMsgEnv(t)
	s := e.rig.Handle.Store
	root, _ := lateRootFixture(t, e, []ingest.Message{threadMsg(conv, 1, 0), threadMsg(conv, 2, 0)}, 1, 2)
	wantMeta := e.meta(root.ExternalID)
	if _, has := wantMeta[coretype.MetaThreadKey]; has {
		t.Fatalf("precondition: the root is keyed before any reply: %v", wantMeta)
	}
	wantMeta[coretype.MetaThreadKey] = testkit.ContractMessageID(1)
	dataBefore, err := e.data(testkit.ContractMessageID(1))
	if err != nil {
		t.Fatalf("LookupConnectorItem: %v", err)
	}
	chunkRows := testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, root.ExternalID)
	embedRows := testkit.PendingRowsFor(t, s, coretype.PendingEmbed, testkit.ContractInstance, root.ExternalID)

	e.expect(threadMsg(conv, 3, 1), core.MessageCreated)

	after := e.stored(root.ExternalID)
	if got := e.meta(root.ExternalID); !reflect.DeepEqual(got, wantMeta) {
		t.Errorf("root metadata = %v, want %v", got, wantMeta)
	}
	if after.Text != root.Text || !reflect.DeepEqual(after.Annotations, root.Annotations) {
		t.Errorf("root text %q annotations %+v; want unchanged %q %+v", after.Text, after.Annotations, root.Text, root.Annotations)
	}
	if d, err := e.data(testkit.ContractMessageID(1)); err != nil || d != dataBefore {
		t.Errorf("root connector data = %+v (%v), want unchanged %+v", d, err, dataBefore)
	}
	if c := e.chunkOf(root.ID); c != 0 {
		t.Errorf("root still in chunk %d, want its chunk dissolved", c)
	}
	if n := testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, root.ExternalID); n != chunkRows+1 {
		t.Errorf("re-chunk rows for the root = %d, want %d (exactly one more)", n, chunkRows+1)
	}
	if n := testkit.PendingRowsFor(t, s, coretype.PendingEmbed, testkit.ContractInstance, root.ExternalID); n != embedRows {
		t.Errorf("embed rows for the root = %d, want %d (none added)", n, embedRows)
	}
	if n := e.pending(coretype.PendingEditPropagate); n != 0 {
		t.Errorf("edit-propagate rows = %d, want 0: a late root is not an edit", n)
	}
}

// TestLateRoot_DeliveriesThatReKeyNothing: the root's metadata, its
// chunk and its re-chunk rows are unchanged after a reply the gate
// refuses, a reply re-delivered or edited (no insert), and a second
// reply to an already keyed root.
func TestLateRoot_DeliveriesThatReKeyNothing(t *testing.T) {
	conv := testkit.ContractConversationNative
	cases := []struct {
		name       string
		msgs       []ingest.Message
		root, next int
		rootKeyed  bool
		act        func(t *testing.T, e *msgEnv)
	}{
		{"a reply the gate refuses",
			[]ingest.Message{threadMsg(conv, 1, 0), threadMsg(conv, 2, 0)}, 1, 2, false,
			func(t *testing.T, e *msgEnv) {
				e.rig.Gate.Close()
				reply := threadMsg(conv, 3, 1)
				if _, err := e.ci.ApplyMessage(context.Background(), threadExt(conv, 3), reply); !errors.Is(err, core.ErrIngestRefused) {
					t.Fatalf("reply during the window: err = %v, want the ingest refusal", err)
				}
			}},
		// Message 3 was first stored with no thread root, so the root is
		// unkeyed; delivered again, then edited, now naming the root, it
		// is not inserted, so it re-keys nothing.
		{"a re-delivered or edited reply",
			[]ingest.Message{threadMsg(conv, 1, 0), threadMsg(conv, 2, 0), threadMsg(conv, 3, 0)}, 1, 2, false,
			func(t *testing.T, e *msgEnv) {
				e.expect(threadMsg(conv, 3, 1), core.MessageUnchanged)
				edited := threadMsg(conv, 3, 1)
				edited.Text = testkit.ContractMessageTextEdited
				e.expect(edited, core.MessageEdited)
				e.drainEdits()
			}},
		{"a second reply to a keyed root",
			[]ingest.Message{threadMsg(conv, 1, 0), threadMsg(conv, 2, 1)}, 1, 2, true,
			func(t *testing.T, e *msgEnv) { e.expect(threadMsg(conv, 3, 1), core.MessageCreated) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newMsgEnv(t)
			s := e.rig.Handle.Store
			root, ch := lateRootFixture(t, e, tc.msgs, tc.root, tc.next)
			before := e.meta(root.ExternalID)
			if _, has := before[coretype.MetaThreadKey]; has != tc.rootKeyed {
				t.Fatalf("precondition: root keyed = %v, want %v (%v)", has, tc.rootKeyed, before)
			}
			chunkRows := testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, root.ExternalID)

			tc.act(t, e)

			if got := e.meta(root.ExternalID); !reflect.DeepEqual(got, before) {
				t.Errorf("root metadata = %v, want unchanged %v", got, before)
			}
			if c := e.chunkOf(root.ID); c != ch.ID {
				t.Errorf("root chunk = %d, want chunk %d kept", c, ch.ID)
			}
			if n := testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, root.ExternalID); n != chunkRows {
				t.Errorf("re-chunk rows for the root = %d, want %d (none added)", n, chunkRows)
			}
		})
	}
}

// TestRootAfterReplies_DissolvesTheirChunkWithoutEditingThem: two
// replies to message 1 and two non-thread messages are stored and
// chunked pairwise, then the root arrives, reported as a root or not.
// In its insert the replies' chunk is dissolved, so the root's own
// re-chunk row regroups them with it; the other chunk is kept. The
// replies are not edited: metadata, text, chunk and embed rows as
// before, and no edit work.
func TestRootAfterReplies_DissolvesTheirChunkWithoutEditingThem(t *testing.T) {
	conv := testkit.ContractConversationNative
	reported := threadMsg(conv, 1, 1)
	for _, tc := range []struct {
		name string
		root ingest.Message
	}{
		{"a root the connector does not report", threadMsg(conv, 1, 0)},
		{"a root the connector reports", reported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newMsgEnv(t)
			s := e.rig.Handle.Store
			for _, m := range []ingest.Message{threadMsg(conv, 2, 1), threadMsg(conv, 3, 1), threadMsg(conv, 4, 0), threadMsg(conv, 5, 0)} {
				e.expect(m, core.MessageCreated)
			}
			stored := func(n int) coretype.Item { return e.stored(threadExt(conv, n)) }
			replies := []coretype.Item{stored(2), stored(3)}
			theirs := testkit.SeedChunk(t, s, replies...)
			others := testkit.SeedChunk(t, s, stored(4), stored(5))
			type rows struct{ chunk, embed int }
			before := map[string]rows{}
			for _, r := range replies {
				before[r.ExternalID] = rows{
					testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, r.ExternalID),
					testkit.PendingRowsFor(t, s, coretype.PendingEmbed, testkit.ContractInstance, r.ExternalID),
				}
			}

			e.expect(tc.root, core.MessageCreated)

			if c := e.chunkOf(replies[0].ID); c != 0 {
				t.Errorf("the replies are still in chunk %d, want chunk %d dissolved", c, theirs.ID)
			}
			if c := e.chunkOf(stored(4).ID); c != others.ID {
				t.Errorf("the non-thread messages' chunk = %d, want chunk %d kept", c, others.ID)
			}
			for _, r := range replies {
				after := e.stored(r.ExternalID)
				if after.MetadataJSON != r.MetadataJSON || after.Text != r.Text {
					t.Errorf("reply %s metadata %q text %q; want unchanged %q %q", r.ExternalID, after.MetadataJSON, after.Text, r.MetadataJSON, r.Text)
				}
				got := rows{
					testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, r.ExternalID),
					testkit.PendingRowsFor(t, s, coretype.PendingEmbed, testkit.ContractInstance, r.ExternalID),
				}
				if got != before[r.ExternalID] {
					t.Errorf("reply %s chunk/embed rows = %+v, want unchanged %+v", r.ExternalID, got, before[r.ExternalID])
				}
			}
			if n := testkit.PendingRowsFor(t, s, coretype.PendingChunk, testkit.ContractInstance, threadExt(conv, 1)); n != 1 {
				t.Errorf("re-chunk rows for the root = %d, want 1 (its own)", n)
			}
			if n := e.pending(coretype.PendingEditPropagate); n != 0 {
				t.Errorf("edit-propagate rows = %d, want 0: the replies are not edited", n)
			}
		})
	}
}

// TestApplyMessage_InvalidThreadRootIsMalformed: a thread root ID that
// is not a valid native ID is refused as malformed_source before any
// write: no item, no fetched count, no poster.
func TestApplyMessage_InvalidThreadRootIsMalformed(t *testing.T) {
	cases := []struct{ name, root string }{
		{"whitespace", testkit.ContractMessageID(2) + " " + testkit.ContractMessageID(3)},
		{"a control character", testkit.ContractMessageID(2) + "\n"},
		{"an invisible format character", "\u200b" + testkit.ContractMessageID(2)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newMsgEnv(t)
			m := original()
			m.ThreadRootID = tc.root
			_, err := e.ci.ApplyMessage(context.Background(), testkit.FakeExternalID(m.ConversationID, m.ID), m)
			var ce *ingest.Error
			if !errors.As(err, &ce) || ce.Class != ingest.ClassMalformedSource || !strings.Contains(ce.Detail, "thread root") {
				t.Fatalf("err = %v, want malformed_source naming the thread root", err)
			}
			if e.items() != 0 || e.fetched() != 0 {
				t.Fatalf("a refused message wrote: items %d, fetched %d", e.items(), e.fetched())
			}
			if ids, err := e.rig.Handle.Store.ListPosterIDs(context.Background(), testkit.ContractInstance); err != nil || len(ids) != 0 {
				t.Fatalf("posters = %v (%v), want none", ids, err)
			}
		})
	}
}

// TestFilter_MentionsMatchesAnyElementOnlyUnderItsKey drives --filter
// pairs through core.Query (browse) over connector items mentioning
// posters, an item holding the same list under another key and one
// holding a single poster ID as a string under the mentions key.
func TestFilter_MentionsMatchesAnyElementOnlyUnderItsKey(t *testing.T) {
	ctx := context.Background()
	conv := testkit.ContractConversationNative
	e := newMsgEnv(t)
	s := e.rig.Handle.Store
	other, third := testkit.ContractPosterIDOther, posterIDOf(testkit.ContractPosterNativeThird)
	for n, mentions := range map[int][]string{
		1: {testkit.ContractPosterNativeOther, testkit.ContractPosterNativeThird},
		2: {testkit.ContractPosterNativeThird},
		3: nil,
	} {
		m := threadMsg(conv, n, 0)
		m.MentionIDs = mentions
		e.expect(m, core.MessageCreated)
	}
	// otherListKey holds a list under a key that is not mentions.
	const otherListKey = "watchers"
	for n, meta := range map[int]map[string]any{
		4: {otherListKey: []string{other, third}},
		5: {coretype.MetaMentions: other},
	} {
		raw, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.InsertItem(ctx, coretype.Item{
			Source: testkit.ContractInstance, ExternalID: threadExt(conv, n), Scope: conv, Timestamp: threadAt(n),
			Author: testkit.ContractPosterID, Text: testkit.ContractMessageTextOther, MetadataJSON: string(raw),
		}); err != nil {
			t.Fatalf("InsertItem(%d): %v", n, err)
		}
	}
	numberOf := map[int64]int{}
	for n := 1; n <= 5; n++ {
		numberOf[e.stored(threadExt(conv, n)).ID] = n
	}
	listForm := fmt.Sprint([]any{other, third}) // a list's formatted form
	eq := func(k, v string) core.KV { return core.KV{Key: k, Value: v, ValueSet: true} }

	cases := []struct {
		name string
		pair core.KV
		want []int
	}{
		{"any element of a mentions list matches, as does a string under the key", eq(coretype.MetaMentions, other), []int{1, 5}},
		{"an element after the first matches", eq(coretype.MetaMentions, third), []int{1, 2}},
		{"a poster nobody mentions matches nothing", eq(coretype.MetaMentions, testkit.ContractPosterID), nil},
		{"a mentions list's formatted form does not match", eq(coretype.MetaMentions, listForm), nil},
		{"an empty value matches nothing", eq(coretype.MetaMentions, ""), nil},
		{"the bare key matches only items with mentions", core.KV{Key: coretype.MetaMentions}, []int{1, 2, 5}},
		{"a list under another key does not match by element", eq(otherListKey, other), nil},
		{"a list under another key matches its formatted form, as before", eq(otherListKey, listForm), []int{4}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, err := core.NewFilter(core.FilterSpec{Source: testkit.ContractInstance, Pairs: []core.KV{tc.pair}})
			if err != nil {
				t.Fatalf("NewFilter: %v", err)
			}
			envs, err := core.Query(ctx, s, core.QueryRequest{Filter: f, K: 100}, testkit.OpenVisibility)
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			var got []int
			for _, env := range envs {
				got = append(got, numberOf[env.Constituents[0].ItemID])
			}
			sort.Ints(got)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("filter %s=%q (value set %v) matched messages %v, want %v", tc.pair.Key, tc.pair.Value, tc.pair.ValueSet, got, tc.want)
			}
		})
	}
}
