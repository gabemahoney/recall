package core_test

// Scope: the connector message path (ConnectorInstance.ApplyMessage,
// SR-4.2, SR-4.4, Epic 9 AC 5) through the real store: idempotent
// re-delivery, edits decided on the raw-text hash and their
// propagation, deletes and their propagation, re-delivery after a
// delete, the fetched count, the author name at ingest, and the ingest
// gate refusing before any write. Every case asserts persisted state
// (items, pending work, hash, fetched count), with propagation drained
// by the real edit and delete workers.
//
// Not here: store round-trips (internal/store/connector_store_test.go),
// the cycle runner (internal/connector/runner_test.go) and the poster
// rules, including which messages create posters
// (connector_posters_test.go, which also uses connectorInstance below).

import (
	"context"
	"errors"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// connectorInstance returns a rig and the primary instance with convs
// included.
func connectorInstance(t *testing.T, convs ...string) (*testkit.ConnectorRig, *core.ConnectorInstance) {
	t.Helper()
	rig := testkit.NewConnectorRig(t)
	ci := rig.Instance(t, testkit.ContractInstance)
	descs := make([]ingest.Conversation, 0, len(convs))
	for _, c := range convs {
		descs = append(descs, testkit.FakeConversation(c))
	}
	if err := ci.SyncConversations(context.Background(), descs); err != nil {
		t.Fatalf("SyncConversations: %v", err)
	}
	return rig, ci
}

// msgEnv is one conversation's message-path fixture.
type msgEnv struct {
	t   *testing.T
	rig *testkit.ConnectorRig
	ci  *core.ConnectorInstance
}

func newMsgEnv(t *testing.T) *msgEnv {
	rig, ci := connectorInstance(t, testkit.ContractConversationNative)
	return &msgEnv{t: t, rig: rig, ci: ci}
}

func (e *msgEnv) apply(m ingest.Message) core.MessageOutcome {
	e.t.Helper()
	out, err := e.ci.ApplyMessage(context.Background(), testkit.FakeExternalID(m.ConversationID, m.ID), m)
	if err != nil {
		e.t.Fatalf("ApplyMessage(%s %s): %v", m.Kind, m.ID, err)
	}
	return out
}

func (e *msgEnv) expect(m ingest.Message, want core.MessageOutcome) {
	e.t.Helper()
	if got := e.apply(m); got != want {
		e.t.Fatalf("ApplyMessage(%s %s) = %q, want %q", m.Kind, m.ID, got, want)
	}
}

func (e *msgEnv) pending(kind coretype.PendingKind) int {
	e.t.Helper()
	c, err := e.rig.Handle.Store.CountPending(context.Background(), kind)
	if err != nil {
		e.t.Fatalf("CountPending(%s): %v", kind, err)
	}
	return c.Pending + c.InProgress + c.Done + c.Failed
}

func (e *msgEnv) items() int64 {
	e.t.Helper()
	n, err := e.rig.Handle.Store.CountItems(context.Background(), store.ListFilter{Source: testkit.ContractInstance})
	if err != nil {
		e.t.Fatalf("CountItems: %v", err)
	}
	return n
}

func (e *msgEnv) fetched() int64 {
	e.t.Helper()
	st, err := e.ci.IngestState(context.Background(), testkit.ContractConversationNative)
	if err != nil {
		e.t.Fatalf("IngestState: %v", err)
	}
	return st.FetchedCount
}

func (e *msgEnv) data(msgID string) (store.ConnectorItem, error) {
	return e.rig.Handle.Store.LookupConnectorItem(context.Background(), testkit.ContractInstance,
		testkit.FakeExternalID(testkit.ContractConversationNative, msgID))
}

func (e *msgEnv) searchable(token string) int {
	e.t.Helper()
	hits, err := e.rig.Handle.Store.LexicalSearch(context.Background(), token, store.ListFilter{Source: testkit.ContractInstance}, 0)
	if err != nil {
		e.t.Fatalf("LexicalSearch: %v", err)
	}
	return len(hits)
}

func (e *msgEnv) drainEdits() {
	e.t.Helper()
	w, err := propagate.NewEditWorker(propagate.Options{Store: e.rig.Handle.Store})
	if err != nil {
		e.t.Fatalf("NewEditWorker: %v", err)
	}
	if _, err := w.Drain(context.Background()); err != nil {
		e.t.Fatalf("edit Drain: %v", err)
	}
}

func (e *msgEnv) drainDeletes() {
	e.t.Helper()
	w, err := propagate.NewDeleteWorker(propagate.Options{Store: e.rig.Handle.Store})
	if err != nil {
		e.t.Fatalf("NewDeleteWorker: %v", err)
	}
	if _, err := w.Drain(context.Background()); err != nil {
		e.t.Fatalf("delete Drain: %v", err)
	}
}

func original() ingest.Message {
	return testkit.FakeNewMessage(testkit.ContractConversationNative, testkit.ContractMessageNative,
		testkit.ContractPosterNative, testkit.ContractMessageText)
}

// TestApplyMessage_ReDeliveryIsIdempotent re-delivers a message whose
// searchable text differs from its raw text, so the stored hash must be
// the raw text's for the re-delivery to compare equal.
func TestApplyMessage_ReDeliveryIsIdempotent(t *testing.T) {
	e := newMsgEnv(t)
	m := original()
	m.SearchText = testkit.ContractMessageTextOther
	e.expect(m, core.MessageCreated)
	e.expect(m, core.MessageUnchanged)
	if d, err := e.data(testkit.ContractMessageNative); err != nil || d.RawTextHash != core.RawTextHash(m.Text) {
		t.Fatalf("stored hash = %q (err %v), want the raw text's hash", d.RawTextHash, err)
	}
	if e.items() != 1 || e.fetched() != 1 || e.pending(coretype.PendingEditPropagate) != 0 {
		t.Fatalf("after re-delivery: items %d, fetched %d, edit rows %d; want 1, 1, 0",
			e.items(), e.fetched(), e.pending(coretype.PendingEditPropagate))
	}
	for _, k := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
		if n := e.pending(k); n != 1 {
			t.Fatalf("%s rows = %d, want 1 (from the first delivery only)", k, n)
		}
	}
}

func TestApplyMessage_EditsAreDecidedOnTheRawTextHash(t *testing.T) {
	sameRawNewSearch := original()
	sameRawNewSearch.SearchText = testkit.ContractMessageTextEdited
	redeliveredEdited := original()
	redeliveredEdited.Text = testkit.ContractMessageTextEdited
	cases := []struct {
		name       string
		next       ingest.Message
		want       core.MessageOutcome
		wantEdits  int
		searchable string
	}{
		{"an edit with identical raw text enqueues nothing",
			testkit.FakeEditMessage(testkit.ContractConversationNative, testkit.ContractMessageNative, testkit.ContractMessageText),
			core.MessageUnchanged, 0, testkit.ContractTextTokenOriginal},
		{"identical raw text with a different search text enqueues nothing",
			sameRawNewSearch, core.MessageUnchanged, 0, testkit.ContractTextTokenOriginal},
		{"an edit with different raw text propagates once",
			testkit.FakeEditMessage(testkit.ContractConversationNative, testkit.ContractMessageNative, testkit.ContractMessageTextEdited),
			core.MessageEdited, 1, testkit.ContractTextTokenEdited},
		{"a re-delivered message with different raw text is an edit",
			redeliveredEdited, core.MessageEdited, 1, testkit.ContractTextTokenEdited},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newMsgEnv(t)
			e.expect(original(), core.MessageCreated)
			e.expect(tc.next, tc.want)
			if n := e.pending(coretype.PendingEditPropagate); n != tc.wantEdits {
				t.Fatalf("edit-propagate rows = %d, want %d", n, tc.wantEdits)
			}
			d, err := e.data(testkit.ContractMessageNative)
			if err != nil || d.RawTextHash != core.RawTextHash(tc.next.Text) {
				t.Fatalf("stored hash = %q (err %v), want the hash of the latest raw text", d.RawTextHash, err)
			}
			if tc.wantEdits == 1 {
				// The same edited text again before propagation adds
				// nothing.
				e.expect(tc.next, core.MessageUnchanged)
				if n := e.pending(coretype.PendingEditPropagate); n != 1 {
					t.Fatalf("edit-propagate rows after a repeat = %d, want 1", n)
				}
			}
			e.drainEdits()
			if e.searchable(tc.searchable) != 1 {
				t.Fatalf("after propagation %q is not searchable", tc.searchable)
			}
			if tc.wantEdits == 1 && e.searchable(testkit.ContractTextTokenOriginal) != 0 {
				t.Fatalf("after propagation the original text is still searchable")
			}
			if e.items() != 1 || e.fetched() != 1 {
				t.Fatalf("items %d, fetched %d; an edit must not add a message", e.items(), e.fetched())
			}
		})
	}
}

func TestApplyMessage_DeletePropagatesAndReDeliveryCreatesAnew(t *testing.T) {
	e := newMsgEnv(t)
	del := testkit.FakeDeleteMessage(testkit.ContractConversationNative, testkit.ContractMessageNative)
	e.expect(original(), core.MessageCreated)
	e.expect(del, core.MessageDeleted)
	e.expect(del, core.MessageUnchanged) // counted once
	if n := e.pending(coretype.PendingDeletePropagate); n != 1 {
		t.Fatalf("delete-propagate rows = %d, want 1", n)
	}
	if e.fetched() != 0 {
		t.Fatalf("fetched count after delete = %d, want 0", e.fetched())
	}

	e.drainDeletes()
	if _, err := e.data(testkit.ContractMessageNative); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("item after delete propagation: err = %v, want ErrNotFound", err)
	}
	if e.items() != 0 || e.searchable(testkit.ContractTextTokenOriginal) != 0 {
		t.Fatalf("after delete propagation: items %d, still searchable", e.items())
	}
	e.expect(del, core.MessageIgnored) // nothing left to delete

	// Re-delivered after its item was deleted: new again, exactly once.
	e.expect(original(), core.MessageCreated)
	e.expect(original(), core.MessageUnchanged)
	if e.items() != 1 || e.fetched() != 1 {
		t.Fatalf("after re-delivery: items %d, fetched %d; want 1 and 1", e.items(), e.fetched())
	}
}

func TestApplyMessage_EditOrDeleteOfAnUnknownMessageIsIgnored(t *testing.T) {
	cases := []struct {
		name string
		msg  ingest.Message
	}{
		{"edit", testkit.FakeEditMessage(testkit.ContractConversationNative, testkit.ContractMessageNative, testkit.ContractMessageTextEdited)},
		{"delete", testkit.FakeDeleteMessage(testkit.ContractConversationNative, testkit.ContractMessageNative)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newMsgEnv(t)
			e.expect(tc.msg, core.MessageIgnored)
			if e.items() != 0 || e.fetched() != 0 ||
				e.pending(coretype.PendingEditPropagate) != 0 || e.pending(coretype.PendingDeletePropagate) != 0 {
				t.Fatalf("an ignored %s wrote state", tc.name)
			}
		})
	}
}

// TestApplyMessage_FetchedCountMatchesStoredItems: the fetched count is
// the distinct messages fetched and not since seen deleted, thread
// replies included, and equals the stored item count once deletes are
// propagated.
func TestApplyMessage_FetchedCountMatchesStoredItems(t *testing.T) {
	e := newMsgEnv(t)
	conv, root := testkit.ContractConversationNative, testkit.ContractMessageID(1)
	reply := func(n int) ingest.Message {
		m := testkit.FakeNewMessage(conv, testkit.ContractMessageID(n), testkit.ContractPosterNativeOther, testkit.ContractMessageTextOther)
		m.ThreadRootID = root
		return m
	}
	steps := []struct {
		msg  ingest.Message
		want int64
	}{
		{testkit.FakeNewMessage(conv, root, testkit.ContractPosterNative, testkit.ContractMessageText), 1},
		{reply(2), 2},
		{reply(3), 3},
		{testkit.FakeNewMessage(conv, root, testkit.ContractPosterNative, testkit.ContractMessageText), 3}, // re-delivery
		{testkit.FakeEditMessage(conv, testkit.ContractMessageID(2), testkit.ContractMessageTextEdited), 3},
		{testkit.FakeDeleteMessage(conv, testkit.ContractMessageID(3)), 2},
		{testkit.FakeDeleteMessage(conv, testkit.ContractMessageID(3)), 2}, // repeated delete
	}
	for i, s := range steps {
		e.apply(s.msg)
		if got := e.fetched(); got != s.want {
			t.Fatalf("step %d (%s %s): fetched count %d, want %d", i+1, s.msg.Kind, s.msg.ID, got, s.want)
		}
	}
	e.drainEdits()
	e.drainDeletes()
	if e.items() != e.fetched() {
		t.Fatalf("stored items %d != fetched count %d", e.items(), e.fetched())
	}
}

func TestApplyMessage_AuthorNameAtIngestIsPersisted(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"carried name is stored", testkit.ContractNameAuthor, testkit.ContractNameAuthor},
		{"absent name stores none", "", ""},
		{"whitespace-only name stores none", testkit.ContractNameBlank, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newMsgEnv(t)
			m := original()
			m.AuthorName = tc.in
			e.expect(m, core.MessageCreated)
			d, err := e.data(testkit.ContractMessageNative)
			if err != nil || d.AuthorName != tc.want {
				t.Fatalf("author name at ingest = %q (err %v), want %q", d.AuthorName, err, tc.want)
			}
		})
	}
}

// TestApplyMessage_GateRefusesBeforeAnyWrite: during an upgrade window
// every message is refused with the ingest refusal, even one that would
// be a no-op re-delivery, and nothing is written.
func TestApplyMessage_GateRefusesBeforeAnyWrite(t *testing.T) {
	e := newMsgEnv(t)
	e.expect(original(), core.MessageCreated)
	e.rig.Gate.Close()

	other := testkit.FakeNewMessage(testkit.ContractConversationNative, testkit.ContractMessageID(2),
		testkit.ContractPosterNativeOther, testkit.ContractMessageTextOther)
	for _, m := range []ingest.Message{other, original()} {
		_, err := e.ci.ApplyMessage(context.Background(), testkit.FakeExternalID(m.ConversationID, m.ID), m)
		var refusal *core.IngestRefusalError
		if !errors.Is(err, core.ErrIngestRefused) || !errors.As(err, &refusal) || refusal.Reason != testkit.FakeIngestGateReason {
			t.Fatalf("ApplyMessage(%s) during the window: err = %v, want the ingest refusal", m.ID, err)
		}
	}
	if e.items() != 1 || e.fetched() != 1 {
		t.Fatalf("refused messages wrote: items %d, fetched %d", e.items(), e.fetched())
	}
	if _, ok, err := e.ci.Poster(context.Background(), testkit.ContractPosterNativeOther); err != nil || ok {
		t.Fatalf("a refused message created its author's poster (ok %v, err %v)", ok, err)
	}
}
