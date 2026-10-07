package core_test

// Scope: the connector message path's render step (core.WithRenderer,
// ingest.MessageRenderer; SR-4.2, SR-5.5) through the real store, with
// testkit's scripted FakeRenderer: the step runs once for a new
// message and once for a raw-text change (the seam that re-renders a
// later source edit), and never for an unchanged re-delivery (so a
// rename of a mentioned poster, which only the step sees, is never an
// edit), an edit or delete of an unknown message, a delete, a message
// the ingest gate refuses or one core refuses before storing. The
// stored text is the rendered text, its hash the raw text's; an empty
// result stores the default text; a render error stores nothing. Every
// case asserts persisted state (stored text and hash, item, fetched
// and pending counts), with edits drained by the real edit worker.
//
// Not here: the message path without a render step
// (connector_messages_test.go, whose fixture has none and stores the
// default text), the runner handing a connector's render step to core
// and a render error's effect on a cycle
// (internal/connector/runner_render_test.go), and the Slack render
// step (internal/ingest/slack/slackconn).

import (
	"context"
	"errors"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/testkit"
)

// newRenderEnv is newMsgEnv with r as the instance's render step.
func newRenderEnv(t *testing.T, r ingest.MessageRenderer) *msgEnv {
	t.Helper()
	rig := testkit.NewConnectorRig(t)
	ci, err := rig.Core.Instance(testkit.ContractInstance, core.WithRenderer(r))
	if err != nil {
		t.Fatalf("Instance: %v", err)
	}
	conv := testkit.FakeConversation(testkit.ContractConversationNative)
	if err := ci.SyncConversations(context.Background(), []ingest.Conversation{conv}); err != nil {
		t.Fatalf("SyncConversations: %v", err)
	}
	return &msgEnv{t: t, rig: rig, ci: ci}
}

// storedText returns the message's stored text and raw-text hash,
// fataling when it has no stored item.
func (e *msgEnv) storedText(msgID string) (text, hash string) {
	e.t.Helper()
	d, err := e.data(msgID)
	if err != nil {
		e.t.Fatalf("stored item %s: %v", msgID, err)
	}
	return d.Text, d.RawTextHash
}

// expectRenders fails unless the renderer was called exactly for
// wantIDs, in order, each time with the message's current raw text
// wantText, and clears its log.
func expectRenders(t *testing.T, r *testkit.FakeRenderer, wantText string, wantIDs ...string) {
	t.Helper()
	got := r.TakeRenders()
	if len(got) != len(wantIDs) {
		t.Fatalf("render step ran %d times, want %d", len(got), len(wantIDs))
	}
	for i, m := range got {
		if m.ID != wantIDs[i] || m.Text != wantText {
			t.Fatalf("render %d: message %s with raw text %q, want %s with %q", i+1, m.ID, m.Text, wantIDs[i], wantText)
		}
	}
}

// TestRender_NewMessageStoresTheRenderedTextAndHashesTheRawText: the
// step runs once, the item stores (and makes searchable) the rendered
// text, and the stored hash is the raw text's, not the rendered one's.
func TestRender_NewMessageStoresTheRenderedTextAndHashesTheRawText(t *testing.T) {
	r := testkit.NewFakeRenderer(testkit.FakeRenderMention(testkit.ContractNameA))
	e := newRenderEnv(t, r)
	m := original()
	m.SearchText = testkit.ContractMessageTextOther // the step's text wins
	e.expect(m, core.MessageCreated)
	expectRenders(t, r, m.Text, m.ID)

	text, hash := e.storedText(m.ID)
	if want := testkit.FakeRenderedText(m.Text, testkit.ContractNameA); text != want {
		t.Fatalf("stored text = %q, want the rendered %q", text, want)
	}
	if hash != core.RawTextHash(m.Text) {
		t.Fatalf("stored hash = %q, want the raw text's hash", hash)
	}
	if e.searchable(testkit.ContractNameA) != 1 {
		t.Fatalf("the rendered name is not searchable")
	}
	if e.items() != 1 || e.fetched() != 1 {
		t.Fatalf("items %d, fetched %d; want 1 and 1", e.items(), e.fetched())
	}
}

// TestRender_UnchangedRawTextNeverRendersOrEdits: a re-delivery or edit
// whose raw text is unchanged does not run the step, even when the
// step would now render differently (the mentioned poster renamed):
// no edit is recorded and the stored text and hash stay as first
// stored.
func TestRender_UnchangedRawTextNeverRendersOrEdits(t *testing.T) {
	sameRawEdit := testkit.FakeEditMessage(testkit.ContractConversationNative, testkit.ContractMessageNative, testkit.ContractMessageText)
	cases := []struct {
		name    string
		renamed bool
		next    ingest.Message
	}{
		{"an unchanged re-delivery", false, original()},
		{"an unchanged re-delivery after the mentioned poster is renamed", true, original()},
		{"an edit with identical raw text after the mentioned poster is renamed", true, sameRawEdit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := testkit.NewFakeRenderer(testkit.FakeRenderMention(testkit.ContractNameA))
			e := newRenderEnv(t, r)
			e.expect(original(), core.MessageCreated)
			first, firstHash := e.storedText(testkit.ContractMessageNative)
			r.TakeRenders()
			if tc.renamed {
				r.SetRender(testkit.FakeRenderMention(testkit.ContractNameB))
			}

			e.expect(tc.next, core.MessageUnchanged)
			expectRenders(t, r, "")
			if n := e.pending(coretype.PendingEditPropagate); n != 0 {
				t.Fatalf("edit-propagate rows = %d, want 0", n)
			}
			e.drainEdits()
			if text, hash := e.storedText(testkit.ContractMessageNative); text != first || hash != firstHash {
				t.Fatalf("stored (text, hash) = (%q, %q), want unchanged (%q, %q)", text, hash, first, firstHash)
			}
			if e.searchable(testkit.ContractNameB) != 0 {
				t.Fatalf("the new name became searchable without a raw-text change")
			}
		})
	}
}

// TestRender_RawTextChangeRerendersAndPropagatesTheEdit is the
// "re-rendered on a later source edit" seam: a raw-text change, as an
// edit or as a re-delivery, runs the step once with the new raw text
// and propagates its text, rendered with the source's current state
// (the mentioned poster's new name). The same change again runs
// nothing.
func TestRender_RawTextChangeRerendersAndPropagatesTheEdit(t *testing.T) {
	redelivered := original()
	redelivered.Text = testkit.ContractMessageTextEdited
	cases := []struct {
		name string
		next ingest.Message
	}{
		{"an edit", testkit.FakeEditMessage(testkit.ContractConversationNative, testkit.ContractMessageNative, testkit.ContractMessageTextEdited)},
		{"a re-delivery with new raw text", redelivered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := testkit.NewFakeRenderer(testkit.FakeRenderMention(testkit.ContractNameA))
			e := newRenderEnv(t, r)
			e.expect(original(), core.MessageCreated)
			r.TakeRenders()
			r.SetRender(testkit.FakeRenderMention(testkit.ContractNameB))

			e.expect(tc.next, core.MessageEdited)
			expectRenders(t, r, testkit.ContractMessageTextEdited, testkit.ContractMessageNative)
			if _, hash := e.storedText(testkit.ContractMessageNative); hash != core.RawTextHash(testkit.ContractMessageTextEdited) {
				t.Fatalf("stored hash = %q, want the new raw text's hash", hash)
			}
			e.expect(tc.next, core.MessageUnchanged)
			expectRenders(t, r, "")
			if n := e.pending(coretype.PendingEditPropagate); n != 1 {
				t.Fatalf("edit-propagate rows = %d, want 1", n)
			}

			e.drainEdits()
			want := testkit.FakeRenderedText(testkit.ContractMessageTextEdited, testkit.ContractNameB)
			if text, _ := e.storedText(testkit.ContractMessageNative); text != want {
				t.Fatalf("stored text after propagation = %q, want the re-rendered %q", text, want)
			}
			if e.searchable(testkit.ContractNameB) != 1 || e.searchable(testkit.ContractNameA) != 0 ||
				e.searchable(testkit.ContractTextTokenOriginal) != 0 {
				t.Fatalf("after propagation the new rendering is not the searchable one")
			}
			if e.items() != 1 || e.fetched() != 1 {
				t.Fatalf("items %d, fetched %d; an edit must not add a message", e.items(), e.fetched())
			}
		})
	}
}

// TestRender_NotRunWhereNothingIsStored: the step never runs for a
// message that writes no text: an edit or delete of an unknown
// message, a delete, a message in a conversation that is not included,
// or any message while the ingest gate refuses (checked before the
// step, so even a raw-text change is not rendered).
func TestRender_NotRunWhereNothingIsStored(t *testing.T) {
	conv, msg := testkit.ContractConversationNative, testkit.ContractMessageNative
	excluded := testkit.FakeNewMessage(testkit.ContractConversationNativeExcluded, msg,
		testkit.ContractPosterNative, testkit.ContractMessageText)
	cases := []struct {
		name    string
		stored  bool // the message is stored first
		gated   bool
		next    ingest.Message
		want    core.MessageOutcome
		wantErr error
	}{
		{"edit of an unknown message", false, false, testkit.FakeEditMessage(conv, msg, testkit.ContractMessageTextEdited), core.MessageIgnored, nil},
		{"delete of an unknown message", false, false, testkit.FakeDeleteMessage(conv, msg), core.MessageIgnored, nil},
		{"delete of a stored message", true, false, testkit.FakeDeleteMessage(conv, msg), core.MessageDeleted, nil},
		{"a conversation not included", false, false, excluded, "", core.ErrConversationNotIncluded},
		{"a new message while the gate refuses", false, true, original(), "", core.ErrIngestRefused},
		{"a raw-text change while the gate refuses", true, true, testkit.FakeEditMessage(conv, msg, testkit.ContractMessageTextEdited), "", core.ErrIngestRefused},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := testkit.NewFakeRenderer(testkit.FakeRenderMention(testkit.ContractNameA))
			e := newRenderEnv(t, r)
			var wantItems int64
			if tc.stored {
				e.expect(original(), core.MessageCreated)
				r.TakeRenders()
				wantItems = 1
			}
			if tc.gated {
				e.rig.Gate.Close()
			}
			got, err := e.ci.ApplyMessage(context.Background(), testkit.FakeExternalID(tc.next.ConversationID, tc.next.ID), tc.next)
			if got != tc.want || !errors.Is(err, tc.wantErr) || (tc.wantErr == nil) != (err == nil) {
				t.Fatalf("ApplyMessage = (%q, %v), want (%q, %v)", got, err, tc.want, tc.wantErr)
			}
			expectRenders(t, r, "")
			if e.items() != wantItems || e.pending(coretype.PendingEditPropagate) != 0 {
				t.Fatalf("items %d, edit rows %d; want %d and 0", e.items(), e.pending(coretype.PendingEditPropagate), wantItems)
			}
		})
	}
}

// TestRender_EmptyResultStoresTheDefaultText: a step that renders ""
// leaves the text an instance without one stores: SearchText, else the
// raw text, for a new message and for an edit's new text alike. A nil
// step is no step.
func TestRender_EmptyResultStoresTheDefaultText(t *testing.T) {
	withSearch := original()
	withSearch.SearchText = testkit.ContractMessageTextOther
	cases := []struct {
		name     string
		renderer ingest.MessageRenderer
		new      ingest.Message
		want     string
	}{
		{"empty result, no search text: the raw text", testkit.NewFakeRenderer(nil), original(), testkit.ContractMessageText},
		{"empty result: the search text", testkit.NewFakeRenderer(nil), withSearch, testkit.ContractMessageTextOther},
		{"nil step: the raw text, byte for byte", nil, original(), testkit.ContractMessageText},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newRenderEnv(t, tc.renderer)
			e.expect(tc.new, core.MessageCreated)
			if text, hash := e.storedText(tc.new.ID); text != tc.want || hash != core.RawTextHash(tc.new.Text) {
				t.Fatalf("stored (text, hash) = (%q, %q), want (%q, the raw text's hash)", text, hash, tc.want)
			}
			e.expect(testkit.FakeEditMessage(testkit.ContractConversationNative, tc.new.ID, testkit.ContractMessageTextEdited), core.MessageEdited)
			e.drainEdits()
			if text, _ := e.storedText(tc.new.ID); text != testkit.ContractMessageTextEdited {
				t.Fatalf("stored text after the edit = %q, want the edit's raw text %q", text, testkit.ContractMessageTextEdited)
			}
		})
	}
}

// TestRender_ErrorStoresNothing: a render error is returned as the
// step returned it and nothing is written: no item, poster, fetched
// count or pending work for a new message; no new hash or edit for a
// changed one. Once the step succeeds the same message is stored.
func TestRender_ErrorStoresNothing(t *testing.T) {
	cause := ingest.NewError(ingest.ClassSourceUnavailable, "test: render failed")
	failing := func(ingest.Message) (string, error) { return "", cause }

	t.Run("a new message", func(t *testing.T) {
		r := testkit.NewFakeRenderer(failing)
		e := newRenderEnv(t, r)
		m := original()
		if _, err := e.ci.ApplyMessage(context.Background(), testkit.FakeExternalID(m.ConversationID, m.ID), m); !errors.Is(err, cause) {
			t.Fatalf("ApplyMessage: err = %v, want the render error", err)
		}
		if e.items() != 0 || e.fetched() != 0 {
			t.Fatalf("a failed render wrote: items %d, fetched %d", e.items(), e.fetched())
		}
		for _, k := range []coretype.PendingKind{coretype.PendingChunk, coretype.PendingEmbed} {
			if n := e.pending(k); n != 0 {
				t.Fatalf("%s rows = %d, want 0", k, n)
			}
		}
		if _, ok, err := e.ci.Poster(context.Background(), m.AuthorID); err != nil || ok {
			t.Fatalf("a failed render created its author's poster (ok %v, err %v)", ok, err)
		}

		r.SetRender(testkit.FakeRenderMention(testkit.ContractNameA))
		e.expect(m, core.MessageCreated)
		if text, _ := e.storedText(m.ID); text != testkit.FakeRenderedText(m.Text, testkit.ContractNameA) {
			t.Fatalf("stored text after recovery = %q, want the rendered text", text)
		}
	})

	t.Run("a raw-text change", func(t *testing.T) {
		r := testkit.NewFakeRenderer(testkit.FakeRenderMention(testkit.ContractNameA))
		e := newRenderEnv(t, r)
		e.expect(original(), core.MessageCreated)
		first, firstHash := e.storedText(testkit.ContractMessageNative)
		r.SetRender(failing)
		edit := testkit.FakeEditMessage(testkit.ContractConversationNative, testkit.ContractMessageNative, testkit.ContractMessageTextEdited)
		if _, err := e.ci.ApplyMessage(context.Background(), testkit.FakeExternalID(edit.ConversationID, edit.ID), edit); !errors.Is(err, cause) {
			t.Fatalf("ApplyMessage: err = %v, want the render error", err)
		}
		if text, hash := e.storedText(edit.ID); text != first || hash != firstHash {
			t.Fatalf("a failed render changed the item: (%q, %q), want (%q, %q)", text, hash, first, firstHash)
		}
		if n := e.pending(coretype.PendingEditPropagate); n != 0 {
			t.Fatalf("edit-propagate rows = %d, want 0", n)
		}

		// The hash was not advanced, so the same edit is still a change.
		r.SetRender(testkit.FakeRenderMention(testkit.ContractNameA))
		e.expect(edit, core.MessageEdited)
	})
}
