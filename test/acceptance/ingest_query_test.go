package acceptance

// E13 Task 5 acceptance: a Slack message injected at the tail boundary
// becomes queryable through the real pipeline (ticket t3.o7w.jy.75.js).
//
// # What this file proves
//
// The Epic-level "posted message becomes queryable" invariant is
// evaluated end-to-end against the shipped classify → disallow →
// resolve → map → sink → embed-worker → query pipeline. Concretely:
//
//   - fabricate a raw socketmode.Event (wrapping a slackevents.
//     EventsAPIEvent → *slackevents.MessageEvent) — the same envelope
//     shape the WebSocket tail hands to Dispatcher.DispatchEvent —
//     and feed it through a real *slack.Dispatcher wired to the
//     testkit Handle's core.IngestSink, a fake ChannelResolver, and
//     a real Permalinker over a test workspace base URL;
//   - drain the pending-work queues in dependency order via the
//     harness helpers (no wall-clock sleeps, no timers);
//   - assert the item is queryable via core.Query with source =
//     mapping.Source ("slack"), the mapped Scope (channel ID), the
//     mapped Author (user ID), and that the channel name and
//     permalink are surfaced in MetadataJSON AND filterable through
//     the shared metadata-∪-annotation Pair grammar;
//   - fire a message_changed envelope and prove SR-2.2 propagation
//     (post-edit token queryable, pre-edit token unreachable);
//   - fire a message_deleted envelope and prove the item disappears
//     from every mode/filter combination while an unrelated sibling
//     survives.
//
// # Why not use h.Sink.Emit directly?
//
// The edit/delete/window acceptance suites already exercise the sink
// end of the pipe. This test's job is to prove the DISPATCH SEAM — the
// bit E13 Task 2 just landed — actually connects the socketmode
// envelope shape to that sink verbatim. Skipping straight to
// h.Sink.Emit would leave the classifier and mapping layer uncovered
// by the acceptance test the ticket names as the epic gate.
//
// # SR-10.1 posture
//
// Every distinctive string (channel ID/name, user ID, workspace URL,
// lexical sentinels, message bodies, ts values) is a testkit constant
// exposed by testkit/slack_ingest_fixtures.go — the acceptance test
// contains no channel/user/message literal, matching the "no literals
// outside testkit" rule.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	slackingest "github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/propagate"
	"github.com/gabemahoney/recall/testkit"
)

// staticChannelResolver is the acceptance-test ChannelResolver seam.
// It maps SlackIngestChannelID → the testkit-owned Channel value
// (public kind, testkit-owned name); every other channel-ID lookup
// errors out so a routing mistake in the classifier surfaces as a
// LogSink line instead of silently mapping to the wrong item.
type staticChannelResolver struct {
	entries map[string]slackingest.Channel
}

// Resolve satisfies slackingest.ChannelResolver.
func (r *staticChannelResolver) Resolve(_ context.Context, channelID string) (slackingest.Channel, error) {
	if ch, ok := r.entries[channelID]; ok {
		return ch, nil
	}
	return slackingest.Channel{}, errors.New("acceptance: unknown channel ID")
}

// newMessageEnvelope fabricates the exact socketmode.Event shape the
// WebSocket tail hands to Dispatcher.DispatchEvent for a fresh user
// message. Kept as a small helper so the "how to shape a Slack event"
// noise stays out of the test body.
func newMessageEnvelope(channelID, channelType, userID, text, ts string) socketmode.Event {
	inner := &slackevents.MessageEvent{
		Type:        "message",
		User:        userID,
		Text:        text,
		TimeStamp:   ts,
		Channel:     channelID,
		ChannelType: channelType,
	}
	return socketmode.Event{
		Type: socketmode.EventTypeEventsAPI,
		Data: slackevents.EventsAPIEvent{
			Type: "event_callback",
			InnerEvent: slackevents.EventsAPIInnerEvent{
				Type: "message",
				Data: inner,
			},
		},
	}
}

// editMessageEnvelope fabricates a message_changed envelope. Slack
// nests the NEW body under `.message` and stores the ORIGINAL ts on
// `.message.ts`; the classifier unwraps that so the mapping layer sees
// (ExternalID basis = original ts, Text = new text). The outer
// envelope carries a fresh event_ts on `.ts` which classify ignores
// for the edit branch (see event.go's ClassEdit path).
func editMessageEnvelope(channelID, channelType, userID, originalTs, eventTs, newText string) socketmode.Event {
	// slack-go's slackevents.MessageEvent.Message is *slack.Msg — the
	// per-shape struct Slack's REST client uses for a "regular
	// message" payload. The ts field on slack.Msg is `Timestamp`
	// (not `TimeStamp`, the outer envelope's spelling); the
	// classifier's ClassEdit branch reads inner.Timestamp so the
	// external ID resolves back to the original insertion.
	nested := &slack.Msg{
		Type:      "message",
		User:      userID,
		Text:      newText,
		Timestamp: originalTs,
	}
	inner := &slackevents.MessageEvent{
		Type:        "message",
		SubType:     "message_changed",
		Channel:     channelID,
		ChannelType: channelType,
		TimeStamp:   eventTs,
		Message:     nested,
	}
	return socketmode.Event{
		Type: socketmode.EventTypeEventsAPI,
		Data: slackevents.EventsAPIEvent{
			Type: "event_callback",
			InnerEvent: slackevents.EventsAPIInnerEvent{
				Type: "message",
				Data: inner,
			},
		},
	}
}

// deleteMessageEnvelope fabricates a message_deleted envelope. The
// enclosing envelope carries `channel` + `event_ts` and the tombstoned
// ts on `deleted_ts` — the classifier's ClassDelete branch reads only
// (channel, deleted_ts) so any other field is inert.
func deleteMessageEnvelope(channelID, channelType, originalTs, eventTs string) socketmode.Event {
	inner := &slackevents.MessageEvent{
		Type:             "message",
		SubType:          "message_deleted",
		Channel:          channelID,
		ChannelType:      channelType,
		TimeStamp:        eventTs,
		DeletedTimeStamp: originalTs,
	}
	return socketmode.Event{
		Type: socketmode.EventTypeEventsAPI,
		Data: slackevents.EventsAPIEvent{
			Type: "event_callback",
			InnerEvent: slackevents.EventsAPIInnerEvent{
				Type: "message",
				Data: inner,
			},
		},
	}
}

// slackIngestHarness bundles the pieces the individual t.Run blocks
// need. Built once at the top of the parent test and reused across the
// new-item / edit / delete stages so the same Store, Dispatcher, and
// resolver instances thread through every phase — an edit event fired
// from a different Dispatcher against the same Store would be legal
// but would obscure the "one continuous conversation" invariant the
// ticket describes.
type slackIngestHarness struct {
	t          *testing.T
	h          *testkit.Handle
	dispatcher *slackingest.Dispatcher
	baseCtx    context.Context
}

func setupSlackIngestHarness(t *testing.T) *slackIngestHarness {
	t.Helper()
	ct, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	h := testkit.Load(t, testkit.Options{
		Embedder: &testkit.EmbedderOptions{
			Kind:         testkit.EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &testkit.DrainOptions{Mode: testkit.DrainFull},
		Chunker: &testkit.ChunkerOptions{
			Kind:        testkit.LLMFake,
			FakeOptions: testkit.StandupSummaryFakeOptions(),
		},
	})
	testkit.DrainChunkQueue(t, h)
	testkit.DrainSummaryQueue(t, h)

	resolver := &staticChannelResolver{
		entries: map[string]slackingest.Channel{
			testkit.SlackIngestChannelID: {
				ID:   testkit.SlackIngestChannelID,
				Name: testkit.SlackIngestChannelName,
				Kind: slackingest.KindPublicChannel,
			},
		},
	}
	permalink := slackingest.NewPermalinker(testkit.SlackIngestWorkspaceBaseURL)
	dispatcher, err := slackingest.NewDispatcher(slackingest.DispatcherConfig{
		Sink:      h.Sink,
		Resolver:  resolver,
		Permalink: permalink,
		// LogSink omitted: no assertions on log lines here (dispatch_test
		// covers those); io.Discard is the default and matches the
		// "quiet acceptance" harness posture.
	})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}
	return &slackIngestHarness{
		t:          t,
		h:          h,
		dispatcher: dispatcher,
		baseCtx:    context.Background(),
	}
}

// drainAllQueues drives the harness workers to completion in the
// standard order: embed → chunk → summary. Every acceptance stage
// calls this after emitting an event so post-event state is
// deterministic before assertions run — the same discipline
// edit_reachability_test / delete_unreachability_test use.
func (s *slackIngestHarness) drainAllQueues() {
	s.t.Helper()
	if _, err := s.h.Worker.Drain(s.baseCtx); err != nil {
		s.t.Fatalf("Worker.Drain: %v", err)
	}
	testkit.DrainChunkQueue(s.t, s.h)
	testkit.DrainSummaryQueue(s.t, s.h)
}

// dispatch feeds a fabricated socketmode.Event through the real
// Dispatcher.DispatchEvent path. Any error is fatal — the dispatch
// layer is not permitted to lose events silently for this ticket's
// AC.
func (s *slackIngestHarness) dispatch(ev socketmode.Event) {
	s.t.Helper()
	if err := s.dispatcher.DispatchEvent(s.baseCtx, ev); err != nil {
		s.t.Fatalf("Dispatcher.DispatchEvent: %v", err)
	}
}

// slackExternalID composes the ExternalID the mapping layer will
// produce for a channel+ts pair. Kept as a helper so an assertion can
// look items up without hardcoding mapping.ExternalID's format string.
func slackExternalID(channelID, ts string) string {
	return slackingest.ExternalID(channelID, ts)
}

// slackFilterSpec is the shared source-only FilterSpec every assertion
// starts from. Explicitly source-narrowed to mapping.Source so no
// corpus item (Source = SourceSlackfake) can ever surface in these
// queries — the acceptance test is scoped to Slack-origin items only.
func slackFilterSpec() core.FilterSpec {
	return core.FilterSpec{Source: slackingest.Source}
}

// queryReturns runs a lexical query and reports whether the given
// item ID appears anywhere in the result envelope tree. Delegates to
// the same evaluation shape the edit_reachability / delete_
// unreachability suites use — one code path for "was it queryable"
// across the E13 acceptance surface too.
func queryReturns(t *testing.T, h *testkit.Handle, spec core.FilterSpec, text string, mode coretype.RetrievalMode, k int, wantItemID int64) bool {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("core.NewFilter(%+v): %v", spec, err)
	}
	req := core.QueryRequest{Filter: f, K: k, Text: text, Mode: mode}
	envs, err := core.Query(context.Background(), h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query: %v", err)
	}
	for _, e := range envs {
		for _, c := range e.Constituents {
			if c.ItemID == wantItemID {
				return true
			}
		}
	}
	return false
}

// queryReturnsAny reports whether a query returned any envelope at
// all — used for the browse-shaped filter-match assertions where the
// filter itself is narrow enough that a hit necessarily identifies
// the target item (the acceptance test's channel+permalink pair is
// disjoint from the corpus).
func queryReturnsAny(t *testing.T, h *testkit.Handle, spec core.FilterSpec, text string, mode coretype.RetrievalMode, k int) int {
	t.Helper()
	f, err := core.NewFilter(spec)
	if err != nil {
		t.Fatalf("core.NewFilter(%+v): %v", spec, err)
	}
	req := core.QueryRequest{Filter: f, K: k, Text: text, Mode: mode}
	envs, err := core.Query(context.Background(), h.Store, req, testkit.OpenVisibility, core.WithEmbedder(h.Embedder))
	if err != nil {
		t.Fatalf("core.Query: %v", err)
	}
	count := 0
	for _, e := range envs {
		count += len(e.Constituents)
	}
	return count
}

// TestAcceptance_SlackIngestQueryable proves the end-to-end contract
// the epic asks for. Structured as three sequential t.Run stages so a
// failure in one stage names the phase (ingest / edit / delete)
// directly in the -run selector.
func TestAcceptance_SlackIngestQueryable(t *testing.T) {
	t.Parallel()
	s := setupSlackIngestHarness(t)

	extID := slackExternalID(testkit.SlackIngestChannelID, testkit.SlackIngestNewTs)
	survivorExtID := slackExternalID(testkit.SlackIngestChannelID, testkit.SlackIngestSecondNewTs)
	wantPermalink := slackingest.BuildPermalink(
		testkit.SlackIngestWorkspaceBaseURL,
		testkit.SlackIngestChannelID,
		testkit.SlackIngestNewTs,
	)

	// -------------------------------------------------------------
	// Stage 1 — new-message dispatch → queryable via every field the
	// AC names (source, scope, author, channel name, permalink).
	// -------------------------------------------------------------
	t.Run("new_message_queryable", func(t *testing.T) {
		s.dispatch(newMessageEnvelope(
			testkit.SlackIngestChannelID, "channel",
			testkit.SlackIngestAuthorUserID,
			testkit.SlackIngestNewText,
			testkit.SlackIngestNewTs,
		))
		// Also emit the survivor item now so subsequent stages
		// (particularly the delete stage) can prove sibling-
		// reachability post-delete. Draining once is cheaper than
		// draining twice and keeps the test deterministic.
		s.dispatch(newMessageEnvelope(
			testkit.SlackIngestChannelID, "channel",
			testkit.SlackIngestAuthorUserID,
			testkit.SlackIngestSurvivorText,
			testkit.SlackIngestSecondNewTs,
		))
		s.drainAllQueues()

		// Direct lookup: the item made it through the dispatch → sink
		// pipeline verbatim. This is the store-side belt-and-braces
		// under the query assertions below — a mapping regression
		// (wrong source, wrong scope, swapped author, dropped
		// permalink) surfaces here before we ever consult the FTS
		// index.
		it, err := s.h.Store.LookupItemByExternalID(context.Background(), slackingest.Source, extID)
		if err != nil {
			t.Fatalf("LookupItemByExternalID: %v", err)
		}
		if it.Source != slackingest.Source {
			t.Errorf("Source = %q; want %q", it.Source, slackingest.Source)
		}
		if it.Scope != testkit.SlackIngestChannelID {
			t.Errorf("Scope = %q; want %q", it.Scope, testkit.SlackIngestChannelID)
		}
		if it.Author != testkit.SlackIngestAuthorUserID {
			t.Errorf("Author = %q; want %q", it.Author, testkit.SlackIngestAuthorUserID)
		}
		if it.SourceRef != wantPermalink {
			t.Errorf("SourceRef = %q; want %q", it.SourceRef, wantPermalink)
		}
		if !strings.Contains(it.Text, testkit.SlackIngestPreEditToken) {
			t.Errorf("Text missing pre-edit lexical anchor: %q", it.Text)
		}
		// Metadata JSON: channel name + permalink surface via
		// mapping.buildMetadata under fixed keys ("channel",
		// "permalink"). Decode to a map so a later key rename here
		// fails with an obvious field-name mismatch rather than a
		// substring-in-blob squishiness.
		var meta map[string]any
		if err := json.Unmarshal([]byte(it.MetadataJSON), &meta); err != nil {
			t.Fatalf("unmarshal metadata_json %q: %v", it.MetadataJSON, err)
		}
		if got, _ := meta["channel"].(string); got != testkit.SlackIngestChannelName {
			t.Errorf("metadata channel = %q; want %q", got, testkit.SlackIngestChannelName)
		}
		if got, _ := meta["permalink"].(string); got != wantPermalink {
			t.Errorf("metadata permalink = %q; want %q", got, wantPermalink)
		}

		// Query surface: lexical mode with the pre-edit token as the
		// query text surfaces the item.
		if !queryReturns(t, s.h,
			slackFilterSpec(),
			testkit.SlackIngestPreEditToken,
			coretype.RetrievalModeLexical, 20, it.ID) {
			t.Errorf("lexical query for pre-edit token did not surface newly-ingested item")
		}

		// SR-2.2 filterability: scope, author, channel name (via
		// metadata pair), and permalink (via metadata pair). Each is
		// its own subtest so a failure names the offending dimension.
		filterCases := map[string]core.FilterSpec{
			"scope": {
				Source: slackingest.Source,
				Scope:  testkit.SlackIngestChannelID,
			},
			"author": {
				Source: slackingest.Source,
				Author: testkit.SlackIngestAuthorUserID,
			},
			"channel_name_via_metadata": {
				Source: slackingest.Source,
				Pairs: []core.KV{{
					Key:      "channel",
					Value:    testkit.SlackIngestChannelName,
					ValueSet: true,
				}},
			},
			"permalink_via_metadata": {
				Source: slackingest.Source,
				Pairs: []core.KV{{
					Key:      "permalink",
					Value:    wantPermalink,
					ValueSet: true,
				}},
			},
		}
		for name, spec := range filterCases {
			name := name
			spec := spec
			t.Run("filterable/"+name, func(t *testing.T) {
				if !queryReturns(t, s.h, spec,
					testkit.SlackIngestPreEditToken,
					coretype.RetrievalModeLexical, 20, it.ID) {
					t.Errorf("lexical + %s filter did not surface item", name)
				}
				// Browse mode with the narrow filter also matches — the
				// browse path evaluates the same Filter, so this pins
				// the "field is filterable irrespective of text mode"
				// half of SR-2.2 rather than only the lexical path.
				if hits := queryReturnsAny(t, s.h, spec, "",
					coretype.RetrievalModeBrowse, 50); hits == 0 {
					t.Errorf("browse + %s filter returned zero envelopes", name)
				}
			})
		}
	})

	// -------------------------------------------------------------
	// Stage 2 — message_changed envelope: post-edit text queryable,
	// pre-edit token unreachable through the shared query surface.
	// -------------------------------------------------------------
	t.Run("edit_propagation", func(t *testing.T) {
		s.dispatch(editMessageEnvelope(
			testkit.SlackIngestChannelID, "channel",
			testkit.SlackIngestAuthorUserID,
			testkit.SlackIngestNewTs, testkit.SlackIngestEditEventTs,
			testkit.SlackIngestEditedText,
		))
		// Edits enqueue a pending propagate row (E11 machinery). Run
		// the propagate.EditWorker to drain it, then drain the embed
		// / chunk / summary queues that its re-embed leg populates.
		ew, err := propagate.NewEditWorker(propagate.Options{Store: s.h.Store})
		if err != nil {
			t.Fatalf("NewEditWorker: %v", err)
		}
		if _, err := ew.Drain(context.Background()); err != nil {
			t.Fatalf("EditWorker.Drain: %v", err)
		}
		s.drainAllQueues()

		it, err := s.h.Store.LookupItemByExternalID(context.Background(), slackingest.Source, extID)
		if err != nil {
			t.Fatalf("post-edit lookup: %v", err)
		}
		if it.Text != testkit.SlackIngestEditedText {
			t.Errorf("post-edit canonical text = %q; want %q",
				it.Text, testkit.SlackIngestEditedText)
		}
		// Post-edit token reachable via lexical.
		if !queryReturns(t, s.h, slackFilterSpec(),
			testkit.SlackIngestPostEditToken,
			coretype.RetrievalModeLexical, 20, it.ID) {
			t.Errorf("post-edit lexical token failed to surface item")
		}
		// Pre-edit token unreachable through every filter combo that
		// used to match — unfiltered, scope-narrowed, and the two
		// metadata pair narrows the ingest stage exercised.
		absentFilters := map[string]core.FilterSpec{
			"unfiltered": slackFilterSpec(),
			"scope": {
				Source: slackingest.Source,
				Scope:  testkit.SlackIngestChannelID,
			},
			"channel_name_via_metadata": {
				Source: slackingest.Source,
				Pairs: []core.KV{{
					Key:      "channel",
					Value:    testkit.SlackIngestChannelName,
					ValueSet: true,
				}},
			},
			"permalink_via_metadata": {
				Source: slackingest.Source,
				Pairs: []core.KV{{
					Key:      "permalink",
					Value:    wantPermalink,
					ValueSet: true,
				}},
			},
		}
		for name, spec := range absentFilters {
			name := name
			spec := spec
			t.Run("pre_edit_absent/"+name, func(t *testing.T) {
				if queryReturns(t, s.h, spec,
					testkit.SlackIngestPreEditToken,
					coretype.RetrievalModeLexical, 50, it.ID) {
					t.Errorf("pre-edit token still surfaces item under filter %s", name)
				}
			})
		}
	})

	// -------------------------------------------------------------
	// Stage 3 — message_deleted envelope: item unreachable via any
	// mode/filter combination; unrelated sibling still queryable.
	// -------------------------------------------------------------
	t.Run("delete_propagation", func(t *testing.T) {
		// Capture the deleted item's internal ID BEFORE the delete —
		// LookupItemByExternalID no longer resolves the ExternalID
		// once the DeleteWorker's row-removal transaction commits.
		before, err := s.h.Store.LookupItemByExternalID(context.Background(), slackingest.Source, extID)
		if err != nil {
			t.Fatalf("pre-delete lookup: %v", err)
		}
		deletedItemID := before.ID
		survivor, err := s.h.Store.LookupItemByExternalID(context.Background(), slackingest.Source, survivorExtID)
		if err != nil {
			t.Fatalf("pre-delete survivor lookup: %v", err)
		}

		s.dispatch(deleteMessageEnvelope(
			testkit.SlackIngestChannelID, "channel",
			testkit.SlackIngestNewTs, testkit.SlackIngestDeleteEventTs,
		))
		dw, err := propagate.NewDeleteWorker(propagate.Options{Store: s.h.Store})
		if err != nil {
			t.Fatalf("NewDeleteWorker: %v", err)
		}
		if _, err := dw.Drain(context.Background()); err != nil {
			t.Fatalf("DeleteWorker.Drain: %v", err)
		}
		s.drainAllQueues()

		// Deleted item unreachable across every filter combo that
		// used to match, in every mode where it could conceivably
		// surface. Lexical drives absence via the post-edit token
		// (the current canonical text); browse drives absence via the
		// same filters without a text term.
		absentFilters := map[string]core.FilterSpec{
			"unfiltered": slackFilterSpec(),
			"scope": {
				Source: slackingest.Source,
				Scope:  testkit.SlackIngestChannelID,
			},
			"author": {
				Source: slackingest.Source,
				Author: testkit.SlackIngestAuthorUserID,
			},
			"channel_name_via_metadata": {
				Source: slackingest.Source,
				Pairs: []core.KV{{
					Key:      "channel",
					Value:    testkit.SlackIngestChannelName,
					ValueSet: true,
				}},
			},
			"permalink_via_metadata": {
				Source: slackingest.Source,
				Pairs: []core.KV{{
					Key:      "permalink",
					Value:    wantPermalink,
					ValueSet: true,
				}},
			},
		}
		for name, spec := range absentFilters {
			name := name
			spec := spec
			t.Run("deleted_absent/lexical/"+name, func(t *testing.T) {
				if queryReturns(t, s.h, spec,
					testkit.SlackIngestPostEditToken,
					coretype.RetrievalModeLexical, 50, deletedItemID) {
					t.Errorf("deleted item still surfaces via lexical + %s", name)
				}
			})
			t.Run("deleted_absent/browse/"+name, func(t *testing.T) {
				f, err := core.NewFilter(spec)
				if err != nil {
					t.Fatalf("core.NewFilter: %v", err)
				}
				envs, err := core.Query(context.Background(), s.h.Store,
					core.QueryRequest{Filter: f, K: 50, Mode: coretype.RetrievalModeBrowse}, testkit.OpenVisibility,
					core.WithEmbedder(s.h.Embedder))
				if err != nil {
					t.Fatalf("core.Query: %v", err)
				}
				for _, e := range envs {
					for _, c := range e.Constituents {
						if c.ItemID == deletedItemID {
							t.Errorf("deleted item present in browse + %s results", name)
						}
					}
				}
			})
		}

		// Sibling survives: reachable through lexical (its own token)
		// and browse (source-narrowed).
		if !queryReturns(t, s.h, slackFilterSpec(),
			testkit.SlackIngestSurvivorToken,
			coretype.RetrievalModeLexical, 20, survivor.ID) {
			t.Errorf("survivor sibling missing from lexical results post-delete")
		}
		if hits := queryReturnsAny(t, s.h,
			core.FilterSpec{Source: slackingest.Source, Scope: testkit.SlackIngestChannelID},
			"", coretype.RetrievalModeBrowse, 50); hits == 0 {
			t.Errorf("browse + scope returned zero envelopes post-delete (survivor should still surface)")
		}

		// Direct-read belt-and-braces: LookupItemByExternalID for the
		// deleted item errors, LookupItemByExternalID for the sibling
		// still returns the same canonical text and metadata blob.
		if _, err := s.h.Store.LookupItemByExternalID(context.Background(), slackingest.Source, extID); err == nil {
			t.Errorf("deleted item still resolvable by ExternalID; want lookup error")
		}
		after, err := s.h.Store.LookupItemByExternalID(context.Background(), slackingest.Source, survivorExtID)
		if err != nil {
			t.Fatalf("post-delete survivor lookup: %v", err)
		}
		if after.Text != testkit.SlackIngestSurvivorText {
			t.Errorf("survivor text mutated: got %q, want %q",
				after.Text, testkit.SlackIngestSurvivorText)
		}
	})

	// Deterministic-completion sanity: the whole test runs without any
	// wall-clock sleep. The absence of a `time` import is the trip
	// wire — the harness must stay purely queue-drain-driven.
}
