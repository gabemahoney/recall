package acceptance

// Ingest during an embedder outage, and the catch-up after it, in a
// connector deployment (SR-4.4, SR-14.4, PRD Q31; Epic 15 scope).
//
// # Scope
//
// The outage-to-recovery lifecycle in one serve process: while the
// embedder is down, connector cycles keep storing messages and
// refreshing membership, and the stored messages are reachable through
// the modes the degraded rule serves; when the embedder comes back, the
// embed and chunk work queued during the outage drains and semantic and
// hybrid are served again, with no serve restart. The static degraded
// row (status, served and refused modes, cursor chains, other
// operations) is status_embedder_down_test.go's; the gate's own
// decisions are internal/core's.
//
// # Setup
//
// An enforced JSONL connector deployment from the testkit degraded serve
// helper (testkit.StartDegradedDeployment), read as its accepted bot
// (testkit.DegradedAcceptedBot): the FakeTEIServer's health switch off
// (the helper's) and its embed outage on (SetEmbedOutage, set before
// serve starts), so /embed fails as well as /info and embed work cannot
// complete; the chunker fake healthy, so nothing but the embedder holds
// the work back. The embed and chunk workers retry an unreachable
// embedder with in-memory backoff, so the work stays queued, never
// failed.
//
// # During the outage
//
// First, the premise: the bot's lexical query for the token of the
// conversation it is about to join returns an empty page on both
// surfaces. Then one append (testkit's AppendScript, which waits for a
// successful cycle that started after it) adds
// testkit.DegradedScriptOutageMessages, a run of new messages carrying
// testkit.DegradedOutageToken in a conversation the bot is in, long
// enough to chunk, and testkit.JSONLScriptJoin, which adds the bot to
// another conversation. Then, on both surfaces: the bot's lexical query finds exactly the new
// messages by their token, and the joined conversation's older messages
// by that conversation's token; browse of the bot's conversation shows
// the new messages first, newest first; status keeps ingest
// not_operational with the embedder reason while the connector instance
// stays ok. A second store handle (WAL lets it read beside serve, as
// status_chunker_down_test.go's does) shows the new items stored, each
// with its embed work still queued (testkit.PendingWorkStatuses), no
// item embedding and no chunk.
//
// # After recovery
//
// The health switch on and the embed outage off, in the same serve
// process, within degradedCatchUpDeadline: every queued embed and chunk
// row of the new items is done, each new item has an item embedding and
// a chunk with a chunk embedding, the query path is operational with no
// served-modes element, and semantic and hybrid are served on both
// surfaces with non-empty pages; after those reads the serve process
// that ran through the outage is still running (testkit.ReadProcStat).
//
// Every wait is bounded polling; deadlines are sized from the workers'
// poll interval (worker.DefaultPollInterval, 250ms) and maximum backoff
// (worker.DefaultMaxBackoff, 5s), with a wide margin for -race on a
// loaded host.

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// degradedCatchUpDeadline bounds the drain after recovery: a row in
// backoff waits at most the 5s cap before its retry, the workers poll
// every 250ms, and the chunker runs after the chunk rows' own backoff;
// a few rounds of that fit in well under a minute, and the rest is
// margin for -race.
const degradedCatchUpDeadline = 2 * time.Minute

// pendingWaiting are the pending-work statuses of work not yet finished.
var pendingWaiting = []string{"pending", "in_progress"}

// outageItems opens a second store handle over d's state directory and
// returns it with the outage run's stored items, oldest first. It fails
// t when one is not stored.
func outageItems(t *testing.T, ctx context.Context, d *testkit.DegradedDeployment) (*store.Store, []coretype.Item) {
	t.Helper()
	s, err := store.Open(d.StateDir)
	if err != nil {
		t.Fatalf("open a second store handle: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	var items []coretype.Item
	for _, ext := range testkit.DegradedOutageExternalIDs() {
		it, err := s.LookupItemByExternalID(ctx, testkit.JSONLInstance, ext)
		if err != nil {
			t.Fatalf("new message %s is not stored: %v", ext, err)
		}
		items = append(items, it)
	}
	return s, items
}

// catchUpState describes how far the new items' work is from done: ""
// when every embed and chunk row of every item is done, each item has an
// item embedding and a chunk, and each chunk a chunk embedding.
func catchUpState(t *testing.T, ctx context.Context, s *store.Store, items []coretype.Item) string {
	t.Helper()
	for _, it := range items {
		for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk} {
			sts := testkit.PendingWorkStatuses(t, s, kind, testkit.JSONLInstance, it.ExternalID)
			if len(sts) == 0 || slices.ContainsFunc(sts, func(st string) bool { return st != "done" }) {
				return "item " + it.ExternalID + " " + string(kind) + " work " + formatStatuses(sts)
			}
		}
		has, err := s.HasEmbedding(ctx, store.EmbeddingKindItem, it.ID)
		if err != nil {
			t.Fatalf("HasEmbedding(item %d): %v", it.ID, err)
		}
		if !has {
			return "item " + it.ExternalID + " has no item embedding"
		}
	}
	chunks, err := s.ChunksForItems(ctx, itemIDList(items))
	if err != nil {
		t.Fatalf("ChunksForItems: %v", err)
	}
	for _, it := range items {
		ch, ok := chunks[it.ID]
		if !ok || ch == nil {
			return "item " + it.ExternalID + " is in no chunk"
		}
		has, err := s.HasEmbedding(ctx, store.EmbeddingKindChunk, ch.ID)
		if err != nil {
			t.Fatalf("HasEmbedding(chunk %d): %v", ch.ID, err)
		}
		if !has {
			return "item " + it.ExternalID + "'s chunk has no chunk embedding"
		}
	}
	return ""
}

// formatStatuses renders a status list for a diagnostic.
func formatStatuses(sts []string) string {
	if len(sts) == 0 {
		return "absent"
	}
	return "[" + strings.Join(sts, ", ") + "]"
}

// itemIDList returns the IDs of items, in order.
func itemIDList(items []coretype.Item) []int64 {
	out := make([]int64, 0, len(items))
	for _, it := range items {
		out = append(out, it.ID)
	}
	return out
}

// TestEmbedderDown_OutageIngestCatchUp is the outage-to-recovery
// lifecycle (see the file comment).
func TestEmbedderDown_OutageIngestCatchUp(t *testing.T) {
	t.Parallel()
	tei := testkit.StartFakeTEIServer(t)
	tei.SetEmbedOutage(true)
	d := startDegraded(t, tei, false)
	bot := d.AcceptedBot
	pid := d.Serve.Cmd.Process.Pid

	// Premise of the membership-refresh read below: before the join, the
	// bot reaches nothing of the conversation it is about to join.
	for surface, p := range servedPages(t, stepContext(t), d, "lexical before the join", degradedRequest(coretype.RetrievalModeLexical, testkit.JSONLTokenChannelTwo, degradedSinglePageK, bot)) {
		if len(p.Results) != 0 || p.HasMore {
			t.Fatalf("premise: %s: lexical for the conversation the bot is not yet in returned %d results, has_more %v; want an empty page", surface, len(p.Results), p.HasMore)
		}
	}

	d.AppendScript(t, stepContext(t), testkit.DegradedScriptOutageMessages, testkit.JSONLScriptJoin)
	s, items := outageItems(t, stepContext(t), d)
	newIDs := itemIDs(items...)

	t.Run("during_the_outage", func(t *testing.T) {
		t.Run("new_items_are_stored_with_embed_work_queued_and_no_embedding_or_chunk", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			for _, it := range items {
				sts := testkit.PendingWorkStatuses(t, s, coretype.PendingEmbed, testkit.JSONLInstance, it.ExternalID)
				if len(sts) == 0 || slices.ContainsFunc(sts, func(st string) bool { return !slices.Contains(pendingWaiting, st) }) {
					t.Errorf("item %s embed work %s; want queued (%v) only", it.ExternalID, formatStatuses(sts), pendingWaiting)
				}
				if has, err := s.HasEmbedding(ctx, store.EmbeddingKindItem, it.ID); err != nil || has {
					t.Errorf("item %s has an item embedding during the outage (err %v)", it.ExternalID, err)
				}
			}
			chunks, err := s.ChunksForItems(ctx, itemIDList(items))
			if err != nil {
				t.Fatalf("ChunksForItems: %v", err)
			}
			if len(chunks) != 0 {
				t.Errorf("%d new item(s) chunked during the outage; want none (a chunk is written with its embedding)", len(chunks))
			}
		})

		t.Run("lexical_finds_the_new_token", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			for surface, p := range servedPages(t, ctx, d, "lexical", degradedRequest(coretype.RetrievalModeLexical, testkit.DegradedOutageToken, degradedSinglePageK, bot)) {
				if got := constituentIDs(p); !maps.Equal(got, newIDs) {
					t.Errorf("%s: lexical for the new token reached items %v; want the new messages %v", surface, slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(newIDs)))
				}
			}
		})

		t.Run("membership_refresh_lexical_finds_the_joined_conversations_older_content", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			older := itemIDs(d.ConversationItems(testkit.JSONLChannelTwo)...)
			for surface, p := range servedPages(t, ctx, d, "lexical", degradedRequest(coretype.RetrievalModeLexical, testkit.JSONLTokenChannelTwo, degradedSinglePageK, bot)) {
				if got := constituentIDs(p); len(older) == 0 || !maps.Equal(got, older) {
					t.Errorf("%s: lexical for the joined conversation's token reached items %v; want its history %v", surface, slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(older)))
				}
			}
		})

		t.Run("browse_shows_the_new_messages_newest_first", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			k := len(items)
			req := testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), K: &k, Source: testkit.JSONLInstance, Scope: testkit.JSONLChannelOne, Caller: bot}
			want := itemIDList(items)
			slices.Reverse(want)
			for surface, p := range servedPages(t, ctx, d, "browse", req) {
				var got []int64
				for i, env := range p.Results {
					for _, c := range env.Constituents {
						got = append(got, c.ItemID)
					}
					if i > 0 && !env.Timestamp.Before(p.Results[i-1].Timestamp) {
						t.Errorf("%s: browse result %d at %s is not older than the one before at %s", surface, i, env.Timestamp, p.Results[i-1].Timestamp)
					}
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s: browse of the bot's conversation led with items %v; want the new messages newest first %v", surface, got, want)
				}
			}
		})

		t.Run("status_ingest_not_operational_connector_ok", func(t *testing.T) {
			t.Parallel()
			ctx := stepContext(t)
			for surface, st := range degradedStatus(t, ctx, d, bot) {
				// degradedStatus reads again while a probe shows its
				// timeout result; the embedder's may remain.
				if st.Ingest.State != availability.StateNotOperational || !reasonOrItsTimeout(st.Ingest.Reason, availability.ReasonEmbedderDown) {
					t.Errorf("%s: ingest %+v; want %q with reason %q, bare or in its timeout form", surface, st.Ingest, availability.StateNotOperational, availability.ReasonEmbedderDown)
				}
				ok := false
				for _, c := range st.Connectors {
					if c.Name == testkit.JSONLInstance {
						ok = c.State == availability.ConnectorStateOK
					}
				}
				if !ok {
					t.Errorf("%s: connectors %+v; want instance %s in state %q", surface, st.Connectors, testkit.JSONLInstance, availability.ConnectorStateOK)
				}
			}
		})
	})
	if t.Failed() {
		t.FailNow()
	}

	tei.SetHealthy(true)
	tei.SetEmbedOutage(false)

	t.Run("after_recovery", func(t *testing.T) {
		t.Run("queued_work_drains_with_item_and_chunk_embeddings", func(t *testing.T) {
			ctx := stepContext(t)
			deadline := time.Now().Add(degradedCatchUpDeadline)
			for {
				state := catchUpState(t, ctx, s, items)
				if state == "" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("catch-up not done within %s: %s\n--- serve output ---\n%s", degradedCatchUpDeadline, state, d.Serve.Output.String())
				}
				time.Sleep(degradedPollInterval)
			}
		})

		t.Run("status_query_operational_without_served_modes", func(t *testing.T) {
			ctx := stepContext(t)
			waitQueryState(t, ctx, d, bot, availability.StateOperational)
			for surface, st := range degradedStatus(t, ctx, d, bot) {
				if st.Query.State != availability.StateOperational || st.Query.Reason != "" {
					t.Errorf("%s: query %+v; want %q with no reason", surface, st.Query, availability.StateOperational)
				}
				if st.QueryModesServed != nil {
					t.Errorf("%s: %s %q; want it absent once the query path is up", surface, testkit.StatusFieldQueryModesServed, st.QueryModesServed)
				}
			}
		})

		t.Run("semantic_and_hybrid_are_served", func(t *testing.T) {
			for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
				t.Run(string(mode), func(t *testing.T) {
					t.Parallel()
					ctx := stepContext(t)
					for surface, o := range d.Query(t, ctx, degradedRequest(mode, testkit.DegradedOutageToken, degradedSinglePageK, bot)) {
						if p := requirePage(t, string(mode), o); len(p.Results) == 0 {
							t.Errorf("%s: %s returned an empty page; want results", surface, mode)
						}
					}
				})
			}
		})

		// After the reads above: the serve process that ran through the
		// outage is still running. Nothing reaps it before the harness's
		// Close, so had it exited it would be a zombie ("Z") or gone.
		t.Run("serve_stayed_up_through_the_outage_and_recovery", func(t *testing.T) {
			st, err := testkit.ReadProcStat(pid)
			if err != nil || st.State == 'Z' || st.State == 'X' {
				t.Errorf("serve (pid %d) that ran through the outage is no longer running: state %q, err %v\n--- serve output ---\n%s", pid, st.State, err, d.Serve.Output.String())
			}
		})
	})
}
