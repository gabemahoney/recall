//go:build release

package store_test

// Scope: the write-lock hold of every Cutover Purge batch, strictly
// checked against store.TopicHoldLimit: an opt-in measurement on a stopped
// store with no sidecars, outside the ordinary suite and the release gate:
//
//	go test -tags release ./internal/store -run '^TestConnectorPurge_WriteLockHold$' -count=1 -v -timeout=15m
//
// A running purge drains a large conversation whose chunks each hold two
// of its items, none shared (testkit/queryseed's population, with the
// chunk FTS and connector rows a connector's conversation has, and no
// vectors), and, under the active model, cpBusyShape's conversation.
// Other instances' purges fill the tables the conversation record's
// foreign-key checks scan. The holds are the store's own monotonic
// measurements; the fake clock removes only the spacing waits. Deletion,
// bounds and recovery are proved in connector_purge_test.go.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/queryseed"
)

// chChunks is the large conversation's chunk count, and chNeighbours the
// conversations each of the other instances' purges holds.
const (
	chChunks     = 250_000
	chNeighbours = 50_000
)

func TestConnectorPurge_WriteLockHold(t *testing.T) {
	for _, tc := range []struct {
		name  string
		model string // the active model; "" records none, so the row budget alone bounds a batch
	}{
		{"one active model", cpModel},
		{"no model recorded", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s, rec, _ := tpTimedIn(t, t.TempDir())
			src := queryseed.Source
			doomed := []cpConv{chSeedLarge(t, s)}
			if tc.model != "" {
				must(t, s.SetActiveModelID(ctx, tc.model), "SetActiveModelID")
				doomed = append(doomed, cpSeed(t, s, src, testkit.ContractConversationNative, cpBusyShape()))
			}
			chSeedNeighbours(t, s)
			cpStartPurge(t, s.DB(), src, doomed...)

			began := time.Now()
			for remaining := true; remaining; {
				res, err := s.RunConnectorPurgeBatch(ctx, src)
				must(t, err, "RunConnectorPurgeBatch")
				if res.Remaining && res.Tx.BudgetRows() == 0 {
					t.Fatalf("a batch changed nothing and left work: %+v", res.Tx)
				}
				remaining = res.Remaining
			}
			t.Logf("drained in %s", time.Since(began))

			chCheckHolds(t, rec.Records(), doomed)
		})
	}
}

// chSeedLarge stores the large conversation: queryseed's 2*chChunks items
// in chChunks two-item chunks, but for the last pair and its chunk, which
// stay under another scope, with the chunk FTS and connector rows a
// connector's conversation also has, and cpBusyShape's thread and
// membership tails. It runs first, because queryseed's statements take
// every item of their source.
func chSeedLarge(t *testing.T, s *store.Store) cpConv {
	t.Helper()
	items, chunks := queryseed.Seed(t, s.DB(), 2*chChunks, true)
	cpExec(t, s.DB(), `INSERT INTO search_fts (rowid, text, kind, ref_id)
		SELECT -id, chunk_text, 'chunk', id FROM chunks WHERE source = ?`, queryseed.Source)
	cpExec(t, s.DB(), `INSERT INTO connector_items (item_id, raw_text_hash)
		SELECT id, 'hash-' || id FROM items WHERE source = ?`, queryseed.Source)
	busy := cpBusyShape()
	c := cpSeed(t, s, queryseed.Source, queryseed.Scope, cpShape{marks: busy.marks, members: busy.members})
	c.items, c.chunks = items[:len(items)-2], chunks[:len(chunks)-1]
	return c
}

// chSeedNeighbours gives work and home chNeighbours conversations each,
// held by their purges in the tables the conversation record's foreign-key
// checks scan: work's running purge holds them unfinished and home's
// pending purge as its population. Neither purge runs here.
func chSeedNeighbours(t *testing.T, s *store.Store) {
	t.Helper()
	work, home := testkit.ContractInstance, testkit.ContractInstanceOther
	var running []cpConv
	for _, instance := range []string{work, home} {
		ds := make([]store.ConversationDescriptor, chNeighbours)
		for i := range ds {
			ds[i] = store.ConversationDescriptor{Instance: instance, NativeID: fmt.Sprintf("C%07d", i),
				Kind: string(ingest.ConversationPublicChannel)}
			if instance == work {
				running = append(running, cpConv{source: work, scope: ds[i].NativeID})
			}
		}
		must(t, s.SyncIncludedConversations(context.Background(), instance, ds), "SyncIncludedConversations")
	}
	cpStartPurge(t, s.DB(), work, running...)
	cpExec(t, s.DB(), `INSERT INTO connector_purges (instance, state) VALUES (?, 'pending')`, home)
	cpExec(t, s.DB(), `INSERT INTO connector_purge_population (instance, conversation_ref)
		SELECT instance, ref FROM conversations WHERE instance = ?`, home)
}

// chCheckHolds requires committed purge batches of every kind that
// together deleted the doomed conversations whole, logs each kind's
// longest hold, and fails every purge transaction, early attempts
// included, that held the write lock longer than store.TopicHoldLimit.
func chCheckHolds(t *testing.T, recs []store.TopicTxStats, doomed []cpConv) {
	t.Helper()
	kinds := []struct {
		name    string
		of      func(store.TopicTxStats) bool
		n       int
		longest time.Duration
	}{
		{name: "chunks only", of: func(r store.TopicTxStats) bool {
			return r.Rows(store.TopicTableChunks) > 0 && r.Rows(store.TopicTableItems) == 0
		}},
		{name: "items", of: func(r store.TopicTxStats) bool { return r.Rows(store.TopicTableItems) > 0 }},
		{name: "thread state", of: func(r store.TopicTxStats) bool { return r.Rows(store.TopicTableThreadState) > 0 }},
		{name: "memberships", of: func(r store.TopicTxStats) bool { return r.Rows(store.TopicTableMemberships) > 0 }},
		{name: "last step", of: func(r store.TopicTxStats) bool { return r.Rows(store.TopicTableConversations) > 0 }},
	}
	var purge []store.TopicTxStats
	var items, chunks, convs int64
	for _, r := range recs {
		if r.Kind != store.TopicTxConnectorPurge {
			continue
		}
		purge = append(purge, r)
		if !r.Committed {
			continue
		}
		items += r.Rows(store.TopicTableItems)
		chunks += r.Rows(store.TopicTableChunks)
		convs += r.Rows(store.TopicTableConversations)
		for i := range kinds {
			if kinds[i].of(r) {
				kinds[i].n++
				kinds[i].longest = max(kinds[i].longest, r.LockHold)
			}
		}
	}
	var wantItems, wantChunks int64
	for _, c := range doomed {
		wantItems += int64(len(c.items))
		wantChunks += int64(len(c.chunks))
	}
	if items != wantItems || chunks != wantChunks || convs != int64(len(doomed)) {
		t.Errorf("committed purge batches deleted %d items, %d chunks and %d conversations, want %d, %d and %d",
			items, chunks, convs, wantItems, wantChunks, len(doomed))
	}
	for _, k := range kinds {
		t.Logf("%s: %d batches, longest hold %s", k.name, k.n, k.longest)
		if k.n == 0 {
			t.Errorf("no committed purge batch deleted %s", k.name)
		}
	}
	if err := testkit.CheckTopicTxHolds(purge); err != nil {
		t.Errorf("purge transaction holds: %v", err)
	}
}
