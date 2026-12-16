package store_test

// Scope: Cutover Purge batches (store.RunConnectorPurgeBatch) over a running
// purge's unfinished set: bounded drains of several conversations with a
// full-schema audit, refusals, the batch's model set, batch spacing beside
// Topic batches, and resumption after a failed batch and a reopen. cpRun
// relates each batch's record to the rows it changed; the record hook's
// shared checks bound every batch and attempt. The purge statements' plans
// are in schema_plan_test.go and the strict hold check in
// connector_purge_hold_test.go (release tag); fixing, refusing and
// completing a purge are not the store's.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// cpModel is the purge fixtures' active embedding model, and cpPer the items
// and chunks one batch can delete under it alone.
const (
	cpModel = testkit.UpgradeFakeModelIDAlpha
	cpPer   = store.TopicVectorDeleteAllowance
)

// cpConv is a seeded conversation and the ids stored under it.
type cpConv struct {
	source, scope string
	items, chunks []int64
}

func (c cpConv) ref() string { return c.source + ":" + c.scope }

// cpShape is what cpSeed stores in a conversation: messages 1..items (every
// fourth with no vector), annotations(n) annotations on message n, chunks of
// width messages sliding one message at a time over messages 3.. (so
// neighbours overlap), and marks thread marks and members memberships.
type cpShape struct {
	items, width, marks, members int
	annotations                  func(n int) int
}

// cpOpenIn opens a store on dir as tpTimedIn does, with cpModel active.
func cpOpenIn(t *testing.T, dir string) (*store.Store, *testkit.TopicTxRecorder, *tpFakeTime) {
	t.Helper()
	s, rec, clock := tpTimedIn(t, dir)
	must(t, s.SetActiveModelID(context.Background(), cpModel), "SetActiveModelID")
	return s, rec, clock
}

// cpSeed stores a conversation of source's native scope through the store's
// own writes: its items with their connector rows, posters, chunk work (as
// ingest enqueues it), vectors and annotations, a reply stored before its root (so the scope has
// a thread grouping generation), its chunks, its thread marks and ingest
// state, and its memberships and snapshot.
func cpSeed(t *testing.T, s *store.Store, source, scope string, sh cpShape) cpConv {
	t.Helper()
	ctx := context.Background()
	c := cpConv{source: source, scope: scope}
	poster := source + ":" + testkit.ContractPosterNative
	must(t, s.UpsertConversation(ctx, store.ConversationDescriptor{
		Instance: source, NativeID: scope, Kind: string(ingest.ConversationPublicChannel),
	}), "UpsertConversation")
	msgs := make([]coretype.Item, sh.items+1)
	insert := func(n int, metadata, regroup string) {
		text := fmt.Sprintf("message %d of %s", n, c.ref())
		external := testkit.FakeExternalID(scope, testkit.ContractMessageID(n))
		it, err := s.InsertConnectorItem(ctx, store.ConnectorItemInsert{
			Item: coretype.Item{
				Source: source, ExternalID: external, Scope: scope,
				Timestamp: rkAt(n), Author: poster, Text: text, MetadataJSON: metadata,
			},
			ConversationRef: c.ref(), RawTextHash: core.RawTextHash(text), Posters: []string{poster},
			AuthorName: "Poster of " + source, RegroupThreadKey: regroup,
			Pending: []store.PendingWork{{Kind: coretype.PendingChunk, EnqueuedAt: rkAt(n),
				PayloadJSON: cpJSON(t, map[string]string{"source": source, "external_id": external})}},
		})
		must(t, err, "InsertConnectorItem")
		msgs[n] = it
		c.items = append(c.items, it.ID)
	}
	if sh.items >= 2 {
		root := testkit.ContractMessageID(1)
		insert(2, keyedMeta(t, root), "")
		insert(1, keyedMeta(t, root), root)
	}
	for n := 3; n <= sh.items; n++ {
		insert(n, connectorMeta(t), "")
	}
	for n := 1; n <= sh.items; n++ {
		if n%4 != 0 {
			skipped, err := s.WriteEmbedding(ctx, store.Embedding{ID: msgs[n].ID, Kind: store.EmbeddingKindItem,
				Source: source, Scope: scope, ModelID: cpModel, Text: msgs[n].Text, Vector: testkit.TopicStoreVector(n)})
			if err != nil || skipped {
				t.Fatalf("WriteEmbedding: skipped %v, %v", skipped, err)
			}
		}
		tags := make([]string, sh.annotations(n))
		for i := range tags {
			tags[i] = fmt.Sprintf("tag-%d", i)
		}
		if len(tags) > 0 {
			_, err := s.AttachAnnotations(ctx, msgs[n].ID, tags, nil)
			must(t, err, "AttachAnnotations")
		}
	}
	gen, err := s.ThreadGroupingGeneration(ctx, source, scope)
	must(t, err, "ThreadGroupingGeneration")
	for first := 3; sh.width > 0 && first+sh.width-1 <= sh.items; first++ {
		span := msgs[first : first+sh.width]
		w := store.ChunkWrite{Source: source, Scope: scope, ThreadGroupingGeneration: gen, ModelID: cpModel,
			TSStart: span[0].Timestamp, TSEnd: span[len(span)-1].Timestamp, Vector: testkit.TopicStoreVector(1000 + first)}
		for _, it := range span {
			w.ConstituentItemIDs = append(w.ConstituentItemIDs, it.ID)
			w.ConstituentTexts = append(w.ConstituentTexts, it.Text)
			w.ConstituentMetadata = append(w.ConstituentMetadata, it.MetadataJSON)
		}
		w.ChunkText = strings.Join(w.ConstituentTexts, "\n")
		ch, skipped, err := s.WriteChunk(ctx, w)
		if err != nil || skipped {
			t.Fatalf("WriteChunk: skipped %v, %v", skipped, err)
		}
		c.chunks = append(c.chunks, ch.ID)
	}
	if sh.marks > 0 {
		page := store.IngestPage{ConversationRef: c.ref(), Cursor: "cursor", At: testkit.ContractEpoch}
		for i := range sh.marks {
			page.ThreadMarks = append(page.ThreadMarks, store.ThreadMark{ConversationRef: c.ref(),
				RootID: fmt.Sprintf("root-%d", i), RootAt: rkAt(i), LatestReplyID: fmt.Sprintf("reply-%d", i), LatestReplyAt: rkAt(i + 1)})
		}
		must(t, s.RecordIngestPage(ctx, page), "RecordIngestPage")
	}
	if sh.members > 0 {
		in := store.MembershipInput{Complete: true}
		for i := range sh.members {
			in.Members = append(in.Members, fmt.Sprintf("%s:M%d", source, i))
		}
		_, err := s.ApplyMembershipReport(ctx, c.ref(), in, testkit.ContractEpoch)
		must(t, err, "ApplyMembershipReport")
	}
	return c
}

// cpSeedLogs stores logs a purge keeps although they name its items: a
// query log with results, a Topic query log and an invocation log.
func cpSeedLogs(t *testing.T, s *store.Store, items []int64) {
	t.Helper()
	ctx := context.Background()
	must(t, s.InsertQueryLog(ctx, store.QueryLogRecord{
		RequestID: "0c6f2b0e-8a5f-4d6e-9b1a-3c2d4e5f6a7b", Timestamp: 1, Surface: "cli", Text: "q", Mode: "hybrid",
		FiltersJSON: "{}", K: 10, HalfLifeDays: 30, ResultCount: 2,
	}, []store.QueryResultRow{{Rank: 1, ItemID: items[0], Score: 0.5}, {Rank: 2, ItemID: items[1], Score: 0.25}}), "InsertQueryLog")
	must(t, s.InsertTopicQueryLog(ctx, store.TopicQueryLogRecord{
		RequestID: "1d7a3c1f-9b6a-4e7f-8c2b-4d3e5f6a7b8c", Timestamp: 1, Surface: "cli", Operation: "topic_lookup", TopicParamsJSON: "{}",
	}), "InsertTopicQueryLog")
	must(t, s.InsertInvocationLog(ctx, store.InvocationLogRecord{
		Timestamp: 1, Surface: "cli", RejectionClass: "parse", RawInput: "[]", ErrorText: "refused",
	}, 10), "InsertInvocationLog")
}

// cpStartPurge records instance's running purge with convs as its fixed
// unfinished set: the lifecycle's rows (migration 022), written directly.
func cpStartPurge(t *testing.T, db *sql.DB, instance string, convs ...cpConv) {
	t.Helper()
	cpExec(t, db, `INSERT INTO connector_purges (instance, state, fixed_at, conversation_count) VALUES (?, ?, 1, ?)`,
		instance, store.ConnectorPurgeRunning, len(convs))
	for _, c := range convs {
		cpExec(t, db, `INSERT INTO connector_purge_conversations (instance, conversation_ref) VALUES (?, ?)`, instance, c.ref())
	}
}

func cpExec(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// cpJSON is v as a JSON array, [] for a nil slice.
func cpJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	must(t, err, "marshal")
	if string(raw) == "null" {
		return "[]"
	}
	return string(raw)
}

// cpCond is a condition naming rows of one table, with its arguments.
type cpCond struct {
	where string
	args  []any
}

// cpDoomed is, per table that holds the conversations' rows, the condition
// naming them: by their items, chunks, conversation or thread grouping key,
// and their entries' vectors under models. Of no conversations, it names no
// row, so cpSnapshot reads those tables whole.
func cpDoomed(t *testing.T, convs []cpConv, models []string) map[string]cpCond {
	t.Helper()
	var items, chunks []int64
	var refs, keys, rowKeys []string
	for _, c := range convs {
		items, chunks = append(items, c.items...), append(chunks, c.chunks...)
		refs = append(refs, c.ref())
		keys = append(keys, store.ThreadGroupingKey(c.source, c.scope))
		for _, m := range models {
			for _, id := range c.items {
				rowKeys = append(rowKeys, store.EmbeddingRowKey(store.EmbeddingKindItem, id, m))
			}
			for _, id := range c.chunks {
				rowKeys = append(rowKeys, store.EmbeddingRowKey(store.EmbeddingKindChunk, id, m))
			}
		}
	}
	in := func(col string, v any) cpCond {
		return cpCond{col + ` IN (SELECT value FROM json_each(?))`, []any{cpJSON(t, v)}}
	}
	byRef := in("conversation_ref", refs)
	return map[string]cpCond{
		"items":           in("id", items),
		"annotations":     in("item_id", items),
		"connector_items": in("item_id", items),
		"chunks":          in("id", chunks),
		// Item FTS rows are keyed by the item id, chunk rows by the negated chunk id.
		"search_fts": {`rowid IN (SELECT value FROM json_each(?)) OR -rowid IN (SELECT value FROM json_each(?))`,
			[]any{cpJSON(t, items), cpJSON(t, chunks)}},
		"embeddings":                    in("row_key", rowKeys),
		"item_conversation_counts":      in(`source || ':' || scope`, refs),
		"service_metadata":              in("key", keys),
		"connector_thread_state":        byRef,
		"conversation_ingest_state":     byRef,
		"memberships":                   byRef,
		"membership_snapshots":          byRef,
		"connector_purge_conversations": byRef,
		"conversations":                 in("ref", refs),
	}
}

// cpKept are the tables a purge leaves as they were, though some name its
// items or posters: logs, posters and names, pending work, Topics, connector
// configuration and the purge record itself. Every per-owner Topic index is
// kept too.
var cpKept = []string{
	"posters", "poster_names", "observation_sequence", "pending_work",
	"query_log", "query_results", "topic_query_log", "invocation_log", "enforcement_latch",
	"topic_owners", "topics", "topic_keys", "topic_values", "topic_stages", "topic_vectors",
	"topic_embedding_state", "topic_key_version_counter",
	"connector_health", "connector_credentials", "connector_credential_request_counts", "connector_tenants",
	"connector_rate_limits", "connector_list_exclusions", "connector_purges", "connector_purge_population",
	"upgrade_state",
}

// cpSnapshot reads every table but the batch-spacing record (and virtual
// tables' shadow tables, which go with them): of a table in doomed, the rows
// its condition does not name; of a kept table, all of it. A table it cannot
// classify fails the test, so no new table escapes the audit.
func cpSnapshot(t *testing.T, db *sql.DB, doomed map[string]cpCond) map[string][]string {
	t.Helper()
	virtual := tpStrings(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND sql LIKE 'CREATE VIRTUAL TABLE%'`)
	out := map[string][]string{}
	for _, name := range tpStrings(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite%'`) {
		if name == "topic_batch_spacing" || slices.ContainsFunc(virtual, func(v string) bool { return strings.HasPrefix(name, v+"_") }) {
			continue
		}
		c, ok := doomed[name]
		switch {
		case ok:
			out[name] = cpRows(t, db, `SELECT * FROM `+name+` WHERE NOT (`+c.where+`)`, c.args...)
		case slices.Contains(cpKept, name) || slices.Contains(virtual, name) && strings.HasPrefix(name, "topic_"):
			out[name] = cpRows(t, db, `SELECT * FROM `+name)
		default:
			t.Errorf("table %s is not classified for the purge audit", name)
		}
	}
	return out
}

// cpRows renders every row q returns, sorted.
func cpRows(t *testing.T, db *sql.DB, q string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(q, args...)
	must(t, err, q)
	defer rows.Close()
	cols, err := rows.Columns()
	must(t, err, q)
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		must(t, rows.Scan(ptrs...), q)
		out = append(out, fmt.Sprintf("%v", vals))
	}
	must(t, rows.Err(), q)
	slices.Sort(out)
	return out
}

// cpAudit checks that no row doomed names is left and that every other row
// is as cpSnapshot read it before the purge.
func cpAudit(t *testing.T, db *sql.DB, before map[string][]string, doomed map[string]cpCond) {
	t.Helper()
	for table, c := range doomed {
		if n := tpInt(t, db, `SELECT COUNT(*) FROM `+table+` WHERE `+c.where, c.args...); n != 0 {
			t.Errorf("%s: %d rows of the purged conversations left", table, n)
		}
	}
	after := cpSnapshot(t, db, doomed)
	for table, rows := range before {
		if !slices.Equal(rows, after[table]) {
			t.Errorf("%s: rows the purge keeps changed (%d rows before, %d after)", table, len(rows), len(after[table]))
		}
	}
}

// cpTally is what is left of a conversation: its rows per table that holds
// them (cpDoomed), and its item count as "counted".
type cpTally map[string]int64

func cpTallies(t *testing.T, db *sql.DB, convs []cpConv, models []string) []cpTally {
	t.Helper()
	out := make([]cpTally, len(convs))
	for i, c := range convs {
		out[i] = cpTally{"counted": tpInt(t, db,
			`SELECT COALESCE(SUM(n), 0) FROM item_conversation_counts WHERE source = ? AND scope = ?`, c.source, c.scope)}
		for table, cond := range cpDoomed(t, []cpConv{c}, models) {
			out[i][table] = tpInt(t, db, `SELECT COUNT(*) FROM `+table+` WHERE `+cond.where, cond.args...)
		}
	}
	return out
}

// cpStmtRows is the rows rec's statements of one table and kind changed.
func cpStmtRows(rec store.TopicTxStats, table store.TopicTable, kind store.TopicStmtKind) int64 {
	var n int64
	for _, st := range rec.Statements {
		if st.Table == table && st.Kind == kind {
			n += st.Rows
		}
	}
	return n
}

// cpRun runs one batch of instance's purge and relates its record to the
// rows it changed in doomed, whose vectors under models it purges: each
// table class's recorded rows are the rows gone, with one item-count change
// per item and a vector slot reserved per item and chunk for each model, and
// a batch changes one conversation at most. After it, each conversation's
// record and unfinished entry are both there or both gone, nothing of a gone
// conversation is left, and each item count matches its items.
func cpRun(t *testing.T, s *store.Store, instance string, doomed []cpConv, models []string) store.ConnectorPurgeBatch {
	t.Helper()
	before := cpTallies(t, s.DB(), doomed, models)
	res, err := s.RunConnectorPurgeBatch(context.Background(), instance)
	must(t, err, "RunConnectorPurgeBatch")
	after := cpTallies(t, s.DB(), doomed, models)
	rec := res.Tx
	if rec.Kind != store.TopicTxConnectorPurge || !rec.Committed || rec.EarlyAttempt {
		t.Fatalf("batch record %+v, want a committed purge batch", rec)
	}
	gone, touched := cpTally{}, 0
	for i, c := range doomed {
		changed := false
		for k, v := range before[i] {
			if d := v - after[i][k]; d != 0 {
				gone[k] += d
				changed = true
			}
		}
		if changed {
			touched++
		}
		a := after[i]
		if a["conversations"] != a["connector_purge_conversations"] {
			t.Errorf("%s: %d conversation records and %d unfinished entries after a batch", c.ref(), a["conversations"], a["connector_purge_conversations"])
		}
		if a["counted"] != a["items"] {
			t.Errorf("%s: item count %d with %d items left", c.ref(), a["counted"], a["items"])
		}
		for k, v := range a {
			if a["conversations"] == 0 && v != 0 {
				t.Errorf("%s is gone with %d %s left", c.ref(), v, k)
			}
		}
	}
	if touched > 1 {
		t.Errorf("one batch changed %d conversations", touched)
	}
	if gone["items"]+gone["chunks"] > 0 && rec.VectorModels != int64(len(models)) {
		t.Errorf("a batch deleting entries had %d models in its set, want %d", rec.VectorModels, len(models))
	}
	for _, r := range []struct {
		what               string
		recorded, observed int64
	}{
		{"items", rec.Rows(store.TopicTableItems), gone["items"]},
		{"chunks", rec.Rows(store.TopicTableChunks), gone["chunks"]},
		{"annotations", rec.Rows(store.TopicTableAnnotations), gone["annotations"]},
		{"connector rows", rec.Rows(store.TopicTableConnectorItems), gone["connector_items"]},
		{"FTS rows", rec.Rows(store.TopicTableSearchFTS), gone["search_fts"]},
		{"vectors removed", rec.VectorsRemoved, gone["embeddings"]},
		{"vector slots reserved", rec.VectorsReserved, (gone["items"] + gone["chunks"]) * rec.VectorModels},
		{"item-count changes", rec.Rows(store.TopicTableItemCounts), gone["items"]},
		{"item-count decrements", gone["counted"], gone["items"]},
		{"item-count rows deleted", cpStmtRows(rec, store.TopicTableItemCounts, store.TopicStmtDelete), gone["item_conversation_counts"]},
		{"thread marks", rec.Rows(store.TopicTableThreadState), gone["connector_thread_state"]},
		{"memberships", rec.Rows(store.TopicTableMemberships), gone["memberships"]},
		{"thread grouping generations", rec.Rows(store.TopicTableServiceMetadata), gone["service_metadata"]},
		{"ingest states", rec.Rows(store.TopicTableIngestState), gone["conversation_ingest_state"]},
		{"membership snapshots", rec.Rows(store.TopicTableMembershipSnapshots), gone["membership_snapshots"]},
		{"conversations", rec.Rows(store.TopicTableConversations), gone["conversations"]},
		{"unfinished entries", rec.BookkeepingRows(store.TopicBookConnectorPurgeConversation), gone["connector_purge_conversations"]},
	} {
		if r.recorded != r.observed {
			t.Errorf("a batch recorded %d %s; %d went", r.recorded, r.what, r.observed)
		}
	}
	return res
}

// cpDrain runs instance's batches through cpRun until none remains and
// returns their records.
func cpDrain(t *testing.T, s *store.Store, instance string, doomed []cpConv, models []string) []store.TopicTxStats {
	t.Helper()
	var recs []store.TopicTxStats
	for {
		res := cpRun(t, s, instance, doomed, models)
		recs = append(recs, res.Tx)
		if !res.Remaining {
			return recs
		}
		if len(recs) > 200 {
			t.Fatalf("the purge still had work after %d batches", len(recs))
		}
	}
}

// cpBusyShape needs every kind of purge batch under cpModel: chunk-only
// batches, items with their residual chunks, a newest item whose
// annotations fit no batch, and thread and membership tails longer than
// one batch.
func cpBusyShape() cpShape {
	sh := cpShape{items: 2*cpPer + cpPer/2 + 2, width: 4,
		marks: store.TopicRowBudget * 3 / 2, members: store.TopicRowBudget * 6 / 5}
	sh.annotations = func(n int) int {
		if n == sh.items { // the newest item, deleted first, fits no batch with its annotations
			return store.TopicRowBudget * 11 / 10
		}
		return n % 5
	}
	return sh
}

func TestConnectorPurge_DrainsConversationsInBoundedBatches(t *testing.T) {
	s, rec, _ := cpOpenIn(t, t.TempDir())
	work := testkit.ContractInstance
	big := cpBusyShape()
	small := cpShape{items: cpPer / 2, width: 2, marks: 3, members: 2, annotations: func(n int) int { return n % 3 }}
	doomed := []cpConv{
		cpSeed(t, s, work, testkit.ContractConversationNative, big),
		cpSeed(t, s, work, testkit.ContractConversationNativeOther, small),
		cpSeed(t, s, work, testkit.ContractConversationNativeExcluded, cpShape{}), // nothing stored under it
	}
	// Kept: the instance's other conversation, another instance's conversation
	// of the first one's native ID, logs naming purged items, a Topic, the
	// visibility latch, and the purged items' posters and chunk work.
	cpSeed(t, s, work, "C0EXAMPLE04", small)
	cpSeed(t, s, testkit.ContractInstanceOther, testkit.ContractConversationNative, small)
	cpSeedLogs(t, s, doomed[0].items)
	tpDistinct(t, s, tpOwnerA, tpKeyOne, 3)
	_, err := s.SetEnforcementLatch(context.Background())
	must(t, err, "SetEnforcementLatch")
	cpStartPurge(t, s.DB(), work, doomed...)
	doom := cpDoomed(t, doomed, []string{cpModel})
	before := cpSnapshot(t, s.DB(), doom)
	for _, table := range []string{"query_log", "query_results", "topic_query_log", "invocation_log", "posters", "poster_names",
		"topics", "topic_values", "enforcement_latch", "pending_work"} {
		if len(before[table]) == 0 {
			t.Fatalf("the fixture stores no %s rows for the purge to keep", table)
		}
	}

	recs := cpDrain(t, s, work, doomed, []string{cpModel})

	var chunks, items, splits, marks, members, absent int
	for _, r := range recs {
		if r.Rows(store.TopicTableChunks) > 0 {
			chunks++
		}
		if r.Rows(store.TopicTableItems) > 0 {
			items++
		}
		if r.Rows(store.TopicTableAnnotations) > 0 && r.Rows(store.TopicTableItems)+r.Rows(store.TopicTableChunks) == 0 {
			splits++
		}
		if r.Rows(store.TopicTableThreadState) > 0 {
			marks++
		}
		if r.Rows(store.TopicTableMemberships) > 0 {
			members++
		}
		if r.VectorsReserved > r.VectorsRemoved {
			absent++
		}
	}
	if chunks < 2 || items < 2 || splits == 0 || marks < 2 || members < 2 || absent == 0 {
		t.Errorf("%d batches: %d deleted chunks, %d items, %d only a head item's annotations, %d thread marks, %d memberships, "+
			"%d reserved absent vectors; want several of each kind, and one of the last two",
			len(recs), chunks, items, splits, marks, members, absent)
	}
	cpAudit(t, s.DB(), before, doom)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestConnectorPurge_RefusesWithoutARunningPurge(t *testing.T) {
	work := testkit.ContractInstance
	for _, tc := range []struct {
		name, instance string
		purge          string // the instance's connector_purges row, "" for none
		want           error
	}{
		{"an invalid instance name", work + ":" + testkit.ContractConversationNative, "", ident.ErrInstanceChar},
		{"no purge", work, "", store.ErrConnectorPurgeNotRunning},
		{"a pending purge", work, `(instance, state) VALUES (?, 'pending')`, store.ErrConnectorPurgeNotRunning},
		{"a refused purge", work, `(instance, state, refused_at, refused_population_size) VALUES (?, 'refused', 1, 1)`,
			store.ErrConnectorPurgeNotRunning},
		{"a done purge", work, `(instance, state, fixed_at, conversation_count, completed_at) VALUES (?, 'done', 1, 1, 2)`,
			store.ErrConnectorPurgeNotRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, _ := cpOpenIn(t, t.TempDir())
			c := cpSeed(t, s, work, testkit.ContractConversationNative,
				cpShape{items: 4, width: 2, marks: 1, members: 1, annotations: func(int) int { return 1 }})
			if tc.purge != "" {
				cpExec(t, s.DB(), `INSERT INTO connector_purges `+tc.purge, work)
				cpExec(t, s.DB(), `INSERT INTO connector_purge_conversations (instance, conversation_ref) VALUES (?, ?)`, work, c.ref())
			}
			none := cpDoomed(t, nil, nil)
			before := cpSnapshot(t, s.DB(), none)

			_, err := s.RunConnectorPurgeBatch(context.Background(), tc.instance)

			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			for _, v := range []string{tc.instance, testkit.ContractConversationNative} {
				if strings.Contains(err.Error(), v) {
					t.Errorf("the refusal %q echoes %q", err, v)
				}
			}
			if got := tpSpacingMS(t, s.DB()); got != -1 {
				t.Errorf("a refused batch wrote the spacing end %d", got)
			}
			cpAudit(t, s.DB(), before, none)
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

// cpUpgradeVectors stores a vector of every item and chunk of convs under
// model, as an upgrade's re-embed writes them.
func cpUpgradeVectors(t *testing.T, s *store.Store, model string, convs ...cpConv) {
	t.Helper()
	var es []store.UpgradeEmbedding
	for _, c := range convs {
		for _, id := range c.items {
			es = append(es, store.UpgradeEmbedding{Kind: store.EmbeddingKindItem, ID: id, Source: c.source, Scope: c.scope,
				Text: tpStrings(t, s.DB(), `SELECT text FROM items WHERE id = ?`, id)[0], Vector: testkit.TopicStoreVector(int(id))})
		}
		for _, id := range c.chunks {
			es = append(es, store.UpgradeEmbedding{Kind: store.EmbeddingKindChunk, ID: id, Source: c.source, Scope: c.scope,
				Text: tpStrings(t, s.DB(), `SELECT chunk_text FROM chunks WHERE id = ?`, id)[0], Vector: testkit.TopicStoreVector(-int(id))})
		}
	}
	skipped, err := s.WriteUpgradeEmbeddings(context.Background(), model, es)
	if err != nil || skipped != 0 {
		t.Fatalf("WriteUpgradeEmbeddings(%s): skipped %d, %v", model, skipped, err)
	}
}

func TestConnectorPurge_ModelSet(t *testing.T) {
	alpha, beta, gamma := cpModel, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDGamma
	for _, tc := range []struct {
		name string
		// upgrade records the upgrade in progress.
		upgrade      func(w *availability.UpgradeStateSQLWriter) error
		purged, kept []string
	}{
		{"a recorded target keeps other models' leftovers",
			func(w *availability.UpgradeStateSQLWriter) error { return w.SetInProgressFor(beta, 0, 1) },
			[]string{alpha, beta}, []string{gamma}},
		{"a legacy row purges every model the entries have",
			func(w *availability.UpgradeStateSQLWriter) error { return w.SetInProgress(0, 1) },
			[]string{alpha, beta, gamma}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, rec, _ := cpOpenIn(t, t.TempDir())
			work := testkit.ContractInstance
			shape := cpShape{items: cpPer + cpPer/2, width: 3, marks: 2, members: 2, annotations: func(n int) int { return n % 2 }}
			doomed := cpSeed(t, s, work, testkit.ContractConversationNative, shape)
			kept := cpSeed(t, s, work, testkit.ContractConversationNativeOther, shape)
			cpUpgradeVectors(t, s, beta, doomed, kept)
			cpUpgradeVectors(t, s, gamma, doomed, kept)
			must(t, tc.upgrade(availability.NewUpgradeStateWriter(s.DB())), "record the upgrade")
			cpStartPurge(t, s.DB(), work, doomed)
			doom := cpDoomed(t, []cpConv{doomed}, tc.purged)
			before := cpSnapshot(t, s.DB(), doom)

			recs := cpDrain(t, s, work, []cpConv{doomed}, tc.purged)

			if len(recs) < 3 {
				t.Errorf("%d batches, want several under %d models", len(recs), len(tc.purged))
			}
			// Every vector of the purged models went (cpAudit); the kept
			// models' vectors of purged entries are left, as before.
			cpAudit(t, s.DB(), before, doom)
			if left := cpTallies(t, s.DB(), []cpConv{doomed}, tc.kept)[0]["embeddings"]; int(left) != len(tc.kept)*(len(doomed.items)+len(doomed.chunks)) {
				t.Errorf("%d vectors of the purged entries left under %v, want all of them", left, tc.kept)
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}

func TestConnectorPurge_SpacedFromTopicBatchesWithTheLockReleased(t *testing.T) {
	ctx := context.Background()
	s, rec, clock := cpOpenIn(t, t.TempDir())
	work := testkit.ContractInstance
	c := cpSeed(t, s, work, testkit.ContractConversationNative,
		cpShape{items: 2 * cpPer, width: 2, marks: 1, members: 1, annotations: func(int) int { return 0 }})
	cpStartPurge(t, s.DB(), work, c)
	doomed := []cpConv{c}
	models := []string{cpModel}
	// During each wait another writer commits, and finds the last committed
	// batch's spacing end.
	var lastEnd time.Time
	clock.onSleep = func(context.Context, time.Duration) {
		if got := tpSpacingMS(t, s.DB()); got != lastEnd.UnixMilli() {
			t.Errorf("during a wait the spacing end is %d, want the last batch's %d", got, lastEnd.UnixMilli())
		}
		must(t, s.InsertInvocationLog(context.Background(), store.InvocationLogRecord{
			Timestamp: 1, Surface: "cli", RejectionClass: "parse", RawInput: "[]", ErrorText: "refused"}, 10), "write during the wait")
	}
	topic := func() {
		r, err := tpBatch(ctx, s, store.TopicTxCleanup, nil)
		if err != nil || !r.Committed {
			t.Fatalf("Topic batch: committed %v, %v", r.Committed, err)
		}
		lastEnd = r.SpacingEnd
	}
	purge := func() { lastEnd = cpRun(t, s, work, doomed, models).Tx.SpacingEnd }
	topic()
	purge()
	topic()
	purge()
	purge()
	if want := slices.Repeat([]time.Duration{store.TopicBatchSpacing}, 4); !slices.Equal(clock.Waits(), want) {
		t.Errorf("waits %v, want %v", clock.Waits(), want)
	}

	// A batch cancelled during its wait changes nothing; the next one resumes.
	cctx, cancel := context.WithCancel(ctx)
	clock.onSleep = func(context.Context, time.Duration) { cancel() }
	was := cpTallies(t, s.DB(), doomed, models)
	_, err := s.RunConnectorPurgeBatch(cctx, work)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled batch: err = %v, want context.Canceled", err)
	}
	if last := rec.Records()[len(rec.Records())-1]; !last.EarlyAttempt || last.Committed {
		t.Errorf("the cancelled batch's record %+v, want an early attempt", last)
	}
	if got := tpSpacingMS(t, s.DB()); got != lastEnd.UnixMilli() {
		t.Errorf("after the cancelled batch the spacing end is %d, want %d", got, lastEnd.UnixMilli())
	}
	if now := cpTallies(t, s.DB(), doomed, models); !slices.EqualFunc(was, now, func(a, b cpTally) bool { return fmt.Sprint(a) == fmt.Sprint(b) }) {
		t.Errorf("the cancelled batch changed %v to %v", was, now)
	}
	clock.onSleep = nil
	cpDrain(t, s, work, doomed, models)
	testkit.CheckTopicTxUntagged(t, rec.Records())
}

func TestConnectorPurge_ResumesFromCommittedBatches(t *testing.T) {
	work := testkit.ContractInstance
	models := []string{cpModel}
	for _, tc := range []struct {
		name  string
		fault string // the table whose delete fails, "" for none
	}{
		{"an item batch fails", "items"},
		{"a tail batch fails", "memberships"},
		{"a last step fails", "conversations"},
		{"reopened with the unfinished set empty", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s, first, _ := cpOpenIn(t, dir)
			shape := cpShape{items: cpPer + cpPer/2, width: 3, marks: store.TopicRowBudget, members: store.TopicRowBudget / 2,
				annotations: func(n int) int { return n % 3 }}
			doomed := []cpConv{
				cpSeed(t, s, work, testkit.ContractConversationNative, shape),
				cpSeed(t, s, work, testkit.ContractConversationNativeOther, shape),
			}
			cpStartPurge(t, s.DB(), work, doomed...)
			doom := cpDoomed(t, doomed, models)
			before := cpSnapshot(t, s.DB(), doom)

			if tc.fault != "" {
				cpExec(t, s.DB(), `CREATE TRIGGER cp_fault BEFORE DELETE ON `+tc.fault+
					` BEGIN SELECT RAISE(ABORT, 'test: injected failure'); END`)
				// Batches commit until one reaches the failing delete; it rolls
				// back whole, and the earlier batches stay committed.
				for committed := 0; ; committed++ {
					was, spacing := cpTallies(t, s.DB(), doomed, models), tpSpacingMS(t, s.DB())
					res, err := s.RunConnectorPurgeBatch(context.Background(), work)
					if err == nil && !res.Remaining {
						t.Fatalf("the purge finished after %d batches without reaching the failing delete", committed+1)
					}
					if err == nil {
						continue
					}
					if committed == 0 || res.Tx.Committed {
						t.Fatalf("failed batch after %d committed: record %+v, %v", committed, res.Tx, err)
					}
					now := cpTallies(t, s.DB(), doomed, models)
					if fmt.Sprint(was) != fmt.Sprint(now) || tpSpacingMS(t, s.DB()) != spacing {
						t.Errorf("the failed batch changed %v to %v", was, now)
					}
					break
				}
				cpExec(t, s.DB(), `DROP TRIGGER cp_fault`)
			} else {
				cpDrain(t, s, work, doomed, models)
			}
			testkit.CheckTopicTxUntagged(t, first.Records())
			must(t, s.Close(), "Close")

			s, rec, _ := tpTimedIn(t, dir)
			last := cpDrain(t, s, work, doomed, models)
			cpAudit(t, s.DB(), before, doom)
			if tc.fault == "" && (len(last) != 1 || last[0].BudgetRows() != 0 || last[0].VectorModels != 0) {
				t.Errorf("a batch with the unfinished set empty: %+v, want no rows changed and no model read", last)
			}
			testkit.CheckTopicTxUntagged(t, rec.Records())
		})
	}
}
