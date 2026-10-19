package store

// The Topic lexical read: words against one owner's value index and key
// index (SR-2.2, SR-2.3, SR-3.4, SR-6.2, SR-6.5; Resolutions 15, 51, 56, 59
// and 64; the SRD's "Tokenless FTS5 phrases" and "Lexical search with key
// documents"). Design: docs/architecture/topics.md, the "Lexical matching
// and scoring" section.
//
// # The lexical document
//
// A value's lexical document is two rows that are matched and scored as one
// document: its row in the owner's value index (topic_value_fts_<n>, keyed
// by value number, whose text is the value's bytes) and its Topic's row in
// the owner's key index (topic_key_fts_<n>, keyed by Topic, whose text is
// the Topic's keys in key order, separated by U+000A). Both names come from
// topicIndexTables, which derives them from the internal owner number
// alone, never from caller text.
//
// # Words
//
// The query words are the text's whitespace-split tokens (strings.Fields,
// as message search splits them), each matched as one FTS5 phrase quoted by
// quoteFTSPhrase, the quoting message search uses, so no input can inject an
// operator. A U+0000 inside a word is replaced by a space first: FTS5 reads
// its expression up to the first NUL, and the tokenizer treats U+0000 as a
// separator, so the phrase means the same. A word that FTS5's own tokenizer,
// with the owner indexes' settings, turns into no token is tokenless and is
// dropped before anything is matched (topicTokenizer); no Go-side character
// class decides it. A query whose words are all tokenless matches nothing,
// an empty result and no error, as FTS5 treats an empty phrase within one
// table.
//
// # Matching
//
// All-words form: a live value in scope matches when every remaining word
// matches its value-index row or its Topic's key-document row. Any-word form
// (the OR form Epic 15a's hybrid leg calls): when any remaining word matches
// either row. A word that tokenizes to several tokens is one phrase and
// matches inside a single row, never across the two. Across Topics, one value
// MATCH combines every phrase; Topics whose key document matches a word add
// candidates using only the phrases their keys do not satisfy. Within one
// Topic, every value shares the same key document: key_words finds the words
// it satisfies, then one value MATCH combines the remaining phrases with AND
// or OR. If the key document alone satisfies the query, every scoped value is
// a candidate.
// Both forms include values still stored under merged sources; shared
// placement joins them to the survivor's keys and reports visible positions.
//
// # Score
//
// The score is the negated bm25(), with default parameters, of the value's
// row plus that of its Topic's key-document row, each computed for all the
// remaining words joined by OR over its own index, and 0 for a row that
// matches none of them. For a value whose own row holds every word and whose
// Topic's keys hold none this is exactly message lexical search's score for
// that row, -bm25() of one MATCH over a table of one text column, under the
// same statistics. Higher is better.
//
// # Statistics
//
// Each index's statistics (document count, average length, per-term document
// counts) cover only the owner's own rows, because the owner's indexes are
// its own (SR-2.3). The value index also holds the rows of staged values and
// of values awaiting purge until they are published or purged, so those rows
// count in the statistics but never match: the liveness predicate is
// topicValueLiveSQL, the one definition (topic_live.go), applied in the
// same statement as the ranking. So scores may shift while a staged write or
// clean-up of the owner is outstanding, and repeat searches over unchanged
// data give identical results, order and scores.
//
// # Order and depth
//
// The order is SR-6.5's total order: score descending, then the folded
// display key ascending (bytewise, which is code-point order), then the
// caller-visible position ascending. A query ranks its top Depth candidates
// (core passes max_total + 1, saturating, on every page of a chain, so the
// last page can tell that results remain beyond the budget) and returns the
// ones strictly after After in that order, at most Take of them. After is
// the (score, folded display key, position) of the last result delivered; the
// score round-trips bit-exactly through the caller's cursor, and equal
// scores only meet because the same arithmetic ran over the same rows.
//
// # Reads
//
// The read runs in one read-only transaction (the read_snapshot.go idiom),
// resolving the single-Topic scope and ranking in one snapshot. Across Topics,
// matching covers the owner's indexes. Within one Topic, matching seeks the
// rowid range of its indexed stored sources, including pending merges, and
// tests exact membership before adding a match.
// Search is bounded by the owner's value cap, not the 1,000-row read bound of
// Topic transactions (topics.md, "The read bounds and the hash index").
// Scoring uses one index cursor per statement, never a separate cursor per
// candidate. When no key document matches, the value MATCH supplies the score
// directly; otherwise the two materialized score CTEs below supply it. A word in a Topic's keys makes each of that Topic's live
// values a match, and the statement ranks them all and
// returns only the top Depth.
// While a physical merge is outstanding, the shared placement rule supplies
// each value's Topic and position. Both key matching and scoring use the
// target's key document, including for rows still stored under the source.
//
// No hit carries a row ID, value number or the owner number; errors never
// hold the owner, a query word or a value.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// topicLexicalSQLTemplate is the lexical read; topicLexicalSQL fills the
// owner's two index names into {V} (value index) and {K} (key index).
// Arguments, by number: 1 owner, 2 the quoted phrases as a JSON array, 3 the
// distinct words a value must match (all of them, or 1), 4 the phrases joined
// by OR, 5 1 for every Topic of the owner, 6 the one Topic's internal
// number (read only when 5 is 0), 7 depth, 8 1 when resuming after a hit,
// 9 10 11 that hit's score, folded display key and position, 12 take.
//
// The owner is in every statement that reads a table shared by owners
// (topic_values by v.owner_id, the Topic and key rows by their join on it),
// beside the MATCH, the ranking and both LIMITs; the two indexes are the
// owner's alone. Scores come from one MATERIALIZED CTE per index (vscore,
// kscore), each running -bm25() once over the index's OR match, so bm25() runs
// over the owner's own statistics and the cost is linear in the matches; the
// general ranking reads them by correlated scalar subqueries (SQLite builds an
// automatic index on the materialized rows for those, but scans them for each
// row when they are LEFT JOINed). A
// correlated per-candidate bm25() subquery is not an option: FTS5 frees its
// bm25 aux data on every re-filter, so each candidate would rescan every
// phrase's posting list, quadratic in the match count.
// The usual value-only match needs one FTS cursor, not one row per matching
// query word and value followed by grouping. Only key-matching Topics need
// supplemental candidates. Their stored sources are enumerated by Topic,
// including pending merges, and missing-word MATCH cursors seek each Topic's
// rowid bounds and check exact membership. A key that satisfies the query
// alone adds its stored values directly. UNION deduplicates candidates that
// match both the value-only and key-assisted branches.
const topicLexicalSQLTemplate = `
	WITH key_words(tid, i) AS MATERIALIZED (
		SELECT {K}.rowid, w.key
		FROM json_each(?2) AS w CROSS JOIN {K} WHERE {K} MATCH w.value
	), key_queries(tid, text) AS MATERIALIZED (
		SELECT tid, (
			SELECT group_concat(w.value, ' AND ') FROM json_each(?2) AS w
			WHERE NOT EXISTS (SELECT 1 FROM key_words kw WHERE kw.tid = kt.tid AND kw.i = w.key)
		) FROM (SELECT DISTINCT tid FROM key_words) kt
	), key_values(tid, vn) AS MATERIALIZED (
		SELECT q.tid, v.value_number FROM key_queries q
		CROSS JOIN topic_values v ON v.topic_id = q.tid AND v.owner_id = ?1
		UNION ALL
		SELECT q.tid, v.value_number FROM key_queries q
		CROSS JOIN topics tp ON tp.merged_into = q.tid AND tp.owner_id = ?1
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id AND v.owner_id = ?1
	), key_ranges(tid, lo, hi) AS MATERIALIZED (
		SELECT tid, min(vn), max(vn) FROM key_values GROUP BY tid
	), cand(vn) AS MATERIALIZED (
		SELECT {V}.rowid FROM {V} WHERE {V} MATCH (
			SELECT group_concat(w.value, CASE WHEN ?3 = 1 THEN ' OR ' ELSE ' AND ' END)
			FROM json_each(?2) AS w
		)
		UNION
		SELECT {V}.rowid FROM key_queries q
		CROSS JOIN key_ranges r ON r.tid = q.tid
		CROSS JOIN {V}
		WHERE ?3 > 1 AND q.text IS NOT NULL AND {V} MATCH COALESCE(q.text, '""')
		AND {V}.rowid >= r.lo AND {V}.rowid <= r.hi
		AND EXISTS (SELECT 1 FROM key_values kv WHERE kv.tid = q.tid AND kv.vn = {V}.rowid)
		UNION
		SELECT kv.vn FROM key_queries q
		CROSS JOIN key_values kv ON kv.tid = q.tid
		WHERE ?3 = 1 OR q.text IS NULL
	), vscore(rid, s) AS MATERIALIZED (
		SELECT rowid, -bm25({V}) FROM {V} WHERE {V} MATCH ?4
	), kscore(rid, s) AS MATERIALIZED (
		SELECT rowid, -bm25({K}) FROM {K} WHERE {K} MATCH ?4
	), ` + topicLexicalRankedSQLTemplate

// Both scopes use the same liveness, placement, score arithmetic and cursor
// order. The candidate source fixes the join order so ranking seeks each
// value by primary key instead of walking the owner's Topics and values.
const topicLexicalRankedSQLTemplate = `ranked AS (
		SELECT v.bytes AS bytes, target.topic_number AS topic_number, k.written AS display_key,
		       k.folded AS folded, ` + topicValuePositionSQL + ` AS position,
		       {SCORE} AS score
		FROM {SOURCE}
		JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = v.owner_id
		JOIN topic_keys k ON k.topic_id = target.topic_id AND k.owner_id = target.owner_id AND k.place = 0
		WHERE v.owner_id = ?1 AND (?5 = 1 OR target.topic_id = ?6) AND ` + topicValueLiveSQL + ` {MATCH}
		ORDER BY score DESC, folded, position LIMIT ?7
	)
	SELECT bytes, score, topic_number, display_key, folded, position FROM ranked
	WHERE ?8 = 0 OR score < ?9 OR (score = ?9 AND (folded > ?10 OR (folded = ?10 AND position > ?11)))
	ORDER BY score DESC, folded, position LIMIT ?12`

// The single-Topic form enumerates only its indexed stored sources. Each
// MATCH seeks their rowid range and tests exact membership for interleaved
// values and merged sources. Matching uses one cursor for the phrases the
// shared key document does not satisfy; scoring uses one cursor for the
// original OR expression. Do not replace the scoring range with
// rowid IN or a per-value join: both re-filter FTS5 per value, discarding
// bm25's auxiliary data and repeatedly scanning the owner's phrase posting
// lists. The range narrows the cursor, not the owner's BM25 statistics.
const topicLexicalValueScopeSQL = `
		AND {V}.rowid >= (SELECT min(vn) FROM scoped_values)
		AND {V}.rowid <= (SELECT max(vn) FROM scoped_values)
		AND EXISTS (SELECT 1 FROM scoped_values WHERE vn = {V}.rowid)`

// Key matches are common to every candidate in this scope, including pending
// merged sources. Removing satisfied words before matching values avoids the
// per-word hit expansion and grouping cost even when one Topic holds the
// owner's entire value population. The two candidate branches are disjoint.
// Materializing them keeps the shared ranking and scoring outside the UNION.
// MATCH still receives a valid empty phrase when all words matched the key;
// SQLite may evaluate its expression before the key-count guard.
const topicLexicalScopedSQLTemplate = `
	WITH scoped_values(vn) AS MATERIALIZED (
		SELECT v.value_number FROM topic_values v
		WHERE v.topic_id = ?6 AND v.owner_id = ?1
		UNION ALL
		SELECT v.value_number FROM topics tp
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id AND v.owner_id = ?1
		WHERE tp.merged_into = ?6 AND tp.owner_id = ?1
	), key_words(i) AS MATERIALIZED (
		SELECT w.key FROM json_each(?2) AS w CROSS JOIN {K}
		WHERE {K} MATCH w.value AND {K}.rowid = ?6
	), value_query(text) AS (
		SELECT group_concat(w.value, CASE WHEN ?3 = 1 THEN ' OR ' ELSE ' AND ' END)
		FROM json_each(?2) AS w WHERE w.key NOT IN (SELECT i FROM key_words)
	), cand(vn) AS MATERIALIZED (
		SELECT {V}.rowid FROM {V}
		WHERE (SELECT count(*) FROM key_words) < ?3
		AND {V} MATCH COALESCE((SELECT text FROM value_query), '""')` + topicLexicalValueScopeSQL + `
		UNION ALL
		SELECT vn FROM scoped_values WHERE (SELECT count(*) FROM key_words) >= ?3
	), vscore(rid, s) AS MATERIALIZED (
		SELECT rowid, -bm25({V}) FROM {V} WHERE {V} MATCH ?4` + topicLexicalValueScopeSQL + `
	), kscore(rid, s) AS MATERIALIZED (
		SELECT rowid, -bm25({K}) FROM {K} WHERE {K} MATCH ?4 AND rowid = ?6
	), ` + topicLexicalRankedSQLTemplate

// topicLexicalSQL is the across-Topic statement for the indexes named by names.
func topicLexicalSQL(names topicIndexNames) string {
	return topicLexicalRankedSQL(names, topicLexicalSQLTemplate)
}

func topicLexicalScopedSQL(names topicIndexNames) string {
	return topicLexicalRankedSQL(names, topicLexicalScopedSQLTemplate)
}

// topicLexicalRankedSQL supplies the common candidate and score expressions.
func topicLexicalRankedSQL(names topicIndexNames, template string) string {
	return strings.NewReplacer(
		"{V}", names.Value, "{K}", names.Key,
		"{SCORE}", "COALESCE((SELECT s FROM vscore WHERE rid = v.value_number), 0.0) + COALESCE((SELECT s FROM kscore WHERE rid = target.topic_id), 0.0)",
		"{SOURCE}", "cand c CROSS JOIN topic_values v ON v.value_number = c.vn",
		"{MATCH}", "",
	).Replace(template)
}

// With no key-document match, all matching words belong to the value row.
// Ranking can stream that MATCH directly, without materializing candidate IDs
// or looking scores up again. AND and OR have the same ordered phrases and
// owner-wide phrase statistics; every phrase of an AND hit occurs in that
// value, so its BM25 arithmetic is identical to the original OR score. The
// explicit zero addition retains the shared value-plus-key score arithmetic.
// recall_bm25 shares SQLite's native statistics and formula, counting each
// phrase's occurrences directly instead of merging every phrase's positions.
// The bundled implementation preserves the same per-phrase addition order.
func topicLexicalValueOnlySQL(names topicIndexNames) string {
	return strings.NewReplacer(
		"{SCORE}", "-recall_bm25("+names.Value+") + 0.0",
		"{SOURCE}", names.Value+" CROSS JOIN topic_values v ON v.value_number = "+names.Value+".rowid",
		"{MATCH}", "AND "+names.Value+" MATCH (SELECT group_concat(w.value, CASE WHEN ?3 = 1 THEN ' OR ' ELSE ' AND ' END) FROM json_each(?2) AS w)",
	).Replace("WITH " + topicLexicalRankedSQLTemplate)
}

// TopicLexicalPosition is a place in SR-6.5's order: a result's score, folded
// display key and position.
type TopicLexicalPosition struct {
	Score     float64
	FoldedKey string
	Position  int64
}

// TopicLexicalQuery is one lexical read of one owner's Topics.
type TopicLexicalQuery struct {
	Owner string
	// Scope: AllTopics reads every live Topic of the owner. Otherwise one
	// live Topic, by owner-local number when ByNumber, else by FoldedKey.
	AllTopics   bool
	ByNumber    bool
	TopicNumber int64
	FoldedKey   string
	// Text is the query text; its words are split, quoted and filtered as
	// the file comment says.
	Text string
	// Any selects the any-word form; false, all words.
	Any bool
	// Depth is the number of top-ranked candidates the read ranks; Take
	// the most hits it returns from those strictly after After (when
	// Resume). A Depth or Take below 1 returns no hits.
	Depth  int64
	Take   int64
	Resume bool
	After  TopicLexicalPosition
}

// TopicLexicalHit is one ranked value: its exact bytes, score, owner-local
// Topic number, display key (written form), folded display key and
// caller-visible position.
type TopicLexicalHit struct {
	Bytes       []byte
	Score       float64
	TopicNumber int64
	DisplayKey  string
	FoldedKey   string
	Position    int64
}

// TopicLexicalPage is a lexical read's answer. Found is false only for a
// single-Topic scope that names no live Topic of the owner (or an owner with
// no record); TopicNumber is then 0, else the scoped Topic's number.
type TopicLexicalPage struct {
	Found       bool
	TopicNumber int64
	Hits        []TopicLexicalHit
}

// readTopicLexical answers q on db in one read snapshot.
func readTopicLexical(ctx context.Context, db *sql.DB, q TopicLexicalQuery) (TopicLexicalPage, error) {
	words, err := topicWordTokenizer.tokenWords(ctx, topicQueryWords(q.Text))
	if err != nil {
		return TopicLexicalPage{}, err
	}

	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicLexicalPage{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return readTopicLexicalOn(ctx, tx, q, words)
}

// readTopicLexicalOn shares the caller's snapshot with semantic search.
func readTopicLexicalOn(ctx context.Context, tx rowQueryer, q TopicLexicalQuery, words []string) (TopicLexicalPage, error) {
	page := TopicLexicalPage{Found: q.AllTopics, Hits: []TopicLexicalHit{}}
	rec, found, err := lookupTopicOwner(ctx, tx, q.Owner)
	if err != nil || !found {
		return page, err
	}
	var topicID int64
	if !q.AllTopics {
		if q.ByNumber {
			err = tx.QueryRowContext(ctx, findLiveTopicByNumberSQL, rec.OwnerID, q.TopicNumber).Scan(&topicID, &page.TopicNumber)
		} else {
			err = tx.QueryRowContext(ctx, findLiveTopicNumberByKeySQL, rec.OwnerID, q.FoldedKey).Scan(&topicID, &page.TopicNumber)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return TopicLexicalPage{Hits: []TopicLexicalHit{}}, nil
		}
		if err != nil {
			return TopicLexicalPage{}, fmt.Errorf("find topic: %w", err)
		}
		page.Found = true
	}
	if len(words) == 0 || q.Depth < 1 || q.Take < 1 {
		return page, nil
	}

	quoted := make([]string, len(words))
	for i, w := range words {
		quoted[i] = quoteFTSPhrase(w)
	}
	phrases, err := json.Marshal(quoted)
	if err != nil {
		return TopicLexicalPage{}, fmt.Errorf("query words: %w", err)
	}
	minWords := int64(len(words))
	if q.Any {
		minWords = 1
	}
	all, resume := int64(0), int64(0)
	if q.AllTopics {
		all = 1
	}
	if q.Resume {
		resume = 1
	}
	names := topicIndexTables(rec.OwnerID)
	var stmt string
	if !q.AllTopics {
		stmt = topicLexicalScopedSQL(names)
	} else {
		// The probe and ranking share this read snapshot. It checks the full
		// owner key index, including keys needed by pending merged sources.
		var keyMatch bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+names.Key+" WHERE "+names.Key+" MATCH ?)", strings.Join(quoted, " OR ")).Scan(&keyMatch); err != nil {
			return TopicLexicalPage{}, fmt.Errorf("topic lexical keys: %w", err)
		}
		if keyMatch {
			stmt = topicLexicalSQL(names)
		} else {
			stmt = topicLexicalValueOnlySQL(names)
		}
	}
	rows, err := tx.QueryContext(ctx, stmt,
		rec.OwnerID, string(phrases), minWords, strings.Join(quoted, " OR "), all, topicID,
		q.Depth, resume, q.After.Score, q.After.FoldedKey, q.After.Position, q.Take)
	if err != nil {
		return TopicLexicalPage{}, fmt.Errorf("topic lexical: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var h TopicLexicalHit
		if err := rows.Scan(&h.Bytes, &h.Score, &h.TopicNumber, &h.DisplayKey, &h.FoldedKey, &h.Position); err != nil {
			return TopicLexicalPage{}, fmt.Errorf("topic lexical: %w", err)
		}
		page.Hits = append(page.Hits, h)
	}
	if err := rows.Err(); err != nil {
		return TopicLexicalPage{}, fmt.Errorf("topic lexical: %w", err)
	}
	return page, nil
}

// ReadTopicLexical answers a lexical read over the open store, in one
// snapshot. An owner with no record, and a Topic that does not exist, read
// as an empty page, never an error; nothing is written.
func (s *Store) ReadTopicLexical(ctx context.Context, q TopicLexicalQuery) (TopicLexicalPage, error) {
	p, err := readTopicLexical(ctx, s.db, q)
	if err != nil {
		return TopicLexicalPage{}, fmt.Errorf("store.ReadTopicLexical: %w", err)
	}
	return p, nil
}

// ReadTopicLexicalStateDir is ReadTopicLexical over the database of stateDir,
// opened read-only like ReadTopicGetStateDir: a missing or pre-Topic database
// reads as an empty page.
func ReadTopicLexicalStateDir(ctx context.Context, stateDir string, q TopicLexicalQuery) (TopicLexicalPage, error) {
	p := TopicLexicalPage{Found: q.AllTopics, Hits: []TopicLexicalHit{}}
	err := readTopicStateDir(ctx, stateDir, func(ctx context.Context, db *sql.DB) (err error) {
		p, err = readTopicLexical(ctx, db, q)
		return err
	})
	if err != nil {
		return TopicLexicalPage{}, fmt.Errorf("store.ReadTopicLexicalStateDir: %w", err)
	}
	return p, nil
}

// topicQueryWords splits query text into its words, whitespace-split as
// message search splits it, with each U+0000 turned into a space (see the
// file comment).
func topicQueryWords(text string) []string {
	words := strings.Fields(text)
	for i, w := range words {
		words[i] = strings.ReplaceAll(w, "\x00", " ")
	}
	return words
}

// topicTokenizer decides, with FTS5's own tokenizer, which query words yield
// a token. It runs the words through a private in-memory FTS5 table with the
// owner indexes' tokenizer settings (topicIndexTokenizer) and reads back, from
// an fts5vocab table over it, which rows have tokens. So it never touches the
// database file (the CLI reads it read-only), and no Go-side character class
// decides what a token is. The in-memory database is made on first use and
// lives for the process: one connection (an in-memory database is
// per-connection) behind a mutex, each call a transaction that is rolled
// back, so nothing persists between calls. The tables are created if missing
// on every call, so a connection lost for good (see ensureTables) is replaced
// by a working one.
type topicTokenizer struct {
	mu sync.Mutex
	db *sql.DB
}

// topicWordTokenizer is the process's one tokenizer probe.
var topicWordTokenizer topicTokenizer

// topicTokenizerTimeout bounds one tokenizer call, which runs detached from
// the caller's cancellation (see tokenWords) and is tiny.
const topicTokenizerTimeout = 10 * time.Second

// open makes the in-memory database handle. The caller holds mu.
func (t *topicTokenizer) open() error {
	if t.db != nil {
		return nil
	}
	db, err := sql.Open(DriverName, ":memory:")
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	t.db = db
	return nil
}

// ensureTables creates the probe tables when absent, on every call. The driver
// implements neither driver.SessionResetter nor driver.Validator, so
// database/sql can discard the one connection (after an error, say) and open
// a fresh ":memory:" with no tables; creating them each call heals that. The
// caller holds mu.
func (t *topicTokenizer) ensureTables(ctx context.Context) error {
	for _, stmt := range []string{
		`CREATE VIRTUAL TABLE IF NOT EXISTS tok USING fts5(text, tokenize = '` + topicIndexTokenizer + `')`,
		`CREATE VIRTUAL TABLE IF NOT EXISTS tok_instances USING fts5vocab(tok, 'instance')`,
	} {
		if _, err := t.db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// tokenWords returns the words that yield at least one token, in order and
// with their repeats, dropping the tokenless ones.
func (t *topicTokenizer) tokenWords(ctx context.Context, words []string) ([]string, error) {
	if len(words) == 0 {
		return nil, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	// The work is tiny, so it runs detached from the caller's cancellation but
	// bounded: a context cancelled mid-transaction would make database/sql
	// discard the connection and with it the in-memory database.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), topicTokenizerTimeout)
	defer cancel()
	if err := t.open(); err != nil {
		return nil, fmt.Errorf("tokenizer: %w", err)
	}
	if err := t.ensureTables(ctx); err != nil {
		return nil, fmt.Errorf("tokenizer: %w", err)
	}
	tx, err := t.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("tokenizer: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	index := make(map[string]int64, len(words))
	for _, w := range words {
		if _, seen := index[w]; seen {
			continue
		}
		n := int64(len(index) + 1)
		index[w] = n
		if _, err := tx.ExecContext(ctx, `INSERT INTO tok (rowid, text) VALUES (?, ?)`, n, w); err != nil {
			return nil, fmt.Errorf("tokenizer: %w", err)
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT doc FROM tok_instances`)
	if err != nil {
		return nil, fmt.Errorf("tokenizer: %w", err)
	}
	defer func() { _ = rows.Close() }()
	has := make(map[int64]bool, len(index))
	for rows.Next() {
		var doc int64
		if err := rows.Scan(&doc); err != nil {
			return nil, fmt.Errorf("tokenizer: %w", err)
		}
		has[doc] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("tokenizer: %w", err)
	}
	kept := make([]string, 0, len(words))
	for _, w := range words {
		if has[index[w]] {
			kept = append(kept, w)
		}
	}
	return kept, nil
}
