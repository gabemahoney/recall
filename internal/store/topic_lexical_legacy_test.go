package store

// Frozen bf4f5b0 across-Topics candidate and ranking SQL supplies an independent
// result oracle for the optimized lexical query. Only the unchanged shared placement/liveness rules
// are reused. This is test-only and never selects the production read path.

import (
	"context"
	"database/sql"
	"strings"
)

const topicLexicalLegacySQL = `
	WITH hits(vn, i) AS (
		SELECT {V}.rowid, w.key
		FROM json_each(?2) AS w CROSS JOIN {V} WHERE {V} MATCH w.value
		UNION
		SELECT v.value_number, w.key
		FROM json_each(?2) AS w CROSS JOIN {K} CROSS JOIN topic_values AS v
			ON v.topic_id = {K}.rowid AND v.owner_id = ?1
		WHERE {K} MATCH w.value AND (?5 = 1 OR {K}.rowid = ?6)
		UNION
		SELECT v.value_number, w.key
		FROM json_each(?2) AS w CROSS JOIN {K}
		CROSS JOIN topics tp ON tp.merged_into = {K}.rowid AND tp.owner_id = ?1
		CROSS JOIN topic_values v ON v.topic_id = tp.topic_id AND v.owner_id = ?1
		WHERE {K} MATCH w.value AND (?5 = 1 OR {K}.rowid = ?6)
	), cand(vn) AS (
		SELECT vn FROM hits GROUP BY vn HAVING COUNT(*) >= ?3
	), vscore(rid, s) AS MATERIALIZED (
		SELECT rowid, -bm25({V}) FROM {V} WHERE {V} MATCH ?4
	), kscore(rid, s) AS MATERIALIZED (
		SELECT rowid, -bm25({K}) FROM {K} WHERE {K} MATCH ?4
	), ` + topicLexicalLegacyRankedSQL

const topicLexicalLegacyRankedSQL = `ranked AS (
		SELECT v.bytes AS bytes, target.topic_number AS topic_number, k.written AS display_key,
		       k.folded AS folded, ` + topicValuePositionSQL + ` AS position,
		       COALESCE((SELECT s FROM vscore WHERE rid = v.value_number), 0.0)
		     + COALESCE((SELECT s FROM kscore WHERE rid = target.topic_id), 0.0) AS score
		FROM cand c
		{CANDIDATE_JOIN} topic_values v ON v.value_number = c.vn
		JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = v.owner_id
		JOIN topic_keys k ON k.topic_id = target.topic_id AND k.owner_id = target.owner_id AND k.place = 0
		WHERE v.owner_id = ?1 AND (?5 = 1 OR target.topic_id = ?6) AND ` + topicValueLiveSQL + `
		ORDER BY score DESC, folded, position LIMIT ?7
	)
	SELECT bytes, score, topic_number, display_key, folded, position FROM ranked
	WHERE ?8 = 0 OR score < ?9 OR (score = ?9 AND (folded > ?10 OR (folded = ?10 AND position > ?11)))
	ORDER BY score DESC, folded, position LIMIT ?12`

type topicLegacyQueryer struct {
	rowQueryer
	statement string
}

func (q topicLegacyQueryer) QueryContext(ctx context.Context, _ string, args ...any) (*sql.Rows, error) {
	return q.rowQueryer.QueryContext(ctx, q.statement, args...)
}

// ReadLegacyTopicLexicalForTest runs the pre-optimization statement with the same
// tokenization, arguments and read snapshot as the production entry point.
func ReadLegacyTopicLexicalForTest(ctx context.Context, s *Store, q TopicLexicalQuery) (TopicLexicalPage, error) {
	words, err := topicWordTokenizer.tokenWords(ctx, topicQueryWords(q.Text))
	if err != nil {
		return TopicLexicalPage{}, err
	}
	tx, err := beginTopicRead(ctx, s.db)
	if err != nil {
		return TopicLexicalPage{}, err
	}
	defer func() { _ = tx.Rollback() }()
	rec, _, err := lookupTopicOwner(ctx, tx, q.Owner)
	if err != nil {
		return TopicLexicalPage{}, err
	}
	names := topicIndexTables(rec.OwnerID)
	stmt := strings.NewReplacer("{V}", names.Value, "{K}", names.Key, "{CANDIDATE_JOIN}", "JOIN").Replace(topicLexicalLegacySQL)
	return readTopicLexicalOn(ctx, topicLegacyQueryer{tx, stmt}, q, words)
}
