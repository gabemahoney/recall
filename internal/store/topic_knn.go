package store

// Topic KNN construction lives only here. Each KNN names the resolved
// owner's and current model's partitions, and reads every chunk of that
// partition. Cross-Topic reads start partition-only while awaiting_purge is
// zero, the stale-vector note is clear and requested depth is at most 4,096;
// all other reads, including every within-Topic read, use a candidate IN-set.
// Boundary lookahead and tie expansion can make the effective read
// deeper than 4,096, switching continuation to IN-set. This includes an untied
// cut at requested depth 4,096 when more candidates remain. The count makes
// partition-only safe from vectors of removed values; the note protects
// against stale vectors of a model that became current again. Both are read
// in the candidates' and KNN statements' snapshot.
// sqlite-vec v0.1.6 requires IN keys to exist in the vector row-id shadow, so
// that restriction is in the same statement. Deep reads page the remaining
// candidate keys in one snapshot. Boundary ties are expanded before applying
// score, folded display key and visible position order, independent of IDs.
// Design: docs/architecture/topics.md.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	sqlitevec "github.com/asg017/sqlite-vec-go-bindings/ncruces"
)

// TopicKNNForm reports the selected query plan for store verification only.
type TopicKNNForm string

const (
	TopicKNNPartitionOnly TopicKNNForm = "partition_only"
	TopicKNNInSet         TopicKNNForm = "in_set"
)

// TopicKNNQuery uses the lexical read's scope and depth. Hybrid also reads
// the any-word lexical leg at that depth, in the same snapshot.
type TopicKNNQuery struct {
	TopicLexicalQuery
	Vector []float32
	Hybrid bool
}

// TopicKNNPage contains no internal row, value or owner IDs. Model is the
// snapshot's current model; an empty model lets core refuse at tier 6.
type TopicKNNPage struct {
	TopicLexicalPage
	Model            string
	NotYetSearchable int64
	LexicalHits      []TopicLexicalHit
	Form             TopicKNNForm
	Statements       int
}

const topicKNNCandidatesSQL = `SELECT v.value_number, v.bytes, target.topic_number,
 k.written, k.folded, ` + topicValuePositionSQL + `, ` + topicNoCurrentVectorSQL + `
 FROM topic_values v
 JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
 JOIN topics target ON target.topic_id = ` + topicValueTopicSQL + ` AND target.owner_id = v.owner_id
 JOIN topic_keys k ON k.topic_id = target.topic_id AND k.owner_id = v.owner_id AND k.place = 0
 WHERE v.owner_id = ? AND (? = 1 OR target.topic_id = ?) AND ` + topicValueLiveSQL

func topicHitCompare(a, b TopicLexicalHit) int {
	if a.Score > b.Score {
		return -1
	}
	if a.Score < b.Score {
		return 1
	}
	if n := strings.Compare(a.FoldedKey, b.FoldedKey); n != 0 {
		return n
	}
	if a.Position < b.Position {
		return -1
	}
	if a.Position > b.Position {
		return 1
	}
	return 0
}

func readTopicKNN(ctx context.Context, db *sql.DB, q TopicKNNQuery) (TopicKNNPage, error) {
	var words []string
	var err error
	if q.Hybrid {
		words, err = topicWordTokenizer.tokenWords(ctx, topicQueryWords(q.Text))
		if err != nil {
			return TopicKNNPage{}, err
		}
	}
	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicKNNPage{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return readTopicKNNOn(ctx, tx, q, words)
}

func readTopicKNNOn(ctx context.Context, tx rowQueryer, q TopicKNNQuery, words []string) (TopicKNNPage, error) {
	page := TopicKNNPage{TopicLexicalPage: TopicLexicalPage{Found: q.AllTopics, Hits: []TopicLexicalHit{}}}
	state, err := ReadTopicEmbeddingState(ctx, tx)
	if err != nil {
		return page, err
	}
	page.Model = state.CurrentModel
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
			return page, nil
		}
		if err != nil {
			return page, err
		}
		page.Found = true
	}
	page.Form = TopicKNNInSet
	if q.AllTopics && rec.AwaitingPurge == 0 && state.StaleVectorModel == "" && q.Depth <= vec0MaxK {
		page.Form = TopicKNNPartitionOnly
	}
	rows, err := tx.QueryContext(ctx, topicKNNCandidatesSQL, rec.OwnerID, q.AllTopics, topicID)
	if err != nil {
		return page, err
	}
	candidates := map[string]TopicLexicalHit{}
	for rows.Next() {
		var n int64
		var h TopicLexicalHit
		var noVector bool
		if err := rows.Scan(&n, &h.Bytes, &h.TopicNumber, &h.DisplayKey, &h.FoldedKey, &h.Position, &noVector); err != nil {
			_ = rows.Close()
			return page, err
		}
		if noVector {
			page.NotYetSearchable++
		} else {
			candidates[topicVectorKey(n, page.Model)] = h
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return page, err
	}
	if err := rows.Close(); err != nil {
		return page, err
	}
	if q.Hybrid {
		lex := q.TopicLexicalQuery
		lex.Any = true
		lex.Resume = false
		lex.Take = lex.Depth
		result, err := readTopicLexicalOn(ctx, tx, lex, words)
		if err != nil {
			return page, err
		}
		page.LexicalHits = result.Hits
	}
	if page.Model == "" || q.Depth < 1 || len(candidates) == 0 {
		return page, nil
	}
	if len(q.Vector) != EmbeddingDim {
		return page, errors.New("topic KNN: invalid vector dimension")
	}
	for _, n := range q.Vector {
		if math.IsNaN(float64(n)) || math.IsInf(float64(n), 0) {
			return page, errors.New("topic KNN: non-finite vector")
		}
	}
	blob, err := sqlitevec.SerializeFloat32(q.Vector)
	if err != nil {
		return page, err
	}
	remaining := make(map[string]TopicLexicalHit, len(candidates))
	for k, v := range candidates {
		remaining[k] = v
	}
	// Overfetch one to discover a boundary tie. Expand equal-distance runs,
	// including runs across vec0 pages, before the public total order cuts them.
	var hits []TopicLexicalHit
	batchDepth := int64(vec0MaxK)
	if q.Depth < vec0MaxK {
		batchDepth = q.Depth + 1
	}
	for len(remaining) > 0 {
		take := min(batchDepth, int64(len(remaining)))
		query := `SELECT vector_key, distance FROM topic_vectors WHERE embedding MATCH ? AND k = ? AND owner = ? AND model_id = ?`
		args := []any{blob, take, q.Owner, page.Model}
		if page.Form == TopicKNNInSet {
			keys := make([]string, 0, len(remaining))
			for k := range remaining {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			encoded, err := json.Marshal(keys)
			if err != nil {
				return page, err
			}
			_, _, rowids, _ := topicVectorShadowTables()
			query += ` AND vector_key IN (SELECT value FROM json_each(?) WHERE value IN (SELECT r.id FROM ` + rowids + ` r))`
			args = append(args, string(encoded))
		}
		query += ` ORDER BY distance`
		rows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return page, fmt.Errorf("topic KNN: %w", err)
		}
		page.Statements++
		before := len(hits)
		for rows.Next() {
			var key string
			var distance float64
			if err := rows.Scan(&key, &distance); err != nil {
				_ = rows.Close()
				return page, err
			}
			h, ok := remaining[key]
			if !ok {
				_ = rows.Close()
				return page, errors.New("topic KNN: hit is not a live scoped candidate")
			}
			h.Score = -distance
			hits = append(hits, h)
			delete(remaining, key)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return page, err
		}
		if err := rows.Close(); err != nil {
			return page, err
		}
		if len(hits) == before {
			break
		}
		slices.SortFunc(hits, topicHitCompare)
		if int64(len(hits)) > q.Depth && hits[q.Depth-1].Score != hits[len(hits)-1].Score {
			break
		}
		if len(hits)-before < int(take) {
			break
		}
		if len(remaining) == 0 {
			break
		}
		if page.Form == TopicKNNPartitionOnly && take < vec0MaxK {
			// Expand a shallow tied cut within the same partition-only form.
			// This is a larger top-k read, not paging past the vec0 cap.
			batchDepth = vec0MaxK
			hits = nil
			remaining = make(map[string]TopicLexicalHit, len(candidates))
			for key, h := range candidates {
				remaining[key] = h
			}
		} else {
			// Boundary lookahead at requested depth 4,096 with more candidates
			// requires an effective read beyond 4,096, even for an untied cut.
			// Tie expansion can also cross that cap from a shallow requested
			// depth. Continue only over unseen candidates in the IN-set form.
			page.Form = TopicKNNInSet
			batchDepth = vec0MaxK
		}
	}
	slices.SortFunc(hits, topicHitCompare)
	if int64(len(hits)) > q.Depth {
		hits = hits[:q.Depth]
	}
	page.Hits = hits
	return page, nil
}

// ReadTopicKNN reads semantic candidates, counts and optionally both hybrid
// legs in one read-only snapshot, with no row-changing transaction record.
func (s *Store) ReadTopicKNN(ctx context.Context, q TopicKNNQuery) (TopicKNNPage, error) {
	p, err := readTopicKNN(ctx, s.db, q)
	if err != nil {
		return TopicKNNPage{}, fmt.Errorf("store.ReadTopicKNN: %w", err)
	}
	return p, nil
}

// ReadTopicKNNStateDir reads an existing database read-only without creating
// or migrating it. A missing database returns an empty page and no model.
func ReadTopicKNNStateDir(ctx context.Context, stateDir string, q TopicKNNQuery) (TopicKNNPage, error) {
	p := TopicKNNPage{TopicLexicalPage: TopicLexicalPage{Found: q.AllTopics, Hits: []TopicLexicalHit{}}}
	err := readTopicStateDir(ctx, stateDir, func(ctx context.Context, db *sql.DB) (err error) { p, err = readTopicKNN(ctx, db, q); return err })
	if err != nil {
		return TopicKNNPage{}, fmt.Errorf("store.ReadTopicKNNStateDir: %w", err)
	}
	return p, nil
}
