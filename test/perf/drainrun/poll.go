package drainrun

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/test/perf/backlog"
)

// QueueCounts is one pending-work kind's rows by status.
type QueueCounts struct {
	Pending, InProgress, Done, Failed int
}

// Remaining is the rows not yet finished: pending plus in progress.
func (q QueueCounts) Remaining() int { return q.Pending + q.InProgress }

// snapshot is one poll of the three drained queues.
type snapshot struct {
	Embed, Chunk, Summary QueueCounts
}

// embedDrained: every message's embed row is done or failed.
func (s snapshot) embedDrained() bool { return s.Embed.Remaining() == 0 }

// chunkDrained: every chunk row and every summary row it produced is
// done or failed. Chunk embeddings are written in the same transaction
// as their chunk, and a chunk's summary row is enqueued in that
// transaction too, so this is the moment chunking, summaries and chunk
// embeddings are all complete.
func (s snapshot) chunkDrained() bool {
	return s.Chunk.Remaining() == 0 && s.Summary.Remaining() == 0
}

// Counts are the test database's final contents.
type Counts struct {
	// Items is the generated messages stored.
	Items int
	// ItemEmbeddings and ChunkEmbeddings count vector rows by kind.
	ItemEmbeddings, ChunkEmbeddings int
	// Chunks and ChunksWithSummary count chunk rows, and those whose
	// topic summary is set.
	Chunks, ChunksWithSummary int
}

// reader is the driver's read-only view of the test database. It never
// writes: the connection is query_only, and it runs no migrations.
type reader struct{ db *sql.DB }

// openReader opens the test database under stateDir query-only. The
// test serve owns the database; WAL lets this second reader coexist.
func openReader(stateDir string) (*reader, error) {
	q := url.Values{}
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", store.BusyTimeout.Milliseconds()))
	q.Add("_pragma", "query_only(1)")
	db, err := sql.Open(store.DriverName, "file:"+config.DBPath(stateDir)+"?"+q.Encode())
	if err != nil {
		return nil, fmt.Errorf("open the test database: %w", err)
	}
	db.SetMaxOpenConns(1)
	return &reader{db: db}, nil
}

func (r *reader) close() error { return r.db.Close() }

// snapshot reads the embed, chunk and summary queues.
func (r *reader) snapshot(ctx context.Context) (snapshot, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT kind, status, COUNT(*) FROM pending_work WHERE kind IN (?, ?, ?) GROUP BY kind, status`,
		string(coretype.PendingEmbed), string(coretype.PendingChunk), string(coretype.PendingSummary))
	if err != nil {
		return snapshot{}, fmt.Errorf("read the pending queues: %w", err)
	}
	defer rows.Close()
	var s snapshot
	for rows.Next() {
		var kind, status string
		var n int
		if err := rows.Scan(&kind, &status, &n); err != nil {
			return snapshot{}, fmt.Errorf("read the pending queues: %w", err)
		}
		var q *QueueCounts
		switch coretype.PendingKind(kind) {
		case coretype.PendingEmbed:
			q = &s.Embed
		case coretype.PendingChunk:
			q = &s.Chunk
		case coretype.PendingSummary:
			q = &s.Summary
		default:
			continue
		}
		switch status {
		case "pending":
			q.Pending = n
		case "in_progress":
			q.InProgress = n
		case "done":
			q.Done = n
		case "failed":
			q.Failed = n
		}
	}
	if err := rows.Err(); err != nil {
		return snapshot{}, fmt.Errorf("read the pending queues: %w", err)
	}
	return s, nil
}

// counts reads the final contents.
func (r *reader) counts(ctx context.Context) (Counts, error) {
	var c Counts
	if err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM items WHERE source = ?`, backlog.Source).Scan(&c.Items); err != nil {
		return c, fmt.Errorf("count items: %w", err)
	}
	if err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*), COUNT(topic_summary) FROM chunks`).Scan(&c.Chunks, &c.ChunksWithSummary); err != nil {
		return c, fmt.Errorf("count chunks: %w", err)
	}
	// Vector rows are keyed "<kind>:<id>:<model_id>"; count by prefix.
	rows, err := r.db.QueryContext(ctx, `SELECT row_key FROM embeddings`)
	if err != nil {
		return c, fmt.Errorf("count embeddings: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return c, fmt.Errorf("count embeddings: %w", err)
		}
		switch {
		case strings.HasPrefix(key, string(store.EmbeddingKindItem)+":"):
			c.ItemEmbeddings++
		case strings.HasPrefix(key, string(store.EmbeddingKindChunk)+":"):
			c.ChunkEmbeddings++
		}
	}
	if err := rows.Err(); err != nil {
		return c, fmt.Errorf("count embeddings: %w", err)
	}
	return c, nil
}

// dbBytes is the test database's size on disk: the database file plus
// its WAL and shared-memory files.
func dbBytes(stateDir string) int64 {
	var total int64
	base := config.DBPath(stateDir)
	for _, p := range []string{base, base + "-wal", base + "-shm"} {
		if info, err := os.Stat(p); err == nil {
			total += info.Size()
		}
	}
	return total
}
