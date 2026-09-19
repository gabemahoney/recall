package harness

// Corpus → recall-state loading. The corpus records are Slack-shaped;
// they cross into recall through the SAME mapping layer production
// uses (internal/ingest/slack.MapNewMessage), then through the
// standard core.IngestSink, and finally the embed queue is drained
// with the deterministic fake embedder so semantic/hybrid modes work
// offline. DM records and skip-list subtypes are refused by the
// mapper by design — the counts are reported so the eval can assert
// the exclusion.

import (
	"context"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/ingest"
	slackmap "github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// State is the loaded eval fixture: a recall state directory with the
// corpus ingested and embedded, plus lookups for translating query
// results back to corpus message ts values.
type State struct {
	StateDir string
	// ByPermalink maps a message permalink (the envelope constituent
	// source_ref) back to the corpus ts.
	ByPermalink map[string]string
	// ByTs maps ts → the full corpus record (ingested records only).
	ByTs map[string]corpusfmt.Record
	// Ingested / SkippedDM / SkippedSubtype are mapper outcome counts.
	Ingested       int
	SkippedDM      int
	SkippedSubtype int
	// EmbeddedRows is the embed-queue drain count.
	EmbeddedRows int
	// ChunkedRows is the chunk-queue drain count.
	ChunkedRows int
}

// loadTimeout bounds corpus ingest + embed drain. The corpus is
// ~1000 rows and the fake embedder is in-process; two minutes is
// generous headroom for a cold WASM SQLite under -race.
const loadTimeout = 2 * time.Minute

// BuildState ingests the corpus into stateDir (which must be empty or
// fresh) and drains the embed queue with the fake embedder hydrated
// from conceptsPath. The store handle is closed before returning so
// the recall CLI can open the directory afterwards.
func BuildState(ctx context.Context, records []corpusfmt.Record, conceptsPath, stateDir string) (*State, error) {
	ctx, cancel := context.WithTimeout(ctx, loadTimeout)
	defer cancel()

	st := &State{
		StateDir:    stateDir,
		ByPermalink: make(map[string]string, len(records)),
		ByTs:        make(map[string]corpusfmt.Record, len(records)),
	}

	var events []ingest.Event
	for _, r := range records {
		ch := slackmap.Channel{ID: r.ChannelID, Name: r.ChannelName, Kind: slackmap.ChannelKind(r.ChannelKind)}
		msg := slackmap.Message{
			Type:      "message",
			Subtype:   r.Subtype,
			User:      r.UserID,
			BotID:     r.BotID,
			Username:  r.UserName,
			Text:      r.Text,
			Ts:        r.Ts,
			Permalink: r.Permalink,
		}
		ev, ok, err := slackmap.MapNewMessage(ch, msg)
		if err != nil {
			return nil, fmt.Errorf("harness: map record %s: %w", r.Ts, err)
		}
		if !ok {
			if ch.Kind.IsDM() {
				st.SkippedDM++
			} else {
				st.SkippedSubtype++
			}
			continue
		}
		events = append(events, ev)
		st.ByPermalink[r.Permalink] = r.Ts
		st.ByTs[r.Ts] = r
		st.Ingested++
	}
	if len(events) == 0 {
		return nil, fmt.Errorf("harness: corpus mapped to zero ingestable events")
	}

	s, err := store.Open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("harness: open store: %w", err)
	}
	defer s.Close()

	sink := core.NewIngestSink(s)
	if err := testingester.New(events).Run(ctx, sink); err != nil {
		return nil, fmt.Errorf("harness: ingest corpus: %w", err)
	}

	tbl, err := fake.LoadConceptTable(conceptsPath)
	if err != nil {
		return nil, err
	}
	emb, err := fake.New(tbl)
	if err != nil {
		return nil, err
	}

	// Bootstrap the active model ID the way the production startup
	// routing would — the embed worker refuses to run against a store
	// with no recorded model identity.
	if _, ok, err := s.GetActiveModelID(ctx); err != nil {
		return nil, fmt.Errorf("harness: read active model ID: %w", err)
	} else if !ok {
		probe, err := emb.Probe(ctx)
		if err != nil {
			return nil, fmt.Errorf("harness: probe fake embedder: %w", err)
		}
		if err := s.SetActiveModelID(ctx, probe.ModelID); err != nil {
			return nil, fmt.Errorf("harness: set active model ID: %w", err)
		}
	}

	wrk, err := worker.New(worker.Options{Store: s, Embedder: emb})
	if err != nil {
		return nil, fmt.Errorf("harness: build embed worker: %w", err)
	}
	stats, err := wrk.Drain(ctx)
	if err != nil {
		return nil, fmt.Errorf("harness: drain embed queue: %w", err)
	}
	if stats.Failed > 0 {
		return nil, fmt.Errorf("harness: embed drain reported %d failed rows", stats.Failed)
	}
	st.EmbeddedRows = stats.Processed

	// Drain the chunk queue so chunk rows (FTS + vec0) exist for the
	// query path. The ChunkWorker processes all pending_chunk rows and
	// writes both the FTS entry and the chunk embedding atomically.
	// This path is permanent (not a spike hack) — eval corpora always
	// have chunks after BuildState returns.
	chunkWrk, err := worker.NewChunkWorker(worker.ChunkOptions{Store: s, Embedder: emb})
	if err != nil {
		return nil, fmt.Errorf("harness: build chunk worker: %w", err)
	}
	chunkStats, err := chunkWrk.Drain(ctx)
	if err != nil {
		return nil, fmt.Errorf("harness: drain chunk queue: %w", err)
	}
	if chunkStats.Failed > 0 {
		return nil, fmt.Errorf("harness: chunk drain reported %d failed rows", chunkStats.Failed)
	}
	st.ChunkedRows = chunkStats.Processed

	return st, nil
}
