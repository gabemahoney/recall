// score-probe measures chunk-vs-item score distributions against the REAL
// TEI embedder (Qwen/Qwen3-Embedding-0.6B at http://127.0.0.1:8080).
//
// # Purpose
//
// Scope item 10 of b.dog: validate that score-normalization constants are
// appropriate for the real embedder, not just the fake. This tool builds a
// state directory with TEI-embedded vectors, runs the four mandatory queries,
// and reports per-query score distributions plus the near_threshold / grade
// verdict for item_set queries.
//
// # Mandatory queries
//
//   - econnrefused  (lexical, expected 1 result, near_threshold=2)
//   - ts2345-error  (lexical, expected 3 results, near_threshold=2)
//   - deploy-failure (hybrid, content_check)
//   - crate-training (semantic, content_check — the mandatory semantic-leg check)
//
// # Usage
//
//	go run ./test/eval/cmd/score-probe [-root test/eval] [-state-dir DIR]
//
// Requires TEI at http://127.0.0.1:8080 (or RECALL_TEI_ENDPOINT).
// Writes results to stdout.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/ingest"
	slackmap "github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "score-probe:", err)
		os.Exit(1)
	}
}

func run() error {
	root := flag.String("root", "test/eval", "eval suite root directory")
	stateDir := flag.String("state-dir", "", "state directory (default: temp dir, removed on exit)")
	flag.Parse()

	ctx := context.Background()

	// ---- Load corpus ----
	records, err := corpusfmt.ReadCorpus(filepath.Join(*root, "corpus", "corpus.jsonl"))
	if err != nil {
		return fmt.Errorf("read corpus: %w", err)
	}
	fmt.Printf("corpus: %d records\n", len(records))

	// ---- Load manifest for channel resolution ----
	m, err := corpusfmt.LoadManifest(filepath.Join(*root, "corpus", "manifest.yaml"))
	if err != nil {
		return fmt.Errorf("load manifest: %w", err)
	}

	// ---- Resolve state directory ----
	dir := *stateDir
	if dir == "" {
		tmp, err := os.MkdirTemp("", "recall-score-probe-")
		if err != nil {
			return fmt.Errorf("mkdirtemp: %w", err)
		}
		dir = tmp
		// Deferred so EVERY return path removes the temp state dir, not just
		// the success path: $TMPDIR is not reaped on this host, so an early
		// error return (e.g. TEI unreachable) would otherwise leak it (b.xnf).
		defer func() {
			fmt.Printf("removing temp state dir: %s\n", tmp)
			_ = os.RemoveAll(tmp)
		}()
	}
	fmt.Printf("state dir: %s\n", dir)

	// ---- Resolve TEI embedder ----
	teiURL, err := config.ResolveTEIEndpoint("")
	if err != nil {
		return fmt.Errorf("TEI endpoint: %w", err)
	}
	fmt.Printf("TEI endpoint: %s\n", teiURL)
	emb, err := tei.New(tei.Options{BaseURL: teiURL})
	if err != nil {
		return fmt.Errorf("build TEI client: %w", err)
	}

	// ---- Probe TEI to verify it is up ----
	probeCtx, probeCancel := context.WithTimeout(ctx, 10*time.Second)
	defer probeCancel()
	probe, err := emb.Probe(probeCtx)
	if err != nil {
		return fmt.Errorf("TEI probe failed (is TEI running at %s?): %w", teiURL, err)
	}
	fmt.Printf("TEI model: %s  dim: %d\n", probe.ModelID, probe.Dim)

	// ---- Open store and ingest ----
	s, err := store.Open(dir)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}

	var events []ingest.Event
	for _, r := range records {
		ch := slackmap.Channel{
			ID:   r.ChannelID,
			Name: r.ChannelName,
			Kind: slackmap.ChannelKind(r.ChannelKind),
		}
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
		ev, ok, mapErr := slackmap.MapNewMessage(ch, msg)
		if mapErr != nil {
			return fmt.Errorf("map record %s: %w", r.Ts, mapErr)
		}
		if !ok {
			continue
		}
		events = append(events, ev)
	}
	fmt.Printf("ingesting %d events...\n", len(events))
	sink := core.NewIngestSink(s)
	if err := testingester.New(events).Run(ctx, sink); err != nil {
		return fmt.Errorf("ingest: %w", err)
	}

	// ---- Bootstrap active model ID ----
	if _, ok, getErr := s.GetActiveModelID(ctx); getErr != nil {
		return fmt.Errorf("read active model id: %w", getErr)
	} else if !ok {
		if setErr := s.SetActiveModelID(ctx, probe.ModelID); setErr != nil {
			return fmt.Errorf("set active model id: %w", setErr)
		}
	}

	// ---- Drain embed queue with real TEI ----
	fmt.Printf("draining embed queue with TEI (%s)...\n", probe.ModelID)
	wrk, err := worker.New(worker.Options{Store: s, Embedder: emb})
	if err != nil {
		return fmt.Errorf("build embed worker: %w", err)
	}
	embedCtx, embedCancel := context.WithTimeout(ctx, 10*time.Minute)
	defer embedCancel()
	embedStats, err := wrk.Drain(embedCtx)
	if err != nil {
		return fmt.Errorf("drain embed queue: %w", err)
	}
	if embedStats.Failed > 0 {
		return fmt.Errorf("embed drain: %d failures", embedStats.Failed)
	}
	fmt.Printf("embedded: %d rows (%.1fs elapsed)\n", embedStats.Processed, 0.0)

	// ---- Drain chunk queue ----
	fmt.Printf("draining chunk queue...\n")
	chunkWrk, err := worker.NewChunkWorker(worker.ChunkOptions{Store: s, Embedder: emb})
	if err != nil {
		return fmt.Errorf("build chunk worker: %w", err)
	}
	chunkCtx, chunkCancel := context.WithTimeout(ctx, 10*time.Minute)
	defer chunkCancel()
	chunkStats, err := chunkWrk.Drain(chunkCtx)
	if err != nil {
		return fmt.Errorf("drain chunk queue: %w", err)
	}
	if chunkStats.Failed > 0 {
		return fmt.Errorf("chunk drain: %d failures", chunkStats.Failed)
	}
	fmt.Printf("chunked: %d rows\n", chunkStats.Processed)
	s.Close()

	// ---- Build permalink→ts lookup ----
	permalinkToTS := make(map[string]string, len(records))
	for _, r := range records {
		permalinkToTS[r.Permalink] = r.Ts
	}

	// ---- Channel ID resolution ----
	devHelp, devHelpOK := m.ChannelByKey("dev-help")
	dogs, dogsOK := m.ChannelByKey("dogs")
	if !devHelpOK {
		return fmt.Errorf("manifest: channel 'dev-help' not found")
	}
	if !dogsOK {
		return fmt.Errorf("manifest: channel 'dogs' not found")
	}

	// ---- Run score-distribution queries ----
	fmt.Printf("\n=== Score Distribution Report ===\n")
	fmt.Printf("embedder: %s  dim: %d\n\n", probe.ModelID, probe.Dim)

	type probeQuery struct {
		id            string
		text          string
		mode          coretype.RetrievalMode
		scope         string
		k             int
		expectedTSids []string // non-nil => item_set grading
		nearThreshold int
	}

	queries := []probeQuery{
		{
			id:            "econnrefused",
			text:          "ECONNREFUSED 127.0.0.1:5432",
			mode:          coretype.RetrievalModeLexical,
			scope:         devHelp.ID,
			k:             8,
			expectedTSids: []string{"1788885962.000069"},
			nearThreshold: 2,
		},
		{
			id:            "ts2345-error",
			text:          "TS2345",
			mode:          coretype.RetrievalModeLexical,
			k:             8,
			expectedTSids: []string{"1786458120.000012", "1786459454.000025", "1786957200.000517"},
			nearThreshold: 2,
		},
		{
			id:   "deploy-failure",
			text: "deploy failure ECONNREFUSED rollback",
			mode: coretype.RetrievalModeHybrid,
			k:    8,
		},
		{
			id:    "crate-training",
			text:  "crate training puppy advice",
			mode:  coretype.RetrievalModeSemantic,
			scope: dogs.ID,
			k:     8,
		},
	}

	for _, pq := range queries {
		fmt.Printf("--- %s ---\n", pq.id)
		fmt.Printf("  query: %q  mode: %s  scope: %q  k: %d\n",
			pq.text, string(pq.mode), pq.scope, pq.k)

		s2, openErr := store.Open(dir)
		if openErr != nil {
			fmt.Printf("  ERROR: open store: %v\n", openErr)
			continue
		}

		filter, filterErr := core.NewFilter(core.FilterSpec{Scope: pq.scope})
		if filterErr != nil {
			s2.Close()
			fmt.Printf("  ERROR: build filter: %v\n", filterErr)
			continue
		}

		req := core.QueryRequest{
			Text:   pq.text,
			Mode:   pq.mode,
			K:      pq.k,
			Filter: filter,
		}

		// SR-12.4: eval tools pass the explicit open visibility decision.
		// It stays open on purpose: score-probe is an operator scoring
		// tool over a corpus it seeds itself, with no caller and no
		// connector deployment, so there is no gate to take (surfaces pass
		// core.GatedVisibility instead).
		envs, queryErr := core.Query(ctx, s2, req, core.OpenVisibility(), core.WithEmbedder(emb))
		s2.Close()

		if queryErr != nil {
			fmt.Printf("  ERROR: query: %v\n", queryErr)
			continue
		}

		// Separate items vs chunks by constituent count
		var itemEnvs, chunkEnvs []coretype.Envelope
		for _, e := range envs {
			if len(e.Constituents) <= 1 {
				itemEnvs = append(itemEnvs, e)
			} else {
				chunkEnvs = append(chunkEnvs, e)
			}
		}

		fmt.Printf("  total envelopes: %d  (items: %d, chunks: %d)\n",
			len(envs), len(itemEnvs), len(chunkEnvs))

		// Print all scores in result order
		fmt.Printf("  result scores (in order):\n")
		for i, e := range envs {
			kind := "item"
			nC := len(e.Constituents)
			nM := len(e.MatchedConstituents)
			if nC > 1 {
				kind = fmt.Sprintf("chunk(%d-items)", nC)
			}
			ts := ""
			if nC == 1 && len(e.Constituents) > 0 {
				ts = permalinkToTS[e.Constituents[0].SourceRef]
			}
			fmt.Printf("    [%d] score=%.6f  kind=%s  matched=%d  ts=%s\n",
				i+1, e.Score, kind, nM, ts)
		}

		// Score range
		if len(envs) > 0 {
			scoresCopy := make([]float64, len(envs))
			for i, e := range envs {
				scoresCopy[i] = e.Score
			}
			sort.Float64s(scoresCopy)
			fmt.Printf("  score range: min=%.6f  max=%.6f\n",
				scoresCopy[0], scoresCopy[len(scoresCopy)-1])
		}

		// Grade item_set queries (both via MatchedConstituents and via all Constituents)
		if len(pq.expectedTSids) > 0 {
			returnedByMatched := collectTSFromField(envs, permalinkToTS, true)
			returnedByAll := collectTSFromField(envs, permalinkToTS, false)

			misses, extras := computeDiff(pq.expectedTSids, returnedByMatched)
			missesAll, extrasAll := computeDiff(pq.expectedTSids, returnedByAll)

			fmt.Printf("\n  item_set grading (expected %d ts values, near_threshold=%d):\n",
				len(pq.expectedTSids), pq.nearThreshold)
			fmt.Printf("  expected:              %v\n", pq.expectedTSids)
			fmt.Printf("  via MatchedConstit.:   %v  => miss=%d extra=%d => %s\n",
				returnedByMatched, misses, extras,
				grade(len(pq.expectedTSids), misses, extras, pq.nearThreshold))
			fmt.Printf("  via all Constituents:  %v  => miss=%d extra=%d => %s\n",
				returnedByAll, missesAll, extrasAll,
				grade(len(pq.expectedTSids), missesAll, extrasAll, pq.nearThreshold))
		}
		fmt.Println()
	}

	return nil
}

// collectTSFromField collects ts values from either MatchedConstituents (matchedOnly=true)
// or all Constituents (matchedOnly=false), in result order, deduplicated.
func collectTSFromField(envs []coretype.Envelope, permalinkToTS map[string]string, matchedOnly bool) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, e := range envs {
		constits := e.Constituents
		if matchedOnly {
			constits = e.MatchedConstituents
		}
		for _, c := range constits {
			ts, ok := permalinkToTS[c.SourceRef]
			if !ok {
				continue
			}
			if _, dup := seen[ts]; !dup {
				seen[ts] = struct{}{}
				out = append(out, ts)
			}
		}
	}
	return out
}

// computeDiff counts misses and extras vs expected.
func computeDiff(expected, returned []string) (misses, extras int) {
	expSet := map[string]struct{}{}
	for _, id := range expected {
		expSet[id] = struct{}{}
	}
	retSet := map[string]struct{}{}
	for _, id := range returned {
		retSet[id] = struct{}{}
	}
	for id := range expSet {
		if _, ok := retSet[id]; !ok {
			misses++
		}
	}
	for id := range retSet {
		if _, ok := expSet[id]; !ok {
			extras++
		}
	}
	return
}

// grade returns A/B/C/F string for the given miss/extra counts.
func grade(nExpected, misses, extras, nearThreshold int) string {
	hits := nExpected - misses
	switch {
	case misses == 0 && extras == 0:
		return "A (exact)"
	case misses+extras <= nearThreshold:
		return fmt.Sprintf("B (near: %d miss %d extra diff=%d <= threshold=%d)", misses, extras, misses+extras, nearThreshold)
	case nExpected > 0 && float64(hits)/float64(nExpected) > 0.5:
		return fmt.Sprintf("C (majority: %d/%d recalled, %d extra)", hits, nExpected, extras)
	default:
		return fmt.Sprintf("F (%d miss %d extra)", misses, extras)
	}
}
