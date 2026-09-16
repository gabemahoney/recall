package main

// `recall query` binding (SR-7.2 + SR-7.1). This file wires the flag
// surface only: parse, hand off to core.QueryStateDir, delegate to the
// renderer. No filter logic, no ordering, no store import — the SR-7.1
// discipline (grep-audit: `grep -R internal/store cmd/` returns empty)
// depends on that being enforced here.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embed/tei"
)

// validModeSurface is the operator-facing list of --mode values.
// Kept adjacent to the flag registration so a new mode landing (E3
// semantic, E4 hybrid) adds one entry here and one enum value in
// coretype/envelope.go — no third source of truth.
var validModeSurface = []string{
	string(coretype.RetrievalModeBrowse),
	string(coretype.RetrievalModeLexical),
	string(coretype.RetrievalModeSemantic),
	string(coretype.RetrievalModeHybrid),
}

// newQueryCmd registers the `query` subcommand.
//
// Flag surface (t3.o7w.ad.pz.q9 + E2):
//
//	[text]            optional positional query payload. Empty or
//	                  whitespace-only text is browse; text + --mode
//	                  dispatches to the named retrieval mode.
//	--mode            retrieval mode: lexical (E2). Unknown or
//	                  unimplemented modes exit non-zero with a message
//	                  naming the value. Ignored when no text is given.
//	--source          single string, source predicate
//	--scope           single string, scope predicate
//	--after           RFC3339 timestamp, lower bound (inclusive)
//	--before          RFC3339 timestamp, upper bound (inclusive)
//	--author          single string, author predicate
//	--filter <key>[=<value>]  repeatable metadata-or-annotation
//	                    predicate. Value optional (C1, t3.o7w.ad.pz.q9
//	                    as amended): a bare key is any-value key-exists,
//	                    `key=value` is strict equality, `key=` is strict
//	                    empty-string equality. One flag only — do not
//	                    add --tag / --set (that decision stands).
//	--k               result cap (default 8, max 50)
//	--json            emit JSON instead of the human table
//
// The global --state-dir flag is inherited from the root command.
func newQueryCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		source   string
		scope    string
		after    string
		before   string
		author   string
		rawPairs []string
		k        int
		asJSON   bool
		mode     string
	)

	cmd := &cobra.Command{
		Use:   "query [text]",
		Short: "Browse or search items in the recall index",
		Long: "Browse or search items in the recall index with a conjunctive filter.\n" +
			"\n" +
			"With no text and no --mode, results are the filtered items newest-first (browse). " +
			"With text and no --mode, results are dense-vector semantic KNN over the filtered population (SR-5.1 default). " +
			"With --mode lexical, results are FTS5/BM25-ranked over the filtered population. " +
			"With --mode hybrid, results are the reciprocal-rank fusion of the semantic and lexical legs " +
			"over the shared filtered population (SR-5.1 hybrid; fusion is core-internal per SR-7.1). " +
			"The --mode flag accepts 'browse', 'lexical', 'semantic', and 'hybrid'.\n" +
			"\n" +
			"The `--filter <key>[=<value>]` flag is repeatable. With a value, the pair matches an item " +
			"when the key/value appears in EITHER the item's ingest-time metadata OR " +
			"any of its annotations, evaluated through one shared code path. " +
			"A bare key (no `=`) matches any item on which the key is present at all — " +
			"any value, either provenance — so tags are filtered as `--filter <tagname>`. " +
			"`key=` matches only an exact empty-string value. " +
			"Results are capped at --k.",
		Args:          cobra.MaximumNArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}

			afterT, err := parseTimeFlag("--after", after)
			if err != nil {
				return err
			}
			beforeT, err := parseTimeFlag("--before", before)
			if err != nil {
				return err
			}

			pairs, err := parseFilterPairs(rawPairs)
			if err != nil {
				return err
			}

			spec := core.FilterSpec{
				Source: source,
				Scope:  scope,
				Author: author,
				After:  afterT,
				Before: beforeT,
				Pairs:  pairs,
			}
			filter, err := core.NewFilter(spec)
			if err != nil {
				return err
			}

			var text string
			if len(args) == 1 {
				text = args[0]
			}

			// Semantic embedder resolution. Two tiers, selected by
			// RECALL_EMBEDDER (see internal/config/tei.go where both
			// this and RECALL_TEI_ENDPOINT are documented):
			//
			//   - "fake" — deterministic concept-basis embedder from
			//     internal/embed/fake. The concept table is loaded
			//     from the JSON file at RECALL_FAKE_CONCEPT_TABLE
			//     (path env var). This is the SR-10.2 unit-tier CLI
			//     seam — testkit's WriteFakeConceptTableJSON writes
			//     its canonical table to a temp file so k5's CLI
			//     e2e tests drive the fake without cmd/recall ever
			//     importing testkit, and a config pointing at an
			//     unreachable TEI stays green because this branch
			//     never dials.
			//   - "tei" / unset / empty — loopback TEI client from
			//     RECALL_TEI_ENDPOINT (default). tei.New parses and
			//     validates the URL but does NOT dial, so non-semantic
			//     query paths (browse, lexical) never touch the
			//     network.
			//
			// No new CLI flags — env vars only per E3 scope. The
			// resolved Embedder is passed to core via WithEmbedder,
			// which takes the core.Embedder interface — tests can
			// wrap it (counters, gates, error injectors) around
			// either tier through the same seam.
			embedder, err := resolveEmbedder()
			if err != nil {
				return err
			}

			envelopes, err := core.QueryStateDir(cmd.Context(), stateDir, core.QueryRequest{
				Filter: filter,
				K:      k,
				Text:   text,
				Mode:   coretype.RetrievalMode(mode),
			}, core.WithEmbedder(embedder))
			if err != nil {
				// Reshape the core-level "unknown mode" sentinel so the
				// operator sees the flag name and the valid enumerants
				// rather than the raw internal error string.
				var ume *core.UnknownModeError
				if errors.As(err, &ume) {
					return fmt.Errorf("--mode %q: not a valid retrieval mode (want one of: %s)",
						string(ume.Mode), strings.Join(validModeSurface, ", "))
				}
				return err
			}

			if asJSON {
				return renderJSON(stdout, envelopes)
			}
			return renderTable(stdout, envelopes, text != "")
		},
	}

	// Context wiring so RunE has a cancellable context to hand core.
	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&source, "source", "", "restrict to items from this source")
	f.StringVar(&scope, "scope", "", "restrict to items in this scope")
	f.StringVar(&after, "after", "", "restrict to items at or after this RFC3339 timestamp")
	f.StringVar(&before, "before", "", "restrict to items at or before this RFC3339 timestamp")
	f.StringVar(&author, "author", "", "restrict to items from this author")
	f.StringArrayVar(&rawPairs, "filter", nil,
		"metadata-or-annotation predicate as <key>[=<value>] (repeatable; bare key means key-exists)")
	f.IntVar(&k, "k", 0, "maximum results to return (default 8, max 50)")
	f.BoolVar(&asJSON, "json", false, "emit results as JSON instead of a table")
	f.StringVar(&mode, "mode", "", "retrieval mode (browse, lexical, semantic, hybrid); ignored when no text is given")
	return cmd
}

// resolveEmbedder picks the semantic embedder from the process
// environment (RECALL_EMBEDDER + tier-specific knobs). See the block
// comment inside newQueryCmd for the tier semantics; this helper
// exists so the RunE closure stays legible and so future tiers
// (release-tier TEI variants, remote fake mirror, etc.) slot in with
// one switch-case addition.
//
// Errors from this helper name the responsible env var so operators
// don't have to grep the code to learn which spelling failed.
func resolveEmbedder() (core.Embedder, error) {
	tier := strings.ToLower(strings.TrimSpace(os.Getenv(config.EmbedderEnvVar)))
	switch tier {
	case "", config.EmbedderTierTEI:
		teiURL, err := config.ResolveTEIEndpoint("")
		if err != nil {
			return nil, err
		}
		return tei.New(tei.Options{BaseURL: teiURL})
	case config.EmbedderTierFake:
		path := os.Getenv(config.FakeConceptTablePathEnvVar)
		if path == "" {
			return nil, fmt.Errorf("%s=fake requires %s to point at a JSON concept-table file",
				config.EmbedderEnvVar, config.FakeConceptTablePathEnvVar)
		}
		tbl, err := fake.LoadConceptTable(path)
		if err != nil {
			return nil, err
		}
		return fake.New(tbl)
	default:
		return nil, fmt.Errorf("%s=%q: unknown tier (want %q or %q)",
			config.EmbedderEnvVar, tier,
			config.EmbedderTierTEI, config.EmbedderTierFake)
	}
}

// parseTimeFlag parses an RFC3339 timestamp, naming the offending flag
// in the error message so the operator knows which value to fix.
func parseTimeFlag(name, raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s: not a valid RFC3339 timestamp: %w", name, err)
	}
	return t, nil
}

// parseFilterPairs parses each `--filter <key>[=<value>]` occurrence.
// A token without `=` is the bare-key any-value key-exists predicate
// (C1); with `=` it splits on the FIRST `=` so a value may itself
// contain `=`, yielding strict equality (`key=` is strict empty-string
// equality — distinct from the bare form). Only an empty key is a
// validation error, surfaced naming the flag.
func parseFilterPairs(raw []string) ([]core.KV, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]core.KV, 0, len(raw))
	for _, s := range raw {
		idx := strings.IndexByte(s, '=')
		if idx < 0 {
			if s == "" {
				return nil, fmt.Errorf("--filter %q: empty key", s)
			}
			out = append(out, core.KV{Key: s})
			continue
		}
		key := s[:idx]
		val := s[idx+1:]
		if key == "" {
			return nil, fmt.Errorf("--filter %q: empty key", s)
		}
		out = append(out, core.KV{Key: key, Value: val, ValueSet: true})
	}
	return out, nil
}
