package main

// `recall query` binding (SR-7.2 + SR-7.1). This file wires the flag
// surface only: parse, hand off to core.QueryStateDir, delegate to the
// renderer. No filter logic, no ordering, no store import — the SR-7.1
// discipline (grep-audit: `grep -R internal/store cmd/` returns empty)
// depends on that being enforced here.

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
)

// newQueryCmd registers the `query` subcommand.
//
// Flag surface (t3.o7w.ad.pz.q9):
//
//   --source          single string, source predicate
//   --scope           single string, scope predicate
//   --after           RFC3339 timestamp, lower bound (inclusive)
//   --before          RFC3339 timestamp, upper bound (inclusive)
//   --author          single string, author predicate
//   --filter key=value  repeatable metadata-or-annotation predicate.
//                       The spelling is the architectural decision from
//                       t3.o7w.ad.pz.q9; do not add --tag / --set.
//   --k               result cap (default 8, max 50)
//   --json            emit JSON instead of the human table
//
// The global --state-dir flag is inherited from the root command.
func newQueryCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		source    string
		scope     string
		after     string
		before    string
		author    string
		rawPairs  []string
		k         int
		asJSON    bool
	)

	cmd := &cobra.Command{
		Use:   "query",
		Short: "Browse items in the recall index",
		Long: "Browse items in the recall index with a conjunctive filter.\n" +
			"\n" +
			"The `--filter key=value` flag is repeatable; each pair matches an item " +
			"when the key/value appears in EITHER the item's ingest-time metadata OR " +
			"any of its annotations, evaluated through one shared code path. " +
			"Results are returned newest-first, capped at --k.",
		Args:          cobra.NoArgs,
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

			envelopes, err := core.QueryStateDir(cmd.Context(), stateDir, core.QueryRequest{
				Filter: filter,
				K:      k,
			})
			if err != nil {
				return err
			}

			if asJSON {
				return renderJSON(stdout, envelopes)
			}
			return renderTable(stdout, envelopes)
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
		"metadata-or-annotation predicate as key=value (repeatable)")
	f.IntVar(&k, "k", 0, "maximum results to return (default 8, max 50)")
	f.BoolVar(&asJSON, "json", false, "emit results as JSON instead of a table")
	return cmd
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

// parseFilterPairs splits each `--filter key=value` occurrence on the
// FIRST `=` so a value may itself contain `=`. Empty keys and missing
// `=` are surfaced as validation errors naming the flag.
func parseFilterPairs(raw []string) ([]core.KV, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]core.KV, 0, len(raw))
	for _, s := range raw {
		idx := strings.IndexByte(s, '=')
		if idx < 0 {
			return nil, fmt.Errorf("--filter %q: expected key=value", s)
		}
		key := s[:idx]
		val := s[idx+1:]
		if key == "" {
			return nil, fmt.Errorf("--filter %q: empty key", s)
		}
		out = append(out, core.KV{Key: key, Value: val})
	}
	return out, nil
}
