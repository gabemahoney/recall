package main

// `recall query` binding. This file wires the flag
// surface only: parse, hand off to core.QueryPageStateDir, delegate to
// the renderer. No filter logic, no ordering, no pagination arithmetic,
// no store import — the discipline (grep-audit:
// `grep -R internal/store cmd/` returns empty) depends on that being
// enforced here.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/serve"
)

// validModeSurface is the operator-facing list of --mode values.
// Kept adjacent to the flag registration so a new mode adds one entry
// here and one enum value in
// coretype/envelope.go — no third source of truth.
var validModeSurface = []string{
	string(coretype.RetrievalModeBrowse),
	string(coretype.RetrievalModeLexical),
	string(coretype.RetrievalModeSemantic),
	string(coretype.RetrievalModeHybrid),
}

// cursorConflictFlags is the exhaustive list of fresh-query flags
// ("canonical field-name list") that MUST NOT combine with
// --cursor. Positional [text] is checked separately (not a flag). The
// design pin: --json and --state-dir are presentation/environment and
// ARE allowed with --cursor. --half-life-days is the recency-bias
// knob and is a fresh-query parameter (round-trips through the
// cursor's normalized query), so it belongs on this list.
var cursorConflictFlags = []string{
	"mode",
	"source",
	"scope",
	"after",
	"before",
	"author",
	// --poster is the poster filter: its resolved poster set is
	// frozen in the cursor, so it is fresh-query-only like --author.
	"poster",
	"filter",
	"k",
	"max-total",
	"half-life-days",
	// --intent is the fresh-query diagnostic parameter (recorded
	// only in query_log.intent). It is fresh-query-only — a continuation
	// updates the originating row where intent already lives — so it is
	// forbidden alongside --cursor like every other fresh-query flag.
	"intent",
}

// newQueryCmd registers the `query` subcommand.
//
// Flag surface:
//
//	[text]            optional positional query payload. Empty or
//	                  whitespace-only text is browse; text + --mode
//	                  dispatches to the named retrieval mode.
//	--mode            retrieval mode: lexical. Unknown or
//	                  unimplemented modes exit non-zero with a message
//	                  naming the value. Ignored when no text is given.
//	--source          single string, source predicate
//	--scope           single string, scope predicate
//	--after           RFC3339 timestamp, lower bound (inclusive)
//	--before          RFC3339 timestamp, upper bound (inclusive)
//	--author          single string, author predicate
//	--poster          poster filter: a poster ID matches that
//	                  poster alone; any other value is a name matched
//	                  exactly across every name a poster has had. The
//	                  page lists the matches in matched_posters. Presence-
//	                  aware: --poster "" reaches validation (an empty-
//	                  after-normalization value is cli_validation).
//	--filter <key>[=<value>]  repeatable metadata-or-annotation predicate
//	--k               at most k per page (absent → core.DefaultK; must be in 1..core.MaxK)
//	--max-total       cumulative delivery cap (default 100, must be >= 1)
//	--cursor          resume token from a prior page; exclusive with
//	                  every fresh-query flag above (naming the
//	                  offender in the error message)
//	--intent          natural-language question behind the query,
//	                  recorded in the query log for diagnostics only
//	                  (no ranking effect); empty/whitespace is absent,
//	                  never an error; trimmed to NULL by the core
//	--json            emit JSON instead of the human table
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newQueryCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		source       string
		scope        string
		after        string
		before       string
		author       string
		poster       string
		rawPairs     []string
		k            int
		maxTotal     int
		cursor       string
		asJSON       bool
		mode         string
		halfLifeDays float64
		intent       string
	)

	cmd := &cobra.Command{
		Use:   "query [text]",
		Short: "Browse or search items in the recall index",
		Long: "Browse or search items in the recall index with a conjunctive filter.\n" +
			"\n" +
			"When semantic search is off, every mode but browse and lexical is refused, so use lexical or browse. " +
			"The semantic/hybrid advice below applies when semantic search is on.\n\n" +
			"With no text and no --mode, results are the filtered items newest-first (browse). " +
			"Browse does NOT rank. Each page returns at most --k matches, fewer at the 20,000-character size limit; " +
			"use --cursor to continue to older matches. Browse output reports \"showing newest N of TOTAL\" " +
			"(the JSON envelope carries total_matching) so you can see the magnitude; when TOTAL exceeds N and the question is topical, " +
			"ADD QUERY TEXT to rank over the full history. Match the mode to the question: exact-token or identifier lookups " +
			"(error codes, literal strings) want --mode lexical with the token alone — extra query words dilute the match, and " +
			"hybrid's semantic leg buries the literal hit under near-topic items; enumeration questions (\"every mention of X\") " +
			"want --mode lexical with the term itself and no scope filter the question didn't name (filters exclude silently); " +
			"topical or persona questions about an author (\"what does X talk about\", \"describe X\") want query text with " +
			"--mode hybrid; \"most recent N\" questions want bare browse, following any returned --cursor if a page returns fewer than N — " +
			"ranked order is relevance, not recency. " +
			"With text and no --mode, results are dense-vector semantic KNN over the filtered population (the default). " +
			"With --mode lexical, results are FTS5/BM25-ranked over the filtered population. " +
			"With --mode hybrid, results are the reciprocal-rank fusion of the semantic and lexical legs " +
			"over the shared filtered population (hybrid; fusion is core-internal). " +
			"Ranked modes are filter-first: --author (and every other filter) narrows the candidate set BEFORE ranking, " +
			"and ranking then spans the author's ENTIRE history — there is no recency window in the ranked modes. " +
			"--author matches an exact author ID; when you already hold the exact author ID, use --author. " +
			"--poster takes a poster ID or any name the poster has had (matched exactly) and reports the posters it matched in matched_posters; " +
			"an empty matched_posters means no poster record matched — use --author instead. " +
			"The --mode flag accepts 'browse', 'lexical', 'semantic', and 'hybrid'.\n" +
			"\n" +
			"The `--filter <key>[=<value>]` flag is repeatable. With a value, the pair matches an item " +
			"when the key/value appears in EITHER the item's ingest-time metadata OR " +
			"any of its annotations, evaluated through one shared code path. " +
			"A bare key (no `=`) matches any item on which the key is present at all — " +
			"any value, either provenance — so tags are filtered as `--filter <tagname>`. " +
			"`key=` matches only an exact empty-string value. " +
			"Results are capped at --k per page and --max-total per cursor chain (service constants).\n\n" +
			core.QuerySizeDescription,
		Args:          cobra.MaximumNArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, readOnly, err := resolveReadStateDir(cmd.Context(), flags)
			if err != nil {
				return err
			}

			f := cmd.Flags()
			kChanged := f.Changed("k")
			cursorSet := cursor != ""
			text := ""
			if len(args) == 1 {
				text = args[0]
			}

			// --cursor exclusivity. ALL fresh-query flags plus
			// the positional [text] are forbidden alongside --cursor.
			// Naming the offender is required so the operator can
			// remove exactly the wrong flag rather than reconstructing
			// the entire prior query from memory.
			if cursorSet {
				var offenders []string
				if len(args) > 0 {
					offenders = append(offenders, "[text]")
				}
				for _, name := range cursorConflictFlags {
					if f.Changed(name) {
						offenders = append(offenders, "--"+name)
					}
				}
				if len(offenders) > 0 {
					// Placement rule (shared with annotate.go/poster.go): stamp
					// cli_validation at the point the
					// validation error value is CONSTRUCTED. Inline checks with
					// no helper (here, --k, --max-total, --half-life-days) are
					// stamped at their RunE raise site; parse helpers
					// (parseTimeFlag, parseFilterPairs) own every error they
					// return and stamp inside the helper. Error() byte-identity
					// keeps stderr/exit code unchanged.
					return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
						"--cursor is exclusive with fresh-query parameters; remove: %s",
						strings.Join(offenders, ", "))}
				}
			}

			// --k and --max-total surface validation, BEFORE any DB
			// access. k==0 with the flag CHANGED means the operator
			// explicitly asked for --k 0, which we reject rather than
			// silently defaulting (design pin: no silent clamp; no
			// silent default of an explicit value).
			if kChanged {
				if k <= 0 {
					return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--k: must be >= 1 (got %d)", k)}
				}
				if k > core.MaxK {
					return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--k: must be <= %d (got %d)", core.MaxK, k)}
				}
			}
			if f.Changed("max-total") && maxTotal <= 0 {
				return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--max-total: must be >= 1 (got %d)", maxTotal)}
			}

			// --half-life-days surface validation. Reject at
			// the surface — never silently coerce — for zero, negative,
			// ±Inf, NaN. Non-numeric input is caught by cobra's Float64
			// parser before we get here and surfaces with the flag name
			// already attached. Rejection happens BEFORE any DB access,
			// mirroring --k / --max-total. Fractional values are
			// accepted (the value must be positive and finite); the caller can
			// pass 0.5 for a half-day half-life.
			if f.Changed("half-life-days") {
				switch {
				case math.IsNaN(halfLifeDays):
					return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--half-life-days: must be a positive finite number (got NaN)")}
				case math.IsInf(halfLifeDays, 0):
					return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--half-life-days: must be a positive finite number (got %v)", halfLifeDays)}
				case halfLifeDays <= 0:
					return &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--half-life-days: must be > 0 (got %v)", halfLifeDays)}
				}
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
			// --poster is presence-aware: an explicit --poster ""
			// is a present value and reaches validation, never "unused".
			// The core owns the normalization; a value empty after it is
			// the shared validation error, restated in CLI spelling
			// ("--poster: <reason>") and stamped cli_validation here,
			// before any DB access (posterCLIValidationError).
			if f.Changed("poster") {
				if err := core.ValidatePosterFilter(poster); err != nil {
					return posterCLIValidationError(err)
				}
				v := poster
				spec.Poster = &v
			}
			filter, err := core.NewFilter(spec)
			if err != nil {
				return err
			}

			// Hold one invocation snapshot for inference and availability.
			// Semantic embedder resolution while on: two tiers, selected by
			// RECALL_EMBEDDER (see internal/config/tei.go where both
			// this and RECALL_TEI_ENDPOINT are documented).
			semanticSearch := config.ReadSemanticSearch(stateDir)
			var embedder core.Embedder
			if semanticSearch {
				embedder, err = resolveEmbedder()
				if err != nil {
					return err
				}
			}

			// query-log switch, resolved per invocation (CLI is
			// one-shot). An invalid RECALL_QUERY_LOG errors the command;
			// off suppresses all capture writes for this query.
			queryLoggingEnabled, err := config.ResolveQueryLogging()
			if err != nil {
				return err
			}

			pageReq := core.PageRequest{
				Filter:    filter,
				K:         k,
				KHasValue: kChanged,
				Text:      text,
				Mode:      coretype.RetrievalMode(mode),
				MaxTotal:  maxTotal,
				Cursor:    cursor,
				// halfLifeDays is 0 when the flag was omitted — the
				// core treats that as the disabled sentinel,
				// so no branch is needed here to translate omission.
				HalfLifeDays: halfLifeDays,
				// intent passes through RAW — trim and empty⇒NULL are the
				// core's job (binding purity: parse/pass, no logic). Empty
				// or whitespace-only is absent, never an error.
				Intent: intent,
				// The caller's declaration (--principal / --principal-env),
				// resolved once before RunE; core's access gate is its only
				// reader. It is not a query parameter, so it is allowed
				// with --cursor and never on cursorConflictFlags.
				Caller: flags.callerDeclaration(),
			}

			// deployment, resolved on EVERY invocation: connectors.yaml,
			// visibility.yaml and the latch
			// are read now, and a valid connectors.yaml declaring an
			// instance sets the latch when writable (the read-only fallback
			// already required it to be set). A config error (either file or
			// the pair) refuses below for every caller, admin included.
			deployment, err := resolveReadDeployment(cmd.Context(), stateDir, readOnly)
			if err != nil {
				return err
			}
			// in a connector deployment or under a config
			// error the admin secret is read on every invocation (this
			// command's own read, never serve's), before the caller
			// gate that compares it (or, under a config error, refuses);
			// a rejected or insecure secret writes its fixed message to
			// stderr ahead of any refusal. Open mode reads nothing.
			deployment = loadAdminSecret(deployment, stateDir, stderr, "recall:")
			// in disabled mode every read writes the fixed
			// warning line to stderr; stdout is unchanged.
			warnDisabledMode(deployment, stderr, "recall:")

			// caller gate and visibility decision: the CLI
			// query's one seam for them. The decision is the gate's
			// outcome on this invocation's deployment, taken by core
			// against the declaration and the database as it is now: open
			// in open and disabled mode and for admin, an accepted
			// caller's visible set, or a refusal. The binding computes no
			// visibility.
			vis := core.GatedVisibility(deployment)

			// The options every core call below shares: the
			// surface label and the capture settings.
			// Query-log diagnostics go to stderr, NEVER stdout (stdout
			// carries the result payload); RECALL_QUERY_LOG=off
			// suppresses every write.
			gateOpts := []core.QueryOption{
				core.WithSurface(core.SurfaceCLI),
				core.WithQueryLogDiagnostics(stderr),
				core.WithQueryLogging(queryLoggingEnabled),
				core.WithQueryStateDirReadOnly(readOnly),
			}

			// caller gate, before the availability provider is
			// opened or consulted and before any embedder call: a
			// refusal prints exactly "recall: <text>" (no request_id
			// line, though a refused fresh query is logged with one
			// while the query log is on) and exits 1, and is left
			// unstamped so no invocation-log row is written. The gate
			// reads the database read-only and creates nothing. The same
			// decision rides into core below, whose gate takes it again
			// for the query itself. Open mode passes straight through.
			if err := core.CheckQueryAccessStateDir(cmd.Context(), stateDir, pageReq, vis, gateOpts...); err != nil {
				return err
			}

			// availability gate: every process that runs a
			// query must consult the provider before mode
			// dispatch so a down query path refuses, with
			// byte-identical text, every mode core's served-modes rule
			// does not serve for this invocation's deployment kind and
			// semantic-search choice. In a one-shot
			// CLI the provider is
			// built from the store handle + sidecar health seams
			// (serve.OpenOneshotAvailability). The
			// provider's underlying store handle is separate from
			// the one QueryPageStateDir opens for the query — SQLite
			// WAL journal mode makes concurrent reads safe.
			availabilityOpts := []serve.OneshotOption{serve.WithOneshotSemanticSearch(semanticSearch)}
			if readOnly {
				availabilityOpts = append(availabilityOpts, serve.WithOneshotReadOnly())
			}
			av, err := openOneshotAvailability(stateDir, stderr, availabilityOpts...)
			if err != nil {
				return err
			}
			defer func() { _ = av.Close() }()

			// The deployment kind resolved above, on this invocation,
			// rides beside the provider: core's served-modes rule reads
			// it. The binding only forwards it.
			queryOpts := append(append([]core.QueryOption(nil), gateOpts...),
				core.WithEmbedder(embedder),
				core.WithAvailability(av.Provider),
				core.WithDeploymentKind(deployment.Kind),
			)
			page, err := core.QueryPageStateDir(cmd.Context(), stateDir, pageReq, vis, queryOpts...)
			if err != nil {
				// BOUNDARY: everything below arrives FROM the
				// core.QueryPageStateDir call — it is post-core and is NOT
				// stamped cli_validation. QueryRefusalError, CursorError, and
				// UnknownModeError read like input validation but originate in
				// the core, so they stay UNWRAPPED (default-deny: no
				// stamp => no row). Likewise unstamped above this line:
				// resolveStateDir/resolveEmbedder/config.ResolveQueryLogging/
				// serve.OpenOneshotAvailability (environment resolution) and
				// core.NewFilter (a core call; its only rejection is shadowed
				// by parseFilterPairs).
				// query-refusal gate: the availability aggregator
				// closed the query path. Surface the BARE reason
				// string so CLI stderr carries the reason CONSTANT
				// verbatim (cobra prefixes "Error: "). The identity
				// property is on the constant (availability.ReasonXxx
				// / FormatUpgradeReason output) — the MCP tool returns
				// it bare; both surfaces read the same constant.
				var refusal *core.QueryRefusalError
				if errors.As(err, &refusal) {
					// when the refusal carries a request id, write
					// it on its OWN stderr line (adjacent to, never inside,
					// the reason). cobra then prints "Error: <reason>" from
					// the bare-reason error we return — the id line landing
					// before that Error: line is accepted. Empty id → no
					// extra line, byte-identical to the pre-feature path.
					if refusal.RequestID != "" {
						if _, werr := fmt.Fprintf(stderr, "request_id: %s\n", refusal.RequestID); werr != nil {
							return werr
						}
					}
					return errors.New(refusal.Reason)
				}
				// Cursor decode failures surface the codec's re-issue
				// guidance; the CLI swaps the codec's parameter word
				// for the flag name (cursorFlagError) so the operator
				// knows which token failed.
				var cerr *core.CursorError
				if errors.As(err, &cerr) {
					return cursorFlagError(cerr)
				}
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
				return renderJSON(stdout, page)
			}
			return renderTable(stdout, page, text != "")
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
	f.StringVar(&poster, "poster", "",
		"restrict to messages by every poster this value matches: an existing poster ID matches that poster alone; "+
			"any other value is a name matched exactly (as poster lookup --exact) across every name a poster has had. "+
			"Results list the matches in matched_posters")
	f.StringArrayVar(&rawPairs, "filter", nil,
		"metadata-or-annotation predicate as <key>[=<value>] (repeatable; bare key means key-exists)")
	// --k default 0 is the "absent" sentinel — cobra's Flags().Changed("k")
	// distinguishes an explicit `--k 0` (rejected) from omission
	// (defaults to core.DefaultK inside the core).
	f.IntVar(&k, "k", 0, fmt.Sprintf("at most k results per page (default %d, max %d)", core.DefaultK, core.MaxK))
	f.IntVar(&maxTotal, "max-total", core.DefaultMaxTotal,
		fmt.Sprintf("cumulative result-count cap across the cursor chain (default %d)", core.DefaultMaxTotal))
	f.StringVar(&cursor, "cursor", "", "resume token from a prior page (exclusive with fresh-query flags)")
	f.BoolVar(&asJSON, "json", false, "emit results as JSON instead of a table")
	f.StringVar(&mode, "mode", "", "retrieval mode (browse, lexical, semantic, hybrid); ignored when no text is given")
	f.Float64Var(&halfLifeDays, "half-life-days", 0,
		"recency-bias half-life in days (positive finite, fractional accepted); "+
			"absent or 0 disables the decay stage. Silently no-ops when --after/--before "+
			"is set or the query has no text.")
	f.StringVar(&intent, "intent", "",
		"the natural-language question behind the query, recorded in the query log "+
			"for diagnostics only, no ranking effect")
	return cmd
}

// cursorFlagError restates a core cursor decode failure as
// "--cursor: <reason>". The codec text already names its parameter
// (core.CursorMsgPrefix); the CLI swaps that for the flag name rather
// than stacking both. Shared by `recall query` and the poster and
// membership commands so their cursor texts stay identical.
func cursorFlagError(cerr *core.CursorError) error {
	return fmt.Errorf("--cursor: %s", strings.TrimPrefix(cerr.Error(), core.CursorMsgPrefix))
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
		// Stamped cli_validation inside the helper (placement rule in the
		// RunE cursor-exclusivity comment): this is the only error the
		// helper returns and it is pre-core input validation.
		return time.Time{}, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("%s: not a valid RFC3339 timestamp: %w", name, err)}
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
				// Stamped cli_validation inside the helper (placement rule
				// in the RunE cursor-exclusivity comment).
				return nil, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--filter %q: empty key", s)}
			}
			out = append(out, core.KV{Key: s})
			continue
		}
		key := s[:idx]
		val := s[idx+1:]
		if key == "" {
			return nil, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--filter %q: empty key", s)}
		}
		out = append(out, core.KV{Key: key, Value: val, ValueSet: true})
	}
	return out, nil
}
