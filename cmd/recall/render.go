package main

// Renderers for the `query` binding. Two paths:
//
//   - renderJSON serializes the shared coretype.Envelope slice DIRECTLY
//     — no field renaming, no wrapper object. SR-5.5's "single
//     serialization source" is the tag set on the envelope struct;
//     rewriting it in the binding would defeat the point.
//   - renderTable emits a human-friendly table. Deliberately terse: the
//     JSON path is the machine contract, so the table is free to elide
//     fields (score/mode are degenerate in browse) and truncate long
//     text.
//
// An empty envelope slice renders as `[]` (JSON) or as the header-only
// table (text). Both exit 0; the caller returns nil.

import (
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// textPreviewLimit caps the per-row text width in the table. 80 chars
// balances "enough to recognize the item" against terminal-width
// realities; JSON callers see the full text.
const textPreviewLimit = 80

// renderJSON writes the page as a JSON object with the SR-5.4 page
// shape: `{ "results": [...], "has_more": bool, "more_beyond_budget": bool, "cursor": "..." }`.
// The cursor field is ABSENT on the final page (design pin: omitempty
// on a nil pointer, never present-but-empty). Results is always a
// non-nil slice so it serializes as `[]` for empty pages.
func renderJSON(w io.Writer, page *core.Page) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(page); err != nil {
		return fmt.Errorf("render json: %w", err)
	}
	return nil
}

// renderTable writes a tab-aligned human table. Columns:
//
//	Browse (no text):        TIMESTAMP | SCOPE | AUTHOR | TEXT | ITEM
//	Text query (any mode):   SCORE | TIMESTAMP | SCOPE | AUTHOR | TEXT | ITEM
//
// The score column is added only for text queries so browse rows keep
// the E1 presentation byte-identical (score would be a degenerate 0
// column and the JSON path is the machine contract anyway).
func renderTable(w io.Writer, page *core.Page, withScore bool) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if withScore {
		if _, err := fmt.Fprintln(tw, "SCORE\tTIMESTAMP\tSCOPE\tAUTHOR\tTEXT\tITEM"); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(tw, "TIMESTAMP\tSCOPE\tAUTHOR\tTEXT\tITEM"); err != nil {
			return err
		}
	}
	for _, e := range page.Results {
		itemRef := formatItemRef(e)
		if withScore {
			if _, err := fmt.Fprintf(tw, "%.4f\t%s\t%s\t%s\t%s\t%s\n",
				e.Score,
				e.Timestamp.UTC().Format(time.RFC3339),
				nonEmpty(e.Scope),
				nonEmpty(authorFrom(e)),
				truncate(oneLine(e.Text), textPreviewLimit),
				itemRef,
			); err != nil {
				return err
			}
			continue
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
			e.Timestamp.UTC().Format(time.RFC3339),
			nonEmpty(e.Scope),
			nonEmpty(authorFrom(e)),
			truncate(oneLine(e.Text), textPreviewLimit),
			itemRef,
		); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	// Browse truncation magnitude (b.b81). On a browse response the core
	// attaches total_matching — the full count of filter matches, of
	// which this page shows only the newest len(results). Surface it as
	// "showing newest N of TOTAL" so an operator SEES that older matches
	// exist beyond the newest-k window and that adding query text would
	// rank over the whole history. Ranked modes leave TotalMatching nil,
	// so this trailer prints only for browse.
	if page.TotalMatching != nil {
		if _, err := fmt.Fprintf(w, "\n--- showing newest %d of %d matching (browse is newest-first; add query text to rank over the full history)\n",
			len(page.Results), *page.TotalMatching); err != nil {
			return err
		}
	}
	// Pagination trailer (SR-5.4): a non-final page shows the resume
	// cursor; the final page shows a terminal marker so an operator
	// can distinguish "done" from "output was truncated by their pager".
	// The cursor is entirely absent from the JSON path on a final page;
	// this table variant is a human affordance and prints an explicit
	// "(no more results)" instead — the JSON path is the machine
	// contract.
	if page.HasMore && page.NextCursor != nil {
		if _, err := fmt.Fprintf(w, "\n--- more results available; resume with --cursor %s\n", *page.NextCursor); err != nil {
			return err
		}
	} else if page.MoreBeyondBudget {
		// b.rgh: the chain stopped because the delivery budget (max_total)
		// was exhausted while matching items remain — NOT genuine
		// completion. The old "(no more results)" marker lied here; say so
		// truthfully so an operator knows raising --max-total retrieves the
		// rest. (Exact remaining count on ranked modes is deferred to b.wxp.)
		if _, err := fmt.Fprintln(w, "\n--- delivery budget (max-total) reached; more matching results exist — raise --max-total to retrieve them"); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintln(w, "\n--- (no more results)"); err != nil {
			return err
		}
	}
	// Request-id footer (SR-2.2). Printed LAST in the trailer block so
	// the pagination marker stays adjacent to the results. Emitted only
	// when the page carries a non-empty id; a pre-feature-cursor
	// continuation leaves RequestID nil/empty and prints no footer at all
	// (absent-not-empty, matching the JSON path's omitempty pin).
	if page.RequestID != nil && *page.RequestID != "" {
		if _, err := fmt.Fprintf(w, "\n--- request_id: %s\n", *page.RequestID); err != nil {
			return err
		}
	}
	return nil
}

// authorFrom returns the envelope's Author field. Kept as a named
// function (rather than inlined) so any future reshaping of the
// author seam — e.g. carrying multiple constituents' authors — has
// one site to change.
func authorFrom(e coretype.Envelope) string { return e.Author }

// formatItemRef builds a compact "itemID[@sourceRef]" reference for the
// first constituent — sufficient for humans to locate the item, and
// stable across browse (Constituents always has ≥1 entry in browse).
func formatItemRef(e coretype.Envelope) string {
	if len(e.Constituents) == 0 {
		return "-"
	}
	c := e.Constituents[0]
	id := strconv.FormatInt(c.ItemID, 10)
	if c.SourceRef == "" {
		return id
	}
	return id + "@" + c.SourceRef
}

func nonEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// oneLine flattens embedded newlines/tabs so a multi-line item doesn't
// destroy the table layout. Whitespace is collapsed to single spaces.
func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	// Collapse runs of spaces.
	for strings.Contains(s, "  ") {
		s = strings.ReplaceAll(s, "  ", " ")
	}
	return strings.TrimSpace(s)
}

// renderAnnotateJSON serialises the AnnotateResult verbatim. E10's
// structured annotate binding is required to produce the same shape, so
// SR-5.5's single-serialization-source rule applies: the JSON tags on
// core.AnnotateResult are the contract, not a wrapper defined here.
func renderAnnotateJSON(w io.Writer, res core.AnnotateResult) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(res); err != nil {
		return fmt.Errorf("render annotate json: %w", err)
	}
	return nil
}

// renderAnnotateText writes a human-readable confirmation of the
// AnnotateResult. Idempotent no-ops are called out explicitly so an
// operator re-running an annotate sees "already attached" instead of
// wondering whether the second call had any effect.
func renderAnnotateText(w io.Writer, res core.AnnotateResult) error {
	if _, err := fmt.Fprintf(w, "annotated item %d\n", res.ItemID); err != nil {
		return err
	}
	for _, t := range res.NewTags {
		if _, err := fmt.Fprintf(w, "  attached tag %q\n", t); err != nil {
			return err
		}
	}
	for _, t := range res.ExistingTags {
		if _, err := fmt.Fprintf(w, "  tag %q already attached (no-op)\n", t); err != nil {
			return err
		}
	}
	for _, e := range res.NewEntries {
		if _, err := fmt.Fprintf(w, "  attached %s=%q\n", e.Key, e.Value); err != nil {
			return err
		}
	}
	for _, e := range res.ExistingEntries {
		if _, err := fmt.Fprintf(w, "  entry %s=%q already attached (no-op)\n", e.Key, e.Value); err != nil {
			return err
		}
	}
	return nil
}

// truncate caps s at n runes, appending "…" when truncated. Rune-aware
// so multi-byte characters don't split at a boundary.
func truncate(s string, n int) string {
	if n <= 0 {
		return ""
	}
	i := 0
	for pos := range s {
		if i == n {
			return s[:pos] + "…"
		}
		i++
	}
	return s
}
