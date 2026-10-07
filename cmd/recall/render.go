package main

// Renderers for the `query` binding (and, below, `annotate` and
// `poster list|get|lookup`, which share the JSON encoder settings and the
// pagination trailer). Two paths:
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
	// Posters on hits (SR-9.2), right under the rows they describe. The
	// block prints only when at least one result carries posters; without
	// any the table is byte-identical to before.
	if err := renderHitPosters(w, page.Results); err != nil {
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
	// Matched-posters line (SR-9.1). Printed only when the query used
	// --poster (the page then carries matched_posters, possibly empty);
	// without it the page has none and this prints nothing, so the table
	// is byte-identical to before.
	if page.MatchedPosters != nil {
		if err := renderMatchedPosters(w, page.MatchedPosters); err != nil {
			return err
		}
	}
	if err := renderPaginationTrailer(w, page.HasMore, page.NextCursor, page.MoreBeyondBudget); err != nil {
		return err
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

// renderMatchedPosters writes the --poster trailer line in the query
// table's "--- " trailer convention: every matched poster in page order
// (poster ID ascending), each with how the value matched it — the
// matched accrued name, or "ID" when the value was the poster ID — and
// its current name ("-" when unknown). No match prints "none". The JSON
// path (matched_posters) is the machine contract.
//
//	--- matched posters: work:U0EXAMPLE01 (matched "Old Name", current "New Name"), work:U0EXAMPLE02 (matched ID, current -)
func renderMatchedPosters(w io.Writer, matched []core.MatchedPoster) error {
	if len(matched) == 0 {
		_, err := fmt.Fprintln(w, "\n--- matched posters: none")
		return err
	}
	parts := make([]string, len(matched))
	for i, m := range matched {
		how := "ID"
		if m.MatchedName != nil {
			how = strconv.Quote(oneLine(*m.MatchedName))
		}
		current := "-"
		if m.CurrentName != nil {
			current = strconv.Quote(oneLine(*m.CurrentName))
		}
		parts[i] = fmt.Sprintf("%s (matched %s, current %s)", m.PosterID, how, current)
	}
	_, err := fmt.Fprintf(w, "\n--- matched posters: %s\n", strings.Join(parts, ", "))
	return err
}

// renderHitPosters writes the posters-on-hits block (SR-9.2) in the query
// table's "--- " trailer convention, leaving the table and its AUTHOR
// column untouched. One line per result that carries posters, in result
// order, keyed by the row's ITEM cell; each poster shows its ID, the
// distinct names recorded at ingest on that result ("-" when none) and
// its current name ("-" when unknown). Results without posters get no
// line, and with none at all nothing prints. The JSON path (posters) is
// the machine contract.
//
//	--- posters by item:
//	  12@ref: work:U0EXAMPLE01 (at ingest "Old Name"; current "New Name")
//	  40: work:U0EXAMPLE02 (at ingest "A", "B"; current -), work:U0EXAMPLE03 (at ingest -; current "C")
func renderHitPosters(w io.Writer, results []coretype.Envelope) error {
	var lines []string
	for _, e := range results {
		if len(e.Posters) == 0 {
			continue
		}
		parts := make([]string, len(e.Posters))
		for i, p := range e.Posters {
			atIngest := "-"
			if len(p.NamesAtIngest) > 0 {
				names := make([]string, len(p.NamesAtIngest))
				for j, n := range p.NamesAtIngest {
					names[j] = strconv.Quote(oneLine(n))
				}
				atIngest = strings.Join(names, ", ")
			}
			current := "-"
			if p.CurrentName != nil {
				current = strconv.Quote(oneLine(*p.CurrentName))
			}
			parts[i] = fmt.Sprintf("%s (at ingest %s; current %s)", p.PosterID, atIngest, current)
		}
		lines = append(lines, "  "+formatItemRef(e)+": "+strings.Join(parts, ", "))
	}
	if len(lines) == 0 {
		return nil
	}
	_, err := fmt.Fprintf(w, "\n--- posters by item:\n%s\n", strings.Join(lines, "\n"))
	return err
}

// renderPaginationTrailer writes the shared pagination trailer line of
// every paged table (SR-5.4): `recall query`, `recall poster list`
// (SR-8.4), `recall poster lookup` (SR-8.6), `recall poster
// conversations` and `recall conversation members` (SR-8.7) print
// exactly these strings. A non-final page shows the
// resume cursor; the final page shows a terminal marker so an operator
// can distinguish "done" from "output was truncated by their pager".
// The cursor is entirely absent from the JSON path on a final page;
// this table variant is a human affordance and prints an explicit
// "(no more results)" instead — the JSON path is the machine contract.
func renderPaginationTrailer(w io.Writer, hasMore bool, nextCursor *string, moreBeyondBudget bool) error {
	if hasMore && nextCursor != nil {
		_, err := fmt.Fprintf(w, "\n--- more results available; resume with --cursor %s\n", *nextCursor)
		return err
	}
	if moreBeyondBudget {
		// b.rgh: the chain stopped because the delivery budget (max_total)
		// was exhausted while matching items remain — NOT genuine
		// completion. The old "(no more results)" marker lied here; say so
		// truthfully so an operator knows raising --max-total retrieves the
		// rest. (Exact remaining count on ranked modes is deferred to b.wxp.)
		_, err := fmt.Fprintln(w, "\n--- delivery budget (max-total) reached; more matching results exist — raise --max-total to retrieve them")
		return err
	}
	_, err := fmt.Fprintln(w, "\n--- (no more results)")
	return err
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

// renderPosterJSON writes a poster or membership result — the shared
// *core.PosterPage of `recall poster list`, the core.PosterRecord of
// `recall poster get`, the *core.PosterLookupPage of `recall poster
// lookup`, the *core.PosterConversationsPage of `recall poster
// conversations` or the *core.ConversationMembersPage of `recall
// conversation members` — verbatim, with the encoder settings of `recall
// query --json` (renderJSON). The JSON tags on the core types are the
// contract (SR-8.1, SR-8.2, SR-8.6, SR-8.7); recall_poster_list /
// recall_poster_get / recall_poster_lookup / recall_poster_conversations
// / recall_conversation_members carry the same bytes.
func renderPosterJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return fmt.Errorf("render json: %w", err)
	}
	return nil
}

// renderPosterListTable writes one row per poster (ID, current name,
// bot and gone flags) followed by the pagination trailer `recall query`
// prints (renderPaginationTrailer). The page carries no request_id, so
// there is no request-id footer.
func renderPosterListTable(w io.Writer, page *core.PosterPage) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tCURRENT NAME\tBOT\tGONE"); err != nil {
		return err
	}
	for _, p := range page.Results {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n",
			p.ID,
			posterNameCell(p.CurrentName),
			triState(p.IsBot),
			triState(p.Gone),
		); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	return renderPaginationTrailer(w, page.HasMore, page.NextCursor, page.MoreBeyondBudget)
}

// renderPosterLookupTable writes one row per candidate (poster ID,
// matched name, whether the matched name is current, current name, score
// to two decimals, match kind) followed by the pagination trailer
// `recall query` prints (renderPaginationTrailer). The page carries no
// request_id, so there is no request-id footer. The JSON path carries
// the exact score.
func renderPosterLookupTable(w io.Writer, page *core.PosterLookupPage) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tMATCHED NAME\tCURRENT\tCURRENT NAME\tSCORE\tKIND"); err != nil {
		return err
	}
	for _, c := range page.Results {
		current := "no"
		if c.MatchedNameIsCurrent {
			current = "yes"
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%.2f\t%s\n",
			c.PosterID,
			nonEmpty(oneLine(c.MatchedName)),
			current,
			posterNameCell(c.CurrentName),
			c.Score,
			c.MatchKind,
		); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	return renderPaginationTrailer(w, page.HasMore, page.NextCursor, page.MoreBeyondBudget)
}

// renderPosterConversationsTable writes one row per conversation of a
// `recall poster conversations` page (reference, current name, kind, and
// the membership's first- and last-seen times in RFC 3339 UTC) followed
// by the pagination trailer `recall query` prints
// (renderPaginationTrailer). The page carries no request_id, so there is
// no request-id footer.
func renderPosterConversationsTable(w io.Writer, page *core.PosterConversationsPage) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "CONVERSATION\tCURRENT NAME\tKIND\tFIRST SEEN\tLAST SEEN"); err != nil {
		return err
	}
	for _, c := range page.Results {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
			c.Conversation,
			posterNameCell(c.CurrentName),
			nonEmpty(oneLine(c.Kind)),
			c.FirstSeen.UTC().Format(time.RFC3339),
			c.LastSeen.UTC().Format(time.RFC3339),
		); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	return renderPaginationTrailer(w, page.HasMore, page.NextCursor, page.MoreBeyondBudget)
}

// renderConversationMembersTable writes one row per member of a `recall
// conversation members` page (poster ID, current name, bot and gone
// flags) followed by the pagination trailer `recall query` prints
// (renderPaginationTrailer). The page carries no request_id, so there is
// no request-id footer.
func renderConversationMembersTable(w io.Writer, page *core.ConversationMembersPage) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tCURRENT NAME\tBOT\tGONE"); err != nil {
		return err
	}
	for _, m := range page.Results {
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n",
			m.PosterID,
			posterNameCell(m.CurrentName),
			triState(m.IsBot),
			triState(m.Gone),
		); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	return renderPaginationTrailer(w, page.HasMore, page.NextCursor, page.MoreBeyondBudget)
}

// renderPosterRecordText writes one poster record: its fields, then its
// name history in first-seen order with the RFC 3339 UTC observation
// times.
func renderPosterRecordText(w io.Writer, rec core.PosterRecord) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	rows := [][2]string{
		{"ID", rec.ID},
		{"CURRENT NAME", posterNameCell(rec.CurrentName)},
		{"BOT", triState(rec.IsBot)},
		{"GONE", triState(rec.Gone)},
		{"SOURCE IDENTITIES", strings.Join(rec.SourceIdentities, ", ")},
	}
	for _, r := range rows {
		if _, err := fmt.Fprintf(tw, "%s\t%s\n", r[0], r[1]); err != nil {
			return err
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w); err != nil {
		return err
	}
	if len(rec.Names) == 0 {
		_, err := fmt.Fprintln(w, "(no names observed)")
		return err
	}
	tw = tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "NAME\tFIRST SEEN\tLAST SEEN\tCURRENT"); err != nil {
		return err
	}
	for _, n := range rec.Names {
		current := "no"
		if n.Current {
			current = "yes"
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n",
			nonEmpty(oneLine(n.Name)),
			n.FirstSeen.UTC().Format(time.RFC3339),
			n.LastSeen.UTC().Format(time.RFC3339),
			current,
		); err != nil {
			return err
		}
	}
	return tw.Flush()
}

// posterNameCell renders a nullable poster name for a table cell: "-"
// when unknown, flattened to one line otherwise.
func posterNameCell(name *string) string {
	if name == nil {
		return "-"
	}
	return nonEmpty(oneLine(*name))
}

// triState renders a tri-state poster flag (SR-8.2): true, false, or
// unknown when the flag is null.
func triState(b *bool) string {
	switch {
	case b == nil:
		return "unknown"
	case *b:
		return "true"
	default:
		return "false"
	}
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
