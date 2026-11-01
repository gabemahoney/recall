package acceptance

// Exact query-log accounting for acceptance queries that recover from probe timeouts.

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// loggedQueryUntilProbesAnswer opts exact-log witnesses into recovery. Each
// callback is one real request; validate its complete durable effect before
// deciding whether to retry. A continuation keeps chainID, including on
// refusals. A fresh refusal has its own displayed ID and exactly one row.
// The callback seam lets controlled tests drive these same accounting checks.
func loggedQueryUntilProbesAnswer(t testing.TB, ctx context.Context, stateDir string, capture bool, chainID string, query func() testkit.MatrixOutcome) testkit.MatrixOutcome {
	t.Helper()
	before := readQueryAttemptLog(t, ctx, stateDir)
	seen := map[string]bool{}
	return queryUntilProbesAnswer(t, ctx, "", func() testkit.MatrixOutcome {
		o := query()
		id := queryAttemptID(t, o)
		if chainID != "" {
			if id != chainID {
				t.Fatalf("%s attempt ID %q; want original chain %q", o.Surface, id, chainID)
			}
		} else {
			if seen[id] {
				t.Fatalf("fresh query reused attempted ID %q", id)
			}
			seen[id] = true
			for _, row := range before.rows {
				if row.RequestID == id {
					t.Fatalf("fresh query reused persisted ID %q", id)
				}
			}
		}
		after := readQueryAttemptLog(t, ctx, stateDir)
		if !capture {
			if len(before.rows) != 0 || before.totalResults != 0 || len(after.rows) != 0 || after.totalResults != 0 {
				t.Fatalf("capture OFF: query_log/result rows before=%d/%d after=%d/%d; want all zero", len(before.rows), before.totalResults, len(after.rows), after.totalResults)
			}
		} else {
			assertQueryAttemptLog(t, before, after, o, id, chainID)
		}
		t.Logf("%s attempt request_id=%s refused=%v reason=%q: validated query_log=%d query_results=%d", o.Surface, id, o.Refused, queryRefusalReason(o), len(after.rows), after.totalResults)
		before = after
		return o
	})
}

func queryAttemptID(t testing.TB, o testkit.MatrixOutcome) string {
	t.Helper()
	var id string
	if o.Refused {
		if o.Page != nil || o.CLI.Stdout != "" || (o.MCP != nil && o.MCP.StructuredContent != nil) {
			t.Fatalf("refused attempt also returned a payload")
		}
		reason := queryRefusalReason(o)
		switch o.Surface {
		case testkit.StatusSurfaceCLI:
			assertCLIRefusalReasonBytes(t, []byte(o.CLI.Stderr), reason)
			assertCLIRequestIDLinePresent(t, []byte(o.CLI.Stderr), reason)
			id, _ = cliRequestIDLineValue([]byte(o.CLI.Stderr))
		case testkit.StatusSurfaceMCP:
			assertMCPRefusalReasonAndAdjacentID(t, o.MCP, reason)
			_, id, _ = strings.Cut(o.Text, mcpRequestIDLineSep)
		default:
			t.Fatalf("unknown query surface %q", o.Surface)
		}
	} else {
		page := requirePage(t, "logged query attempt", o)
		if page.RequestID != nil {
			id = *page.RequestID
		}
	}
	if !testkit.WellFormedRequestID(id) {
		t.Fatalf("%s attempt has absent/malformed ID %q", o.Surface, id)
	}
	return id
}

type queryAttemptLog struct {
	rows         []testkit.QueryLogEntry
	results      map[int64][]testkit.QueryResultEntry
	totalResults int
}

func readQueryAttemptLog(t testing.TB, ctx context.Context, stateDir string) queryAttemptLog {
	t.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("query log read: %v", err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("close query log reader: %v", err)
		}
	}()
	rows, err := testkit.ReadQueryLog(ctx, s)
	if err != nil {
		t.Fatalf("query log read: %v", err)
	}
	total, err := testkit.CountQueryResults(ctx, s)
	if err != nil {
		t.Fatalf("query log read: %v", err)
	}
	snap := queryAttemptLog{rows: rows, results: map[int64][]testkit.QueryResultEntry{}, totalResults: total}
	for _, row := range rows {
		r, err := testkit.ReadQueryResults(ctx, s, row.ID)
		if err != nil {
			t.Fatalf("query log read: %v", err)
		}
		snap.results[row.ID] = r
	}
	return snap
}

func assertQueryAttemptLog(t testing.TB, before, after queryAttemptLog, o testkit.MatrixOutcome, id, chainID string) {
	t.Helper()
	wantRows := len(before.rows)
	if chainID == "" {
		wantRows++
	}
	if len(after.rows) != wantRows {
		t.Fatalf("attempt %s: query_log rows=%d; want exactly %d", id, len(after.rows), wantRows)
	}
	var row testkit.QueryLogEntry
	matches := 0
	for _, r := range after.rows {
		if r.RequestID == id {
			row = r
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("attempt %s: matched %d rows; want exactly one", id, matches)
	}
	// Every unrelated row and result remains byte-for-byte unchanged.
	for _, old := range before.rows {
		if old.RequestID == chainID && !o.Refused {
			continue
		}
		if !slices.Contains(after.rows, old) || !slices.Equal(before.results[old.ID], after.results[old.ID]) {
			t.Fatalf("attempt %s changed unrelated/refused-chain row %+v or its results", id, old)
		}
	}
	var delivered []coretype.Envelope
	if o.Page != nil {
		delivered = o.Page.Results
	}
	if after.totalResults != before.totalResults+len(delivered) {
		t.Fatalf("attempt %s: total query_results=%d; want exactly %d", id, after.totalResults, before.totalResults+len(delivered))
	}
	start := 0
	if chainID == "" {
		if row.Surface != core.Surface(o.Surface) || row.Refused != o.Refused || row.RefusalReason.Valid != o.Refused || row.RefusalReason.String != queryRefusalReason(o) {
			t.Fatalf("attempt %s attribution/refusal does not match actual response: %+v", id, row)
		}
		if !row.LatencyMS.Valid {
			t.Fatalf("fresh query row has no latency")
		}
	} else {
		var old testkit.QueryLogEntry
		found := false
		for _, r := range before.rows {
			if r.RequestID == chainID {
				old = r
				found = true
			}
		}
		if !found {
			t.Fatalf("chain %s has no originating row", chainID)
		}
		start = len(before.results[old.ID])
		want := old
		if !o.Refused {
			want.ResultCount.Int64 += int64(len(delivered))
			want.HasMore.Bool = o.Page.HasMore
		}
		if row != want {
			t.Fatalf("chain %s: row %+v; want %+v (original attribution, latency and metadata retained)", chainID, row, want)
		}
		if len(after.results[row.ID]) < start || !slices.Equal(after.results[row.ID][:start], before.results[old.ID]) {
			t.Fatalf("continuation changed previously delivered result rows")
		}
	}
	wantMore := false
	if o.Page != nil {
		wantMore = o.Page.HasMore
	}
	if chainID == "" || !o.Refused {
		if !row.ResultCount.Valid || row.ResultCount.Int64 != int64(start+len(delivered)) || !row.HasMore.Valid || row.HasMore.Bool != wantMore {
			t.Fatalf("attempt %s: incorrect result_count/has_more: %+v", id, row)
		}
	}
	results := after.results[row.ID]
	if len(results) != start+len(delivered) {
		t.Fatalf("attempt %s: result rows=%d; want exactly %d", id, len(results), start+len(delivered))
	}
	for i, env := range delivered {
		want := testkit.QueryResultEntry{QueryLogID: row.ID, Rank: int64(start + i + 1), ItemID: testkit.SmallestConstituentID(env), Score: env.Score}
		if results[start+i] != want {
			t.Fatalf("attempt %s: result[%d]=%+v; want %+v", id, start+i, results[start+i], want)
		}
	}
}

// loggedSurfacePage is selected only by log witnesses. The shared testkit
// runners keep query's one-attempt raw outcome intact.
func loggedSurfacePage(t *testing.T, ctx context.Context, h *testkit.ServeHarness, surface string, req testkit.SurfaceRequest, capture bool, chainID string) *core.Page {
	t.Helper()
	d := &testkit.MatrixDeployment{StateDir: h.StateDir, CLI: h, Serve: h}
	out := loggedQueryUntilProbesAnswer(t, ctx, h.StateDir, capture, chainID, func() testkit.MatrixOutcome {
		return matrixQuery(t, ctx, d, surface, req)
	})
	return requirePage(t, "logged surface query", out)
}
