package harness

// Golden legacy re-grade: proof that item_set grading is unchanged.
//
// Scope: for every item_set row in the six tracked eval reports below,
// GradeItemSet(row.Expected.ItemIDs, row.ReturnedItemIDs,
// row.Expected.Tolerance) must reproduce the recorded grade, score
// (exact float equality) and reasoning. The reports are read in place
// and never written; no other file under results/ is read by this test.
// Each report is decoded strictly into Report (unknown fields
// rejected), which also proves old reports still decode into the
// current Report / QueryResult shapes.
//
// A missing file, a decode failure, or a per-file item_set row count
// other than goldenRowsPerFile is a hard failure. If a row stops
// reproducing, legacy scores have moved: fix the grader, never the
// expectations here.

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

const (
	goldenResultsDir  = "../results"
	goldenRowsPerFile = 8
)

// legacyPlanReports are the three tracked b.h7s-groom reports, in a fixed
// order. Besides being golden reports here, their recorded plans are the
// "legacy plan text" of the storyline isolation checks (Epic t1.55k.ck,
// hatching correction 4) and the plans replayed by the legacy
// non-perturbation test.
var legacyPlanReports = []string{
	"b.h7s-groom-run1.json",
	"b.h7s-groom-run2.json",
	"b.h7s-groom-run3.json",
}

// goldenReports are the six tracked reports, in a fixed order.
var goldenReports = append(slices.Clone(legacyPlanReports),
	"b.dog-7b-chunks-run1.json",
	"b.dog-7b-chunks-run2.json",
	"b.dog-7b-chunks-run3.json",
)

// decodeGoldenReport reads path and decodes it strictly into Report.
func decodeGoldenReport(t *testing.T, path string) Report {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden report %s: %v", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var rep Report
	if err := dec.Decode(&rep); err != nil {
		t.Fatalf("strict decode of %s into Report: %v", path, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		t.Fatalf("%s: trailing data after the report object (err=%v)", path, err)
	}
	return rep
}

// TestGoldenLegacyItemSetRegrade re-grades every recorded item_set row
// in the six tracked reports with GradeItemSet and requires an exact
// reproduction of grade, score and reasoning.
func TestGoldenLegacyItemSetRegrade(t *testing.T) {
	total, reproduced := 0, 0
	for _, name := range goldenReports {
		rep := decodeGoldenReport(t, filepath.Join(goldenResultsDir, name))

		rows := 0
		for _, row := range rep.Results {
			if row.Expected.Kind != "item_set" {
				continue
			}
			rows++
			total++
			ok := t.Run(name+"/"+row.QueryID, func(t *testing.T) {
				got := GradeItemSet(row.Expected.ItemIDs, row.ReturnedItemIDs, row.Expected.Tolerance)
				if got.Grade != row.Grade {
					t.Errorf("grade: got %q, recorded %q", got.Grade, row.Grade)
				}
				if got.Score != row.Score {
					t.Errorf("score: got %v, recorded %v", got.Score, row.Score)
				}
				if got.Reasoning != row.Reasoning {
					t.Errorf("reasoning:\n  got      %q\n  recorded %q", got.Reasoning, row.Reasoning)
				}
			})
			if ok {
				reproduced++
			}
		}
		if rows != goldenRowsPerFile {
			t.Errorf("%s: %d item_set rows, want exactly %d", name, rows, goldenRowsPerFile)
		}
	}

	wantTotal := goldenRowsPerFile * len(goldenReports)
	if total != wantTotal {
		t.Fatalf("golden item_set rows: %d, want exactly %d", total, wantTotal)
	}
	t.Logf("%d/%d rows reproduced", reproduced, total)
	if reproduced != total {
		t.Fatalf("only %d/%d legacy item_set rows reproduced; legacy scores moved", reproduced, total)
	}
}
