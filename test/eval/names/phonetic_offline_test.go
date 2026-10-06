package names_test

// The untagged offline run of the phonetic+fuzzy arm on the committed
// name-eval set (SR-10.2, SR-10.3, placed per SR-18.5).
//
// Scope:
//   - the arm (RunPhoneticFuzzy, i.e. Epic 16's namematch.Rank) runs on
//     LoadCommitted with no sidecar: the embedder endpoint variable points
//     at an address nothing can listen on, so a hidden dial would fail;
//   - its results document (BuildResults, Marshal) is written and read
//     back under t.TempDir() only, and lists the four categories in the
//     fixed order plus the overall row, each with the loader's query
//     count and both rates: numeric for a category with queries, null
//     for one with none; the set section carries the loader's counts and
//     shortfall; the embedding arm and the verdict are null;
//   - determinism (asserted here and nowhere else): two runs, each from
//     a fresh load, give byte-identical documents outside "run",
//     per-query candidate lists included;
//   - the file-name listing of test/eval/results/ is unchanged by the
//     test (names only; no file there is read).
//
// Deliberately NOT covered: metric values (they are evidence, not a
// contract); the metric arithmetic and the null rates of a zero-entry
// category on synthetic sets (the metrics unit tests); the embedding arm
// and threshold (the embedding-arm tests); the eval command (its own
// main_test.go).
//
// The committed set has no zero-entry category, so
// TestPhoneticFuzzyArmOfflineZeroEntryCategory drops one category's
// queries from the loaded set in memory and runs the same real pipeline,
// so the null path is exercised end to end on real matcher output.

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/test/eval/names"
)

// offlineUnusableEndpoint is an embedder endpoint no dial can reach:
// nothing listens on port 0.
const offlineUnusableEndpoint = "http://127.0.0.1:0"

// offlineResultsDir is test/eval/results/, relative to this package.
const offlineResultsDir = "../results"

// offlineRun loads the committed set, runs the phonetic+fuzzy arm,
// writes the results document under dir and returns the bytes read back
// and the loader's summary.
func offlineRun(t *testing.T, dir string, run int) ([]byte, names.Summary) {
	t.Helper()
	set, err := names.LoadCommitted()
	if err != nil {
		t.Fatalf("LoadCommitted: %v", err)
	}
	hash, err := names.ContentHash(names.Committed())
	if err != nil {
		t.Fatalf("ContentHash: %v", err)
	}
	lists, err := names.RunPhoneticFuzzy(set)
	if err != nil {
		t.Fatalf("RunPhoneticFuzzy: %v", err)
	}
	res, err := names.BuildResults(names.ResultsInput{
		Set:         set,
		ContentHash: hash,
		// Run metadata differs per run, so the comparison proves it is the
		// only section allowed to differ.
		Run:           names.RunInfo{Commit: "run-" + strconv.Itoa(run), StartedAt: time.Now().UTC().Format(time.RFC3339Nano)},
		PhoneticFuzzy: lists,
		PerQuery:      true,
	})
	if err != nil {
		t.Fatalf("BuildResults: %v", err)
	}
	raw, err := res.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	path := filepath.Join(dir, "run-"+strconv.Itoa(run)+".json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("writing results: %v", err)
	}
	back, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading results back: %v", err)
	}
	return back, set.Summary()
}

// offlineResultsListing returns the file names in test/eval/results/.
func offlineResultsListing(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(offlineResultsDir)
	if err != nil {
		t.Fatalf("listing %s: %v", offlineResultsDir, err)
	}
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Name()
	}
	return out
}

// offlineSections splits a results document into its top-level sections.
func offlineSections(t *testing.T, raw []byte) map[string]json.RawMessage {
	t.Helper()
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("results are not a JSON object: %v", err)
	}
	return doc
}

// offlineRow is one metrics row as the document carries it; the rates
// stay raw so null and a number are told apart.
type offlineRow struct {
	Category        names.Category  `json:"category"`
	Queries         *int            `json:"queries"`
	Top5HitRate     json.RawMessage `json:"top5_hit_rate"`
	WrongPersonRate json.RawMessage `json:"wrong_person_rate"`
	MeanCandidates  json.RawMessage `json:"mean_candidates_per_query"`
}

// checkOfflineRow asserts row has want queries and both rates numeric
// (within their ranges) when want > 0, or both null when want == 0.
func checkOfflineRow(t *testing.T, label string, row offlineRow, want int) {
	t.Helper()
	if row.Queries == nil {
		t.Errorf("%s: no query count", label)
	} else if *row.Queries != want {
		t.Errorf("%s: %d queries, the loader counts %d", label, *row.Queries, want)
	}
	for _, r := range []struct {
		name string
		raw  json.RawMessage
		max  float64 // 0 means unbounded above
	}{
		{"top5_hit_rate", row.Top5HitRate, 1},
		{"wrong_person_rate", row.WrongPersonRate, 0},
		{"mean_candidates_per_query", row.MeanCandidates, 0},
	} {
		if r.raw == nil {
			t.Errorf("%s: %s is missing", label, r.name)
			continue
		}
		if want == 0 {
			if string(r.raw) != "null" {
				t.Errorf("%s: zero-entry category reports %s = %s, want null", label, r.name, r.raw)
			}
			continue
		}
		var v float64
		if err := json.Unmarshal(r.raw, &v); err != nil {
			t.Errorf("%s: %s = %s, want a number", label, r.name, r.raw)
			continue
		}
		if v < 0 || (r.max > 0 && v > r.max) {
			t.Errorf("%s: %s = %v is out of range", label, r.name, v)
		}
	}
}

func TestPhoneticFuzzyArmOfflineOnCommittedSet(t *testing.T) {
	t.Setenv(config.TEIEndpointEnvVar, offlineUnusableEndpoint)
	before := offlineResultsListing(t)
	dir := t.TempDir()

	first, sum := offlineRun(t, dir, 1)
	second, _ := offlineRun(t, dir, 2)
	doc := offlineSections(t, first)

	t.Run("categories and overall carry the loader's counts and both rates", func(t *testing.T) {
		var arm struct {
			Categories []offlineRow `json:"categories"`
			Overall    *offlineRow  `json:"overall"`
		}
		if err := json.Unmarshal(doc["phonetic_fuzzy"], &arm); err != nil {
			t.Fatalf("phonetic_fuzzy section: %v", err)
		}
		var got []names.Category
		for _, r := range arm.Categories {
			got = append(got, r.Category)
		}
		if !slices.Equal(got, names.Categories()) {
			t.Fatalf("category rows %v, want %v in that order", got, names.Categories())
		}
		for i, c := range sum.Categories {
			checkOfflineRow(t, string(c.Category), arm.Categories[i], c.Count)
		}
		if arm.Overall == nil {
			t.Fatal("no overall row")
		}
		checkOfflineRow(t, "overall", *arm.Overall, sum.Overall)
	})

	t.Run("set section carries the loader's counts and shortfall", func(t *testing.T) {
		var set struct {
			Counts *names.Summary `json:"counts"`
		}
		if err := json.Unmarshal(doc["set"], &set); err != nil {
			t.Fatalf("set section: %v", err)
		}
		if set.Counts == nil {
			t.Fatal("set section has no counts")
		}
		if !reflect.DeepEqual(*set.Counts, sum) {
			t.Errorf("set counts %+v, the loader summarizes %+v", *set.Counts, sum)
		}
	})

	t.Run("embedding arm and verdict are null", func(t *testing.T) {
		for _, k := range []string{"embedding", "verdict"} {
			if v, ok := doc[k]; !ok || string(v) != "null" {
				t.Errorf("%s = %s (present %v), want null", k, v, ok)
			}
		}
	})

	t.Run("two runs are identical outside run", func(t *testing.T) {
		again := offlineSections(t, second)
		if bytes.Equal(doc["run"], again["run"]) {
			t.Fatal("the two runs share run metadata; the comparison would not isolate it")
		}
		delete(doc, "run")
		delete(again, "run")
		if _, ok := doc["per_query"]; !ok {
			t.Error("per_query is missing, so candidate lists are not compared")
		}
		for k := range again {
			if _, ok := doc[k]; !ok {
				t.Errorf("section %q is only in the second run", k)
			}
		}
		for k, v := range doc {
			if !bytes.Equal(v, again[k]) {
				t.Errorf("section %q differs between runs", k)
			}
		}
	})

	if after := offlineResultsListing(t); !slices.Equal(before, after) {
		t.Errorf("%s listing changed:\nbefore %v\nafter  %v", offlineResultsDir, before, after)
	}
}

// TestPhoneticFuzzyArmOfflineZeroEntryCategory: with every query of one
// category removed from the loaded committed set, the real arm, metrics
// and serialization report that category as queries 0 with null rates,
// while every other category and the overall row stay numeric and carry
// the reduced counts.
func TestPhoneticFuzzyArmOfflineZeroEntryCategory(t *testing.T) {
	t.Setenv(config.TEIEndpointEnvVar, offlineUnusableEndpoint)
	for _, dropped := range names.Categories() {
		t.Run(string(dropped), func(t *testing.T) {
			set, err := names.LoadCommitted()
			if err != nil {
				t.Fatalf("LoadCommitted: %v", err)
			}
			kept := slices.DeleteFunc(slices.Clone(set.Queries), func(q names.Query) bool {
				return q.Category == dropped
			})
			if len(kept) == len(set.Queries) {
				t.Fatalf("the committed set has no %s queries; nothing was dropped", dropped)
			}
			set.Queries = kept
			sum := names.Summarize(kept)

			lists, err := names.RunPhoneticFuzzy(set)
			if err != nil {
				t.Fatalf("RunPhoneticFuzzy: %v", err)
			}
			res, err := names.BuildResults(names.ResultsInput{
				Set:           set,
				ContentHash:   "sha256:reduced-set",
				Run:           names.RunInfo{Commit: "zero-entry"},
				PhoneticFuzzy: lists,
			})
			if err != nil {
				t.Fatalf("BuildResults: %v", err)
			}
			raw, err := res.Marshal()
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			doc := offlineSections(t, raw)
			var arm struct {
				Categories []offlineRow `json:"categories"`
				Overall    *offlineRow  `json:"overall"`
			}
			if err := json.Unmarshal(doc["phonetic_fuzzy"], &arm); err != nil {
				t.Fatalf("phonetic_fuzzy section: %v", err)
			}
			var got []names.Category
			for _, r := range arm.Categories {
				got = append(got, r.Category)
			}
			if !slices.Equal(got, names.Categories()) {
				t.Fatalf("category rows %v, want %v in that order (the empty one kept)", got, names.Categories())
			}
			for i, c := range sum.Categories {
				if c.Category == dropped && c.Count != 0 {
					t.Fatalf("Summarize counts %d %s queries after dropping them all", c.Count, dropped)
				}
				checkOfflineRow(t, string(c.Category), arm.Categories[i], c.Count)
			}
			if arm.Overall == nil {
				t.Fatal("no overall row")
			}
			checkOfflineRow(t, "overall", *arm.Overall, len(kept))
		})
	}
}
