package harness

// Label and query-set integrity for test/eval/queries/queries.yaml,
// checked against the committed corpus fixtures (corpus.jsonl,
// index.json, manifest.yaml).
//
// Scope:
//   - Every labeled ref resolves via index.json to exactly its literal
//     ts (item_set item_refs/item_ids; current_decision item_refs/
//     item_ids and stale_item_refs/stale_item_ids), and the ts is an
//     ingestable (non-DM) corpus message.
//   - Query-set coverage: count bound, required categories and kinds.
//   - current-decision label shape: labels live in #zine (found by
//     manifest key), every stale label predates every current label,
//     exactly one evergreen control (empty stale list), and kind
//     current_decision <=> category current-decision.
//   - content_check terms exist somewhere in the ingestable corpus.
//
// Deliberately NOT covered: LoadQueries schema validation (see
// queries_test.go) and grading behaviour (grade_test.go and the e2e
// tests).

import (
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

const (
	queriesPath = "../queries/queries.yaml"
	indexPath   = "../corpus/index.json"
	corpusPath  = "../corpus/corpus.jsonl"
)

// TestLabelsResolveAgainstCorpus pins the labeling contract: every
// item_set query's item_ids, and every current_decision query's
// item_ids and stale_item_ids, must (a) exist in the corpus as
// ingestable (non-DM) messages and (b) match their symbolic refs
// exactly via corpus/index.json. When the corpus is regenerated and ts
// values shift, this test prints the corrected ids.
func TestLabelsResolveAgainstCorpus(t *testing.T) {
	queries, err := LoadQueries(queriesPath)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := corpusfmt.ReadIndex(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := corpusfmt.ReadCorpus(corpusPath)
	if err != nil {
		t.Fatal(err)
	}
	byTs := map[string]corpusfmt.Record{}
	for _, r := range recs {
		byTs[r.Ts] = r
	}

	for _, q := range queries {
		e := q.Expected
		switch e.Kind {
		case "item_set":
			checkLabelRefs(t, q.ID, "item_refs", "item_ids", e.ItemRefs, e.ItemIDs, idx, byTs)
		case "current_decision":
			checkLabelRefs(t, q.ID, "item_refs", "item_ids", e.ItemRefs, e.ItemIDs, idx, byTs)
			checkLabelRefs(t, q.ID, "stale_item_refs", "stale_item_ids", e.StaleItemRefs, e.StaleItemIDs, idx, byTs)
		}
	}
}

// checkLabelRefs asserts refs[i] resolves via idx to ids[i] and that the
// resolved ts is an ingestable corpus message. refsField / idsField name
// the YAML fields in the diagnostics.
func checkLabelRefs(t *testing.T, qid, refsField, idsField string, refs, ids []string, idx corpusfmt.Index, byTs map[string]corpusfmt.Record) {
	t.Helper()
	if len(refs) != len(ids) {
		t.Errorf("query %s: %d %s vs %d %s", qid, len(refs), refsField, len(ids), idsField)
		return
	}
	for i, ref := range refs {
		ts, ok := idx[ref]
		if !ok {
			t.Errorf("query %s: ref %q not in index.json", qid, ref)
			continue
		}
		if ts != ids[i] {
			t.Errorf("query %s: ref %s resolves to %s but %s[%d] = %s (stale label)",
				qid, ref, ts, idsField, i, ids[i])
		}
		rec, ok := byTs[ts]
		if !ok {
			t.Errorf("query %s: labeled ts %s not in corpus", qid, ts)
			continue
		}
		if rec.ChannelKind == "im" || rec.ChannelKind == "mpim" {
			t.Errorf("query %s: labeled ts %s is a DM message — DMs are never ingested", qid, ts)
		}
	}
}

// TestQuerySetCoverage pins the brief's category floor: the required
// categories and all three expectation kinds are represented and the
// total is in 15..30.
func TestQuerySetCoverage(t *testing.T) {
	queries, err := LoadQueries(queriesPath)
	if err != nil {
		t.Fatal(err)
	}
	// Upper bound raised from 25 to 30 by b.3pi (plan b.55k), which
	// appends the six current-decision queries to the 20 legacy ones.
	if n := len(queries); n < 15 || n > 30 {
		t.Fatalf("query count = %d, want 15..30", n)
	}
	byCat := map[string]int{}
	kinds := map[string]int{}
	for _, q := range queries {
		byCat[q.Category]++
		kinds[q.Expected.Kind]++
	}
	for _, cat := range []string{
		"find-conversation", "describe-author", "filter-by-author-and-topic",
		"recency", "cross-channel-topic", "exact-token", "current-decision",
	} {
		if byCat[cat] == 0 {
			t.Errorf("no queries in required category %q", cat)
		}
	}
	for _, kind := range []string{"item_set", "content_check", "current_decision"} {
		if kinds[kind] == 0 {
			t.Errorf("no queries of required expectation kind %q, got %v", kind, kinds)
		}
	}
}

// TestLabelsCurrentDecisionShape pins the current-decision labeling
// rules from Epic t1.55k.ck:
//   - kind current_decision is used exactly by category current-decision;
//   - every current and stale label is a #zine message (by manifest key);
//   - chronology: every stale label is earlier than every current label
//     of the same query (compared as parsed (seconds, sequence), not as
//     strings);
//   - exactly one query (the evergreen control) has an empty stale list,
//     so every other query has at least one stale label.
//
// Diagnostics name the query and the offending label (ref when the
// labels line up with their refs, else the raw ts).
func TestLabelsCurrentDecisionShape(t *testing.T) {
	queries, err := LoadQueries(queriesPath)
	if err != nil {
		t.Fatal(err)
	}
	m, err := corpusfmt.LoadManifest(storylineManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	zineID := channelID(t, m, storylineChannelKey)
	recs, err := corpusfmt.ReadCorpus(corpusPath)
	if err != nil {
		t.Fatal(err)
	}
	byTs := map[string]corpusfmt.Record{}
	for _, r := range recs {
		byTs[r.Ts] = r
	}

	var controls []string
	cdCount := 0
	for _, q := range queries {
		isKind := q.Expected.Kind == "current_decision"
		isCat := q.Category == "current-decision"
		if isKind != isCat {
			t.Errorf("query %s: kind %q with category %q; kind current_decision must pair with category current-decision",
				q.ID, q.Expected.Kind, q.Category)
		}
		if !isKind {
			continue
		}
		cdCount++
		current := cdLabels(q.Expected.ItemRefs, q.Expected.ItemIDs)
		stale := cdLabels(q.Expected.StaleItemRefs, q.Expected.StaleItemIDs)
		if len(stale) == 0 {
			controls = append(controls, q.ID)
		}

		for _, set := range []struct {
			role   string
			labels []cdLabel
		}{{"current", current}, {"stale", stale}} {
			for _, l := range set.labels {
				rec, ok := byTs[l.ts]
				if !ok {
					t.Errorf("query %s: %s label %s is not a corpus message", q.ID, set.role, l)
					continue
				}
				if rec.ChannelID != zineID {
					t.Errorf("query %s: %s label %s is in #%s, want #%s", q.ID, set.role, l, rec.ChannelName, storylineChannelKey)
				}
			}
		}

		var earliest cdLabel
		var earliestKey [2]int64
		for _, l := range current {
			k, ok := parseCorpusTs(t, q.ID, l)
			if !ok {
				continue
			}
			if earliest.ts == "" || tsLess(k, earliestKey) {
				earliest, earliestKey = l, k
			}
		}
		if earliest.ts == "" {
			continue
		}
		for _, l := range stale {
			k, ok := parseCorpusTs(t, q.ID, l)
			if !ok {
				continue
			}
			if !tsLess(k, earliestKey) {
				t.Errorf("query %s: stale label %s is not earlier than current label %s (every stale label must precede every current label)",
					q.ID, l, earliest)
			}
		}
	}
	if cdCount == 0 {
		t.Fatal("no current_decision queries in queries.yaml")
	}
	if len(controls) != 1 {
		t.Errorf("%d current-decision queries have an empty stale list %v, want exactly 1 (the evergreen control)",
			len(controls), controls)
	}
}

// cdLabel is one current/stale label: its literal ts plus, when the
// query's refs line up with its ids, the symbolic ref (for diagnostics).
type cdLabel struct{ ref, ts string }

func (l cdLabel) String() string {
	if l.ref == "" {
		return l.ts
	}
	return l.ref + " (" + l.ts + ")"
}

func cdLabels(refs, ids []string) []cdLabel {
	out := make([]cdLabel, len(ids))
	for i, id := range ids {
		out[i].ts = id
		if len(refs) == len(ids) {
			out[i].ref = refs[i]
		}
	}
	return out
}

// parseCorpusTs splits a generated Slack ts "<seconds>.<sequence>" into
// integers so chronology never depends on string ordering.
func parseCorpusTs(t *testing.T, qid string, l cdLabel) ([2]int64, bool) {
	t.Helper()
	secStr, seqStr, ok := strings.Cut(l.ts, ".")
	sec, err1 := strconv.ParseInt(secStr, 10, 64)
	seq, err2 := strconv.ParseInt(seqStr, 10, 64)
	if !ok || err1 != nil || err2 != nil {
		t.Errorf("query %s: label %s is not a <seconds>.<sequence> ts", qid, l)
		return [2]int64{}, false
	}
	return [2]int64{sec, seq}, true
}

func tsLess(a, b [2]int64) bool {
	return a[0] < b[0] || (a[0] == b[0] && a[1] < b[1])
}

// TestContentCheckTermsExistInCorpus guards the content_check labels
// against corpus drift: every must_contain term must appear somewhere
// in the ingestable corpus (text, user name, or channel name) — a
// term that exists nowhere would make its grade unearnable.
func TestContentCheckTermsExistInCorpus(t *testing.T) {
	queries, err := LoadQueries(queriesPath)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := corpusfmt.ReadCorpus(corpusPath)
	if err != nil {
		t.Fatal(err)
	}
	var hay []byte
	for _, r := range recs {
		if r.ChannelKind == "im" || r.ChannelKind == "mpim" {
			continue
		}
		hay = append(hay, []byte(r.ChannelName+" "+r.UserName+": "+r.Text+"\n")...)
	}
	blob := strings.ToLower(string(hay))
	for _, q := range queries {
		for _, term := range append(append([]string{}, q.Expected.MustContain...), q.Expected.ShouldContain...) {
			if !strings.Contains(blob, strings.ToLower(term)) {
				t.Errorf("query %s: term %q appears nowhere in the ingestable corpus", q.ID, term)
			}
		}
	}
}
