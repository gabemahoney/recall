package harness

import (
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
// item_set query's item_ids must (a) exist in the corpus as ingestable
// (non-DM) messages and (b) match its symbolic item_refs exactly via
// corpus/index.json. When the corpus is regenerated and ts values
// shift, this test prints the corrected ids.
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
		if q.Expected.Kind != "item_set" {
			continue
		}
		if len(q.Expected.ItemRefs) != len(q.Expected.ItemIDs) {
			t.Errorf("query %s: %d item_refs vs %d item_ids", q.ID, len(q.Expected.ItemRefs), len(q.Expected.ItemIDs))
			continue
		}
		for i, ref := range q.Expected.ItemRefs {
			ts, ok := idx[ref]
			if !ok {
				t.Errorf("query %s: ref %q not in index.json", q.ID, ref)
				continue
			}
			if ts != q.Expected.ItemIDs[i] {
				t.Errorf("query %s: ref %s resolves to %s but item_ids[%d] = %s (stale label)",
					q.ID, ref, ts, i, q.Expected.ItemIDs[i])
			}
			rec, ok := byTs[ts]
			if !ok {
				t.Errorf("query %s: labeled ts %s not in corpus", q.ID, ts)
				continue
			}
			if rec.ChannelKind == "im" || rec.ChannelKind == "mpim" {
				t.Errorf("query %s: labeled ts %s is a DM message — DMs are never ingested", q.ID, ts)
			}
		}
	}
}

// TestQuerySetCoverage pins the brief's category floor: the required
// categories are represented and the total is in 15..25.
func TestQuerySetCoverage(t *testing.T) {
	queries, err := LoadQueries(queriesPath)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(queries); n < 15 || n > 25 {
		t.Fatalf("query count = %d, want 15..25", n)
	}
	byCat := map[string]int{}
	kinds := map[string]int{}
	for _, q := range queries {
		byCat[q.Category]++
		kinds[q.Expected.Kind]++
	}
	for _, cat := range []string{
		"find-conversation", "describe-author", "filter-by-author-and-topic",
		"recency", "cross-channel-topic", "exact-token",
	} {
		if byCat[cat] == 0 {
			t.Errorf("no queries in required category %q", cat)
		}
	}
	if kinds["item_set"] == 0 || kinds["content_check"] == 0 {
		t.Fatalf("both expectation kinds required, got %v", kinds)
	}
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
