package names_test

// Integrity of the committed name-eval labeled set: the data
// in this directory, loaded through LoadCommitted.
//
// Scope:
//   - the committed set loads, and its summary lists all four
//     categories in the fixed order; counts and shortfall are logged
//     (go test -v -run TestIntegrity is the evidence paste);
//   - the cap selection rule records its uncapped yield, and the cap
//     keeps one corpus-sourced query per target up to its limit;
//   - exactly three queries are marked as project examples, each the example's
//     query labeled with a poster of the example's given name, in the example's
//     category;
//   - the sound-alike distractor poster exists and no query labels it;
//   - no query equals, after the matcher's normalization
//     (namenorm.Lookup), a name or name token of a poster other than its
//     label;
//   - poster names carry nothing ID- or handle-shaped, and poster IDs
//     are placeholders.
//
// Expected entries are resolved from the loaded set by name or query
// text, through testkit constants; poster IDs are never pinned.
//
// Deliberately NOT covered: the loader's rejection classes and its
// count and shortfall arithmetic (the loader tests, on synthetic
// sets), and whether the targets are met: a recorded shortfall is
// legitimate.

import (
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/gabemahoney/recall/internal/namenorm"
	"github.com/gabemahoney/recall/test/eval/names"
	"github.com/gabemahoney/recall/testkit"
)

// integrityLoad loads the committed set, failing t on any violation.
func integrityLoad(t *testing.T) *names.Set {
	t.Helper()
	set, err := names.LoadCommitted()
	if err != nil {
		t.Fatalf("LoadCommitted: %v", err)
	}
	return set
}

// integrityQueryByText resolves the one query whose text is text,
// failing t on zero or several.
func integrityQueryByText(t *testing.T, set *names.Set, text string) names.Query {
	t.Helper()
	var found []names.Query
	for _, q := range set.Queries {
		if q.Text == text {
			found = append(found, q)
		}
	}
	if len(found) != 1 {
		t.Fatalf("query text %q: %d queries, want exactly 1", text, len(found))
	}
	return found[0]
}

// integrityHasNamePart reports whether some name of p has a part equal
// to part.
func integrityHasNamePart(p names.Poster, part string) bool {
	for _, n := range p.Names {
		for _, np := range n.Parts {
			if np.Text == part {
				return true
			}
		}
	}
	return false
}

// integrityPosterByNamePart resolves the one poster with a name part
// equal to part, failing t on zero or several.
func integrityPosterByNamePart(t *testing.T, set *names.Set, part string) names.Poster {
	t.Helper()
	var found []names.Poster
	for _, p := range set.Posters {
		if integrityHasNamePart(p, part) {
			found = append(found, p)
		}
	}
	if len(found) != 1 {
		t.Fatalf("name part %q: %d posters, want exactly 1", part, len(found))
	}
	return found[0]
}

// TestIntegritySummary loads the committed set and logs its counts and
// shortfall. It asserts that every category appears in the summary
// exactly once, in the fixed order, and never that a target is met.
func TestIntegritySummary(t *testing.T) {
	set := integrityLoad(t)
	sum := set.Summary()

	got := make([]names.Category, len(sum.Categories))
	for i, c := range sum.Categories {
		got[i] = c.Category
	}
	if !slices.Equal(got, names.Categories()) {
		t.Errorf("summary categories = %v, want %v", got, names.Categories())
	}

	t.Logf("posters: %d (distractors: %d), queries: %d, project examples: %d",
		len(set.Posters), len(set.Distractors()), len(set.Queries), integrityProjectExampleCount(set))
	t.Logf("counts and shortfall:\n%s", sum.String())
	t.Logf("shortfall recorded: %t", sum.HasShortfall())
}

// integrityCapTargets is the per-category target limit the committed
// "cap" selection rule states in prose.
const integrityCapTargets = 30

// TestIntegrityCapRule pins the committed cap rule's recorded pre-cap
// yield: the rule records uncapped rows (logged as evidence), and each
// category keeps one corpus-sourced query from each of the first
// integrityCapTargets targets with an entry, so the cap drops nothing
// below it. project examples are on top of the cap and not counted.
func TestIntegrityCapRule(t *testing.T) {
	set := integrityLoad(t)
	var rows []names.UncappedRow
	for _, r := range set.Provenance.SelectionRules {
		if r.ID == "cap" {
			rows = r.Uncapped
		}
	}
	if len(rows) == 0 {
		t.Fatalf(`selection rule "cap" records no uncapped rows`)
	}
	for _, row := range rows {
		corpus := 0
		for _, q := range set.QueriesIn(row.Category) {
			if !set.IsProjectExample(q) {
				corpus++
			}
		}
		want := min(row.TargetsWithEntry, integrityCapTargets)
		t.Logf("%s: eligible entries %d, targets with an entry %d, kept %d",
			row.Category, row.EligibleEntries, row.TargetsWithEntry, corpus)
		if corpus != want {
			t.Errorf("%s: %d corpus-sourced queries, want %d (one per target with an entry, capped at %d)",
				row.Category, corpus, want, integrityCapTargets)
		}
	}
}

func integrityProjectExampleCount(set *names.Set) int {
	n := 0
	for _, q := range set.Queries {
		if set.IsProjectExample(q) {
			n++
		}
	}
	return n
}

// TestIntegrityProjectExamples pins the three project-authored examples: exactly
// three queries are marked, they are the example's queries, and each is
// labeled with a poster carrying the example's given name, in the example's
// category. Removing or unmarking an example fails it.
func TestIntegrityProjectExamples(t *testing.T) {
	set := integrityLoad(t)

	cases := []struct {
		query, target string
		category      names.Category
	}{
		{testkit.NameEvalExampleSoundAlikeQuery, testkit.NameEvalExampleSoundAlikeTargetName, names.SoundAlike},
		{testkit.NameEvalExampleNicknameQuery, testkit.NameEvalExampleNicknameTargetName, names.Nickname},
		{testkit.NameEvalExampleShortFormQuery, testkit.NameEvalExampleShortFormTargetName, names.Nickname},
	}

	var marked []string
	for _, q := range set.Queries {
		if set.IsProjectExample(q) {
			marked = append(marked, q.Text)
		}
	}
	want := make([]string, len(cases))
	for i, c := range cases {
		want[i] = c.query
	}
	slices.Sort(marked)
	slices.Sort(want)
	if !slices.Equal(marked, want) {
		t.Errorf("queries marked as project examples = %q, want exactly %q", marked, want)
	}

	for _, c := range cases {
		t.Run(c.query, func(t *testing.T) {
			q := integrityQueryByText(t, set, c.query)
			if !set.IsProjectExample(q) {
				t.Errorf("query %s (%q): not marked as a project example (source %q)", q.ID, q.Text, q.Source)
			}
			if q.Category != c.category {
				t.Errorf("query %s (%q): category %q, want %q", q.ID, q.Text, q.Category, c.category)
			}
			p, ok := set.Poster(q.Label())
			if !ok {
				t.Fatalf("query %s (%q): label %q names no poster", q.ID, q.Text, q.Label())
			}
			if !integrityHasNamePart(p, c.target) {
				t.Errorf("query %s (%q): label poster %s has names %q, want one with the name part %q",
					q.ID, q.Text, p.ID, integrityNameTexts(p), c.target)
			}
		})
	}
}

func integrityNameTexts(p names.Poster) []string {
	out := make([]string, len(p.Names))
	for i, n := range p.Names {
		out[i] = n.Text()
	}
	return out
}

// TestIntegrityDistractorPoster pins the sound-alike distractor: exactly
// one poster carries its given name, and no query labels it.
func TestIntegrityDistractorPoster(t *testing.T) {
	set := integrityLoad(t)
	p := integrityPosterByNamePart(t, set, testkit.NameEvalDistractorName)
	if !slices.Contains(set.Distractors(), p.ID) {
		var by []string
		for _, q := range set.Queries {
			if q.Label() == p.ID {
				by = append(by, q.ID)
			}
		}
		t.Errorf("poster %s (%q) is labeled by queries %v, want a distractor no query labels",
			p.ID, integrityNameTexts(p), by)
	}
}

// TestIntegrityLabelsUnambiguous checks every query against every
// poster other than its label: the query's lookup form (namenorm.Lookup,
// the normalization namematch.Rank uses) equals none of that poster's
// names' lookup forms, nor any of their tokens. Every violation is
// reported.
func TestIntegrityLabelsUnambiguous(t *testing.T) {
	set := integrityLoad(t)
	for _, q := range set.Queries {
		form := namenorm.Lookup(q.Text)
		if form == "" {
			t.Errorf("query %s (%q): empty after normalization", q.ID, q.Text)
			continue
		}
		for _, p := range set.Posters {
			if p.ID == q.Label() {
				continue
			}
			for _, n := range p.Names {
				whole := namenorm.Lookup(n.Text())
				if whole == form || slices.Contains(strings.Fields(whole), form) {
					t.Errorf("query %s (%q, label %s): equals name %q of poster %s after normalization",
						q.ID, q.Text, q.Label(), n.Text(), p.ID)
				}
			}
		}
	}
}

// TestIntegrityPosterNamesAndIDs checks that no poster name part holds
// an '@' or a digit (nothing ID- or handle-shaped), and that every
// poster ID is a placeholder: the instance, a colon, the set's native-ID
// prefix and digits.
func TestIntegrityPosterNamesAndIDs(t *testing.T) {
	set := integrityLoad(t)
	idPrefix := names.Instance + ":" + testkit.NameEvalNativePrefix
	for _, p := range set.Posters {
		num, ok := strings.CutPrefix(p.ID, idPrefix)
		if !ok || num == "" || strings.IndexFunc(num, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
			t.Errorf("poster %s: ID is not the placeholder prefix followed by digits", p.ID)
		}
		for _, n := range p.Names {
			for _, np := range n.Parts {
				if strings.ContainsRune(np.Text, '@') || strings.IndexFunc(np.Text, unicode.IsDigit) >= 0 {
					t.Errorf("poster %s: name part %q holds an '@' or a digit", p.ID, np.Text)
				}
			}
		}
	}
}
