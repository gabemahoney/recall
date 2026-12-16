package testkit

// Tests: no-literals-outside-testkit meta-lint.
//
// No test file outside `package testkit` may embed a
// corpus channel name, author, external ID, or distinctive text
// fragment as a literal. Written as prose, that rule silently rots
// the moment someone types "corp-..." to save a keystroke. This test
// enforces it mechanically:
//
//   - Walk every _test.go file in the module (module root discovered
//     by scanning up from runtime.Caller for go.mod — no absolute
//     paths).
//   - Skip files under this package's own directory: testkit self-tests
//     are the ONE place corpus literals are permitted.
//   - Build a deny-set from the exported testkit constants
//     (AllItemExternalIDs, AllChannels, AllAuthors) plus distinctive
//     text fragments extracted from the LOADED corpus events
//     themselves — no second hand-maintained list.
//   - Scan each candidate file line-by-line for any deny-set substring
//     and fail with file:line and the offending literal.
//
// Non-corpus content (flag names, arbitrary error substrings) is not
// on the deny-set, so ordinary tests are unaffected.

import (
	"bufio"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit/fakeslack"
	"github.com/gabemahoney/recall/testkit/queryseed"
)

// textFragmentPrefixLen is the number of leading runes taken from
// each corpus item's Text to seed the "distinctive fragment" side of
// the deny-set. Long enough that natural prose is unlikely to collide
// (a false positive would force a test author to rewrite unrelated
// text), short enough that a paraphrase-then-edit of a corpus quote
// still trips the check.
const textFragmentPrefixLen = 40

// TestNoCorpusLiteralsOutsideTestkit is the enforcement point.
// If it fails: replace the offending literal in the named test file
// with the corresponding testkit constant (or route through
// Handle.Item / Handle.Items).
func TestNoCorpusLiteralsOutsideTestkit(t *testing.T) {
	root := moduleRoot(t)
	testkitDir := filepath.Join(root, "testkit")

	deny := buildDenySet(t)
	if len(deny) == 0 {
		t.Fatalf("deny-set empty — nothing to enforce (build bug)")
	}

	var offenses []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Skip well-known noise dirs — .git, node_modules,
			// vendor'd trees — and this package itself.
			name := d.Name()
			if name == ".git" || name == "node_modules" || name == "vendor" {
				return filepath.SkipDir
			}
			if path == testkitDir {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		fileOffenses, err := scanFile(path, deny)
		if err != nil {
			return err
		}
		if len(fileOffenses) > 0 {
			rel, relErr := filepath.Rel(root, path)
			if relErr != nil {
				rel = path
			}
			for _, o := range fileOffenses {
				offenses = append(offenses,
					rel+":"+itoa(o.Line)+": literal "+quoteShort(o.Literal))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	if len(offenses) > 0 {
		sort.Strings(offenses)
		t.Fatalf("violation: %d corpus literal(s) found outside package testkit\n  %s\n"+
			"Fix: replace each literal with a testkit constant (see testkit/constants.go).",
			len(offenses), strings.Join(offenses, "\n  "))
	}
}

// moduleRoot locates the repo root by walking up from the current
// file (found via runtime.Caller) until a go.mod is found. Uses
// runtime.Caller rather than an absolute path so the test works from
// any checkout location and any working directory.
func moduleRoot(t *testing.T) string {
	t.Helper()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatalf("runtime.Caller: could not locate this file")
	}
	dir := filepath.Dir(self)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("walked past filesystem root without finding go.mod (started from %s)", filepath.Dir(self))
		}
		dir = parent
	}
}

// buildDenySet assembles the substrings the linter will search for.
// The deny-set is derived from testkit's own constants + the loaded
// corpus's text — so the moment a corpus row changes, the deny-set
// updates and no hand-maintained list can drift out of sync.
func buildDenySet(t *testing.T) []string {
	t.Helper()
	set := map[string]struct{}{}
	for _, s := range []string{fetchSurfaceStem, fetchSurfaceUnicode} {
		set[s] = struct{}{}
	}
	for _, s := range queryseed.AllDistinctiveLiterals {
		set[s] = struct{}{}
	}

	for _, id := range AllItemExternalIDs {
		set[id] = struct{}{}
	}
	for _, ch := range AllChannels {
		set[ch] = struct{}{}
	}
	for _, a := range AllAuthors {
		set[a] = struct{}{}
	}
	// : annotation-fixture literals used by setup_annotations entries.
	// The AllAnnotationTagLiterals surface is testkit-authored (no
	// counterpart in the corpus) so the "derive from corpus" path can't
	// reach these strings; extend the deny-set explicitly so a test file
	// hand-typing "annot-fixture-*" fails the lint just like a corpus ID.
	for _, s := range AllAnnotationTagLiterals {
		set[s] = struct{}{}
	}
	// the testkit-authored default MCP intent (RunMCP substitutes
	// it on a fresh MCP request lacking an explicit one). Testkit-authored,
	// so the "derive from corpus" path can't reach it; extend the deny-set
	// explicitly so a test file hand-typing the default intent fails the
	// lint just like a corpus literal.
	for _, s := range AllSurfaceIntentLiterals {
		set[s] = struct{}{}
	}
	// connector-contract fixture IDs (connector_contract.go).
	// Testkit-authored placeholders with no corpus counterpart; only the
	// distinctive native IDs are listed, and they cover the composed
	// poster IDs and conversation references by substring.
	for _, s := range AllContractIDLiterals {
		set[s] = struct{}{}
	}
	// Connector-contract message texts, poster names and
	// lookup inputs (connector_contract.go), by their distinctive stem
	// and non-ASCII forms.
	for _, s := range AllContractTextLiterals {
		set[s] = struct{}{}
	}
	// JSONL connector fixture IDs, names and conversation
	// tokens (jsonl_fixtures.go). The distinctive IDs and the
	// message-ID prefix, the shared name stem and the tokens every
	// message text carries; never a generic value such as the instance.
	for _, s := range AllJSONLIDLiterals {
		set[s] = struct{}{}
	}
	for _, s := range AllJSONLTextLiterals {
		set[s] = struct{}{}
	}
	// connectors.yaml fixture planted values
	// (connectors_constants.go): the stem every planted string carries
	// and the planted durations; never a generic instance name.
	for _, s := range AllConnectorsFixtureLiterals {
		set[s] = struct{}{}
	}
	// visibility.yaml and cross-file pair fixture planted
	// values (visibility_config_fixture.go): the stem every planted
	// string carries and the planted durations; never a JSONL ID or a
	// default duration.
	for _, s := range AllVisibilityFixtureLiterals {
		set[s] = struct{}{}
	}
	// topics.yaml fixture planted values
	// (topics_config_fixture.go): the stem every planted name carries and
	// the distinctive planted numbers; never a key name, a default or a
	// 4-digit byte cap.
	for _, s := range AllTopicsConfigFixtureLiterals {
		set[s] = struct{}{}
	}
	// the Topic key fixture (topics_fixture.go): the
	// placeholder key, accented and sharp-s spellings; never a lone or
	// invisible character, a rule text or a parameter label.
	for _, s := range AllTopicFixtureLiterals {
		set[s] = struct{}{}
	}
	// the admin-only populations (jsonl_admin_only.go): the
	// never-snapshotted conversation's ID and each population's token.
	for _, s := range AllAdminOnlyLiterals {
		set[s] = struct{}{}
	}
	// the caller roster's unknown poster (caller_roster.go).
	for _, s := range AllCallerRosterLiterals {
		set[s] = struct{}{}
	}
	// the visibility matrix harness (visibility_matrix_harness.go):
	// the prefix of the admin declaration's run-time-named variable.
	for _, s := range AllVisibilityMatrixLiterals {
		set[s] = struct{}{}
	}
	// the connector-deployment status fixture
	// (status_fixture.go): its empty conversation's ID. Its name carries
	// the JSONL name stem, already listed.
	for _, s := range AllStatusFixtureLiterals {
		set[s] = struct{}{}
	}
	// poster-paging fixture IDs, names and conversation tokens
	// (poster_paging_fixture.go). The distinctive native IDs, the
	// message-ID and bulk-ID prefixes, the shared name stem and the
	// tokens; never a generic value such as an instance name.
	for _, s := range AllPosterPagingIDLiterals {
		set[s] = struct{}{}
	}
	for _, s := range AllPosterPagingTextLiterals {
		set[s] = struct{}{}
	}
	// the seeded poster performance dataset
	// (poster_perf_dataset.go). Its native-ID prefix covers every
	// generated poster ID by substring; its names are generic words.
	for _, s := range AllPosterPerfIDLiterals {
		set[s] = struct{}{}
	}
	// the name-lookup fixture (name_lookup_fixture.go). Every
	// poster name, variants included, and the distinctive IDs: the
	// native-ID prefix in both cases, the conversation and the
	// message-ID prefix. Query fragments are constants but not listed.
	for _, s := range AllNameLookupNameLiterals {
		set[s] = struct{}{}
	}
	for _, s := range AllNameLookupIDLiterals {
		set[s] = struct{}{}
	}
	// the name-eval family (name_eval_constants.go). The project
	// example target names the name-lookup list lacks, and the committed
	// set's native-ID prefix in both cases, which covers every poster
	// ID by substring. Query fragments are constants but not listed.
	for _, s := range AllNameEvalNameLiterals {
		set[s] = struct{}{}
	}
	for _, s := range AllNameEvalIDLiterals {
		set[s] = struct{}{}
	}
	// the poster-filter fixture (poster_filter_fixture.go). The
	// poster, conversation and message ID prefixes, which cover every ID
	// by substring, the name stem in each case the fixture uses, and the
	// conversation and shared tokens every message text carries.
	for _, s := range AllPosterFilterIDLiterals {
		set[s] = struct{}{}
	}
	for _, s := range AllPosterFilterTextLiterals {
		set[s] = struct{}{}
	}
	// the membership seed (membership_seed.go). Its native IDs,
	// bulk prefixes and name stem; never a generic instance name.
	for _, s := range AllMembershipSeedLiterals {
		set[s] = struct{}{}
	}
	// the fake Slack Web API's fixture (testkit/fakeslack
	// constants.go). Its placeholder IDs, and the stem every user, bot,
	// conversation and team name and every message text carries, in
	// both cases; never the instance or a protocol constant.
	for _, s := range fakeslack.AllIDLiterals {
		set[s] = struct{}{}
	}
	for _, s := range fakeslack.AllTextLiterals {
		set[s] = struct{}{}
	}
	for _, s := range []string{SlackCutoverSteadyCursor, SlackCutoverWalkCursor, SlackCutoverHWM, SlackCutoverWalkHWM} {
		set[s] = struct{}{}
	}
	// the argument texts typed after an unknown name
	// (unknown_name_fixture.go); never the short mistyped group name.
	for _, s := range AllUnknownNameArgLiterals {
		set[s] = struct{}{}
	}

	// Text fragments are pulled from a LOADED corpus (not a
	// separately-authored list). Load fatals via t on parse errors,
	// so a broken corpus surfaces here instead of as a weird
	// deny-set gap. Load registers cleanup with t so the store is
	// closed when this test returns.
	h := Load(t)
	for _, it := range h.Items {
		frag := firstRunes(it.Text, textFragmentPrefixLen)
		frag = strings.TrimSpace(frag)
		if frag == "" {
			continue
		}
		set[frag] = struct{}{}
	}

	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	// Longest-first so a scan that reports the first match reports
	// the most specific offending literal — a lint hit on a full
	// external ID is more useful than a hit on a single-word author.
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

// firstRunes returns the first n runes of s (or all of s if shorter).
// Rune-aware so a multi-byte character at the boundary can't produce
// an invalid UTF-8 fragment.
func firstRunes(s string, n int) string {
	if n <= 0 {
		return ""
	}
	i := 0
	for pos := range s {
		if i == n {
			return s[:pos]
		}
		i++
	}
	return s
}

// offense pins a lint hit to file:line:literal so the failure message
// can point the reader at the exact source position.
type offense struct {
	Line    int
	Literal string
}

// scanFile reads path and returns every line where any deny-set
// substring appears. Line-based (not go/parser AST) because the rule
// is "no corpus text anywhere in the source" — a corpus ID sitting in
// a comment is still rot and should trip. The substring
// check is case-sensitive because all deny-set entries are lowercase
// slack-style handles and IDs.
func scanFile(path string, deny []string) ([]offense, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var hits []offense
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := sc.Text()
		for _, needle := range deny {
			if strings.Contains(line, needle) {
				hits = append(hits, offense{Line: lineNo, Literal: needle})
				// First hit per line is enough; keep scanning
				// other lines but not other needles on THIS
				// line so the failure output stays compact.
				break
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}

// itoa is a stdlib-free int→string so scanFile stays dependency-free
// on the hot path; strconv is fine, this is just fewer imports.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// quoteShort truncates a literal for the failure message so a
// full-text fragment doesn't blow up the terminal output.
func quoteShort(s string) string {
	const max = 60
	if len(s) <= max {
		return `"` + s + `"`
	}
	return `"` + s[:max] + `..."`
}
