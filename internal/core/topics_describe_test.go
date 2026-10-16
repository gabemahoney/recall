package core_test

// Content of the shared Topic help texts (SR-14.6, Resolution 38, PRD
// SD-4): the usage operation's description (TopicUsageDescription, both
// the recall_topic_usage tool description and `recall topic usage`'s long
// help), the add operation's description (TopicAddDescription(), likewise),
// the `recall topic` group help (TopicGroupHelp) and the one-line
// summaries. For add, every catalogue text the description quotes is
// matched against the catalogue constants and constructors (a text with a
// number is built by its constructor from sentinels, which are then named
// as the description names them), so a drifted or retyped text fails.
//
// Every check is a stable substring or an order of substrings, never the
// whole prose, so rewording a sentence passes while dropping a required
// item fails the case that names it. Refusal texts are matched through
// the catalogue constants (topics_errors.go, access.go), quoted, so a
// retyped or drifted text fails; result keys come from TopicUsageResult's
// JSON tags; the example owner comes from testkit.
//
// Not here: byte equality between the MCP tool description and the CLI
// long help, pinned once over the real binaries in the surface tests; the
// catalogue's own texts and tiers (topics_errors_test.go).

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

// describeUsageParams is usage's parameters in SR-5.1's documented
// order, by MCP property name.
var describeUsageParams = []string{"owner", "intent"}

// describeUsageRefusals is usage's refusals in tier order, and within a
// tier in the order SR-7.2 checks them, each with its catalogue error.
var describeUsageRefusals = []struct {
	text string
	err  *core.TopicError
}{
	{core.TopicTextDatabaseUnavailable, core.ErrTopicDatabaseUnavailable},
	{core.RefusalAcceptedCallerIdentityRequired, core.ErrTopicCallerIdentityRequired},
	{core.TopicTextAdminCallerRequired, core.ErrTopicAdminCallerRequired},
	{core.TopicTextOwnerRequired, core.ErrTopicOwnerRequired},
	{core.TopicTextOwnerMalformed, core.ErrTopicOwnerMalformed},
}

// describeCase is one named content requirement: check returns nil when
// the text meets it.
type describeCase struct {
	name  string
	check func(text string) error
}

func runDescribeCases(t *testing.T, text string, cases []describeCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.check(text); err != nil {
				t.Errorf("%v\ntext:\n%s", err, text)
			}
		})
	}
}

func describeQuoted(s string) string { return `"` + s + `"` }

// describeContainsFold requires every want, case-insensitively.
func describeContainsFold(text string, wants ...string) error {
	lower := strings.ToLower(text)
	for _, w := range wants {
		if !strings.Contains(lower, strings.ToLower(w)) {
			return fmt.Errorf("missing %q", w)
		}
	}
	return nil
}

// describeContainsExact requires every want byte for byte.
func describeContainsExact(text string, wants ...string) error {
	for _, w := range wants {
		if !strings.Contains(text, w) {
			return fmt.Errorf("missing %q (exact)", w)
		}
	}
	return nil
}

// describeInOrder requires every want, each first occurring after the previous
// one's first occurrence.
func describeInOrder(text string, wants ...string) error {
	prev, prevWant := -1, ""
	for _, w := range wants {
		i := strings.Index(text, w)
		if i < 0 {
			return fmt.Errorf("missing %q (exact)", w)
		}
		if i <= prev {
			return fmt.Errorf("%q comes before %q; want it after", w, prevWant)
		}
		prev, prevWant = i, w
	}
	return nil
}

// describeBareParamIndex is the index of name's first occurrence at or
// after from as a bare MCP property name: a whole word, not a CLI flag
// (`--owner`) and not part of a longer word (`owners`). -1 if none.
func describeBareParamIndex(text, name string, from int) int {
	re := regexp.MustCompile(`(^|[^-\w])(` + regexp.QuoteMeta(name) + `)\b`)
	loc := re.FindStringSubmatchIndex(text[from:])
	if loc == nil {
		return -1
	}
	return from + loc[4]
}

// describeParamSegments splits the parameters part of a description (from
// the word "parameters" to the next blank line) into one segment per
// parameter, from its bare name to the next parameter's. It fails when
// the part is missing or a parameter is absent from it or out of the
// documented order.
func describeParamSegments(text string, params []string) (map[string]string, error) {
	start := strings.Index(strings.ToLower(text), "parameters")
	if start < 0 {
		return nil, fmt.Errorf("no parameters part (missing %q)", "parameters")
	}
	part := text[start:]
	if j := strings.Index(part, "\n\n"); j >= 0 {
		part = part[:j]
	}
	idx := make([]int, len(params))
	from := 0
	for i, p := range params {
		idx[i] = describeBareParamIndex(part, p, from)
		if idx[i] < 0 {
			return nil, fmt.Errorf("parameter %q not named by its MCP name in the parameters part, in documented order %v", p, params)
		}
		from = idx[i] + len(p)
	}
	segs := make(map[string]string, len(params))
	for i, p := range params {
		end := len(part)
		if i+1 < len(params) {
			end = idx[i+1]
		}
		segs[p] = part[idx[i]:end]
	}
	return segs, nil
}

func describeParamSegmentContains(text, param string, wants ...string) error {
	segs, err := describeParamSegments(text, describeUsageParams)
	if err != nil {
		return err
	}
	if err := describeContainsFold(segs[param], wants...); err != nil {
		return fmt.Errorf("parameter %q: %v in %q", param, err, segs[param])
	}
	return nil
}

// describeUsageResultKeys is the usage result's keys in field order, read from
// TopicUsageResult's JSON tags (SR-5.9's order).
func describeUsageResultKeys(t *testing.T) []string {
	t.Helper()
	rt := reflect.TypeOf(core.TopicUsageResult{})
	keys := make([]string, 0, rt.NumField())
	for i := 0; i < rt.NumField(); i++ {
		tag, _, _ := strings.Cut(rt.Field(i).Tag.Get("json"), ",")
		if tag == "" || tag == "-" {
			t.Fatalf("TopicUsageResult.%s has no JSON key", rt.Field(i).Name)
		}
		keys = append(keys, tag)
	}
	if len(keys) == 0 {
		t.Fatal("TopicUsageResult has no fields")
	}
	return keys
}

// describeQuotedTextsAllowed requires every double-quoted string in text to be
// one of allowed: a quoted refusal is a catalogue constant, never a
// retyped or invented text.
func describeQuotedTextsAllowed(text string, allowed []string) error {
	ok := make(map[string]bool, len(allowed))
	for _, a := range allowed {
		ok[a] = true
	}
	var bad []string
	for _, m := range regexp.MustCompile(`"([^"]*)"`).FindAllStringSubmatch(text, -1) {
		if !ok[m[1]] {
			bad = append(bad, m[1])
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("quoted texts %q are neither catalogue texts nor result keys", bad)
	}
	return nil
}

// describeExamplePosterIDPattern matches a poster-ID-shaped token (an instance,
// a colon and a Slack-style native ID) or a bare native ID.
var describeExamplePosterIDPattern = regexp.MustCompile(`\b(?:[a-z][a-z0-9_-]*:)?[UW][0-9A-Z]{8,}\b`)

// describeExamplesArePlaceholder requires every example owner to be the REQ-0
// placeholder poster ID.
func describeExamplesArePlaceholder(text string) error {
	for _, m := range describeExamplePosterIDPattern.FindAllString(text, -1) {
		if m != testkit.ContractPosterID {
			return fmt.Errorf("example owner %q is not the placeholder %q", m, testkit.ContractPosterID)
		}
	}
	return nil
}

// TestTopicsDescribe_UsageDescription pins what SR-14.6 requires of the
// usage operation's description.
func TestTopicsDescribe_UsageDescription(t *testing.T) {
	desc := core.TopicUsageDescription
	keys := describeUsageResultKeys(t)

	for i, r := range describeUsageRefusals {
		if r.err.Text() != r.text {
			t.Fatalf("test table: error %q paired with text %q", r.err.Text(), r.text)
		}
		if i > 0 && r.err.Tier() < describeUsageRefusals[i-1].err.Tier() {
			t.Fatalf("test table: %q (tier %d) listed after %q (tier %d)",
				r.text, r.err.Tier(), describeUsageRefusals[i-1].text, describeUsageRefusals[i-1].err.Tier())
		}
	}
	var refusalsQuoted, allowedQuotes []string
	for _, r := range describeUsageRefusals {
		refusalsQuoted = append(refusalsQuoted, describeQuoted(r.text))
		allowedQuotes = append(allowedQuotes, r.text)
	}
	var keysQuoted []string
	for _, k := range keys {
		keysQuoted = append(keysQuoted, describeQuoted(k))
	}
	allowedQuotes = append(allowedQuotes, keys...)

	runDescribeCases(t, desc, []describeCase{
		{"states what usage does: usage and limits", func(s string) error {
			return describeContainsFold(s, "usage", "limit")
		}},
		{"names parameters by MCP name in documented order", func(s string) error {
			_, err := describeParamSegments(s, describeUsageParams)
			return err
		}},
		{"owner states its default", func(s string) error {
			return describeParamSegmentContains(s, "owner", "default")
		}},
		{"intent states its default", func(s string) error {
			return describeParamSegmentContains(s, "intent", "default")
		}},
		{"intent has no effect on the result", func(s string) error {
			return describeParamSegmentContains(s, "intent", "no effect")
		}},
		{"owner rule: admin only, and required of admin", func(s string) error {
			return describeParamSegmentContains(s, "owner", "admin only", "required")
		}},
		{"owner rule: a non-admin is refused even for an empty owner or its own identity", func(s string) error {
			return describeContainsFold(s, "empty", "own identity")
		}},
		{"result shape lists the usage keys in order", func(s string) error {
			return describeInOrder(s, keysQuoted...)
		}},
		{"refusals quoted verbatim from the catalogue in tier order", func(s string) error {
			return describeInOrder(s, refusalsQuoted...)
		}},
		{"every quoted text is a catalogue text or a result key", func(s string) error {
			return describeQuotedTextsAllowed(s, allowedQuotes)
		}},
		{"Topics are private to their owner", func(s string) error {
			return describeContainsFold(s, "private to their owner")
		}},
		{"Topics are unrelated to topic_summary", func(s string) error {
			return describeContainsFold(s, "unrelated", "topic_summary")
		}},
		{"example owners are the placeholder", describeExamplesArePlaceholder},
	})
}

// describeAddParams is add's parameters in SR-5.1's documented order, by
// MCP property name.
var describeAddParams = []string{"key", "values", "owner", "intent"}

// describeAddQuoted is every catalogue text TopicAddDescription quotes, in
// the order it quotes them (tier order, then SR-7.2's order within a
// tier). A text that carries numbers is the constructor's output over
// sentinel numbers, with each sentinel renamed to the placeholder the
// description uses.
func describeAddQuoted() []string {
	const i, n, limit, size = 1111, 2222, 3333, 4444
	names := strings.NewReplacer("1111", "<i>", "2222", "<n>", "3333", "<limit>", "4444", "<size>")
	return []string{
		core.TopicTextDatabaseUnavailable,
		core.RefusalAcceptedCallerIdentityRequired,
		core.TopicTextAdminCallerRequired,
		core.TopicTextOwnerRequired,
		core.ErrTopicKeyRequired.Text(),
		core.ErrTopicKeyEmpty.Text(),
		core.ErrTopicKeyInvalidUTF8.Text(),
		core.ErrTopicKeyControlOrFormat.Text(),
		core.ErrTopicValuesNoneGiven.Text(),
		names.Replace(core.TopicValueError(i, core.TopicValueEmpty).Text()),
		names.Replace(core.TopicValueError(i, core.TopicValueInvalidUTF8).Text()),
		names.Replace(core.TopicValueError(i, core.TopicValueHasNUL).Text()),
		core.TopicTextOwnerMalformed,
		names.Replace(core.TopicValuesOverCallLimitError(n).Text()),
		names.Replace(core.TopicKeyTooLargeError(n, limit).Text()),
		names.Replace(core.TopicValueTooLargeError(i, n, limit).Text()),
		names.Replace(core.TopicValueBoundError(i, size).Text()),
		names.Replace(core.TopicCapTopicsError(n, limit).Text()),
		names.Replace(core.TopicCapValuesError(n, limit).Text()),
		names.Replace(core.TopicCapStorageError(n, limit).Text()),
	}
}

// TestTopicsDescribe_AddDescription pins what SR-14.6 requires of the add
// operation's description.
func TestTopicsDescribe_AddDescription(t *testing.T) {
	desc := core.TopicAddDescription()
	quoted := describeAddQuoted()

	var quotedWrapped, allowedQuotes []string
	for _, q := range quoted {
		quotedWrapped = append(quotedWrapped, describeQuoted(q))
		allowedQuotes = append(allowedQuotes, q)
	}
	rt := reflect.TypeOf(core.TopicAddResult{})
	var keysQuoted []string
	for f := 0; f < rt.NumField(); f++ {
		tag, _, _ := strings.Cut(rt.Field(f).Tag.Get("json"), ",")
		keysQuoted = append(keysQuoted, describeQuoted(tag))
		allowedQuotes = append(allowedQuotes, tag)
	}
	outcomes := []string{core.TopicOutcomeAdded, core.TopicOutcomeAlreadyPresent, core.TopicOutcomeDuplicateInCall}
	var outcomesQuoted []string
	for _, o := range outcomes {
		outcomesQuoted = append(outcomesQuoted, describeQuoted(o))
		allowedQuotes = append(allowedQuotes, o)
	}

	runDescribeCases(t, desc, []describeCase{
		{"states what add does and that the first add creates the Topic", func(s string) error {
			return describeContainsFold(s, "add values", "creates the Topic", "display key", "exact bytes")
		}},
		{"names parameters by MCP name in documented order", func(s string) error {
			_, err := describeParamSegments(s, describeAddParams)
			return err
		}},
		{"key is required", func(s string) error {
			segs, err := describeParamSegments(s, describeAddParams)
			if err != nil {
				return err
			}
			return describeContainsFold(segs["key"], "required")
		}},
		{"values: at least one, an array of strings on MCP, a file on the CLI", func(s string) error {
			segs, err := describeParamSegments(s, describeAddParams)
			if err != nil {
				return err
			}
			if err := describeContainsFold(segs["values"], "at least one", "array of strings"); err != nil {
				return err
			}
			return describeContainsExact(segs["values"], "--values-file")
		}},
		{"owner rule: admin only, required of admin, no default", func(s string) error {
			segs, err := describeParamSegments(s, describeAddParams)
			if err != nil {
				return err
			}
			return describeContainsFold(segs["owner"], "admin only", "required", "no default")
		}},
		{"intent has no default and no effect on the result", func(s string) error {
			segs, err := describeParamSegments(s, describeAddParams)
			if err != nil {
				return err
			}
			return describeContainsFold(segs["intent"], "no default", "no effect")
		}},
		{"value input: exact bytes, file and standard input, U+0000 separators, dash-dash, 0-based positions", func(s string) error {
			return describeContainsExact(s, "--values-file", "U+0000", "--", "0-based", "trailing")
		}},
		{"result keys in order", func(s string) error {
			return describeInOrder(s, keysQuoted...)
		}},
		{"outcome words in order, from the constants", func(s string) error {
			return describeInOrder(s, outcomesQuoted...)
		}},
		{"output forms: --json is the object, else created and a table", func(s string) error {
			return describeContainsExact(s, "--json", "created: yes", "created: no", "POSITION", "OUTCOME")
		}},
		{"all or nothing", func(s string) error {
			return describeContainsFold(s, "all or nothing", "changes no Topic data")
		}},
		{"refusals quoted verbatim from the catalogue, in tier order", func(s string) error {
			return describeInOrder(s, quotedWrapped...)
		}},
		{"every quoted text is a catalogue text, a result key or an outcome", func(s string) error {
			return describeQuotedTextsAllowed(s, allowedQuotes)
		}},
		{"names the per-call limit and the embedding bound figures", func(s string) error {
			return describeContainsExact(s, "1048576-byte per-call limit", "8000-byte embedding bound")
		}},
		{"a staged add makes other writes wait, reads never", func(s string) error {
			return describeContainsFold(s, "staged", "wait", "reads never wait")
		}},
		{"above 500 distinct values stages; at or below stages on read bounds, otherwise one transaction", func(s string) error {
			return describeInOrder(s,
				"more than 500 distinct values is staged",
				"Adds at or below that size can also be staged",
				"when their checks would exceed a transaction's read bounds",
				"otherwise they use one transaction")
		}},
		{"staged and single-transaction adds return equivalent results", func(s string) error {
			return describeContainsFold(s, "Results are the same either way")
		}},
		{"an add of any size waits behind earlier staged writes without a time limit", func(s string) error {
			return describeContainsFold(s, "An add of any size waits behind the bot's earlier staged writes, with no time limit")
		}},
		{"a write behind several staged calls waits for all of them", func(s string) error {
			return describeContainsFold(s, "a write behind several such calls waits for all of them")
		}},
		{"Topics are private to their owner", func(s string) error {
			return describeContainsFold(s, "private to their owner")
		}},
		{"Topics are unrelated to topic_summary", func(s string) error {
			return describeContainsFold(s, "unrelated", "topic_summary")
		}},
		{"example owners are the placeholder", describeExamplesArePlaceholder},
	})
}

// TestTopicsDescribe_GroupHelp pins what SR-14.6 and the Subtask require
// of the `recall topic` group help.
func TestTopicsDescribe_GroupHelp(t *testing.T) {
	allowedQuotes := []string{
		core.RefusalAcceptedCallerIdentityRequired,
		core.TopicTextAdminCallerRequired,
		core.TopicTextOwnerRequired,
		core.TopicTextOwnerMalformed,
		core.TopicTextDatabaseUnavailable,
	}
	runDescribeCases(t, core.TopicGroupHelp, []describeCase{
		{"states what a Topic is", func(s string) error {
			return describeContainsExact(s, "A Topic is")
		}},
		{"names the owner and its declaration on both surfaces", func(s string) error {
			if err := describeContainsFold(s, "owner"); err != nil {
				return err
			}
			return describeContainsExact(s, "--principal", mcp.PrincipalHeader)
		}},
		{"Topics are private to their owner", func(s string) error {
			return describeContainsFold(s, "private to their owner")
		}},
		{"owner rule: admin names one bot with owner", func(s string) error {
			if err := describeContainsFold(s, "admin"); err != nil {
				return err
			}
			if describeBareParamIndex(s, "owner", 0) < 0 {
				return fmt.Errorf("the MCP parameter %q is not named", "owner")
			}
			return describeContainsExact(s, "--owner")
		}},
		{"owner rule: admin only, refused verbatim even for an empty owner or its own identity", func(s string) error {
			if err := describeContainsFold(s, "admin only", "empty", "own identity"); err != nil {
				return err
			}
			return describeContainsExact(s, describeQuoted(core.TopicTextAdminCallerRequired))
		}},
		{"identity refusal quoted verbatim, open mode included", func(s string) error {
			if err := describeContainsExact(s, describeQuoted(core.RefusalAcceptedCallerIdentityRequired)); err != nil {
				return err
			}
			return describeContainsFold(s, "open mode")
		}},
		{"every quoted text is a catalogue text", func(s string) error {
			return describeQuotedTextsAllowed(s, allowedQuotes)
		}},
		{"Topics are unrelated to topic_summary", func(s string) error {
			return describeContainsFold(s, "unrelated", "topic_summary")
		}},
		{"example owners are the placeholder", describeExamplesArePlaceholder},
		{"value-input guidance: exact text, file and standard input, U+0000, printf, dash-dash, --json", func(s string) error {
			return describeContainsExact(s, "byte for byte", "--values-file", "U+0000", "printf", "after --", "--json")
		}},
	})
}

// TestTopicsDescribe_ShortSummaries pins the one-line summaries: present,
// one line, about Topics.
func TestTopicsDescribe_ShortSummaries(t *testing.T) {
	for _, tc := range []struct {
		name, text string
	}{
		{"group", core.TopicGroupShort},
		{"usage", core.TopicUsageShort},
		{"add", core.TopicAddShort},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strings.TrimSpace(tc.text) == "" {
				t.Fatal("empty summary")
			}
			if strings.ContainsAny(tc.text, "\r\n") {
				t.Errorf("summary %q spans more than one line", tc.text)
			}
			if err := describeContainsFold(tc.text, "topic"); err != nil {
				t.Errorf("summary %q: %v", tc.text, err)
			}
			if err := describeExamplesArePlaceholder(tc.text); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestTopicsDescribe_SearchEmbeddingModesAndRefusals(t *testing.T) {
	runDescribeCases(t, core.TopicSearchDescription(), []describeCase{
		{"semantic default meaning", func(s string) error {
			return describeContainsFold(s, "semantic (the default)", "ranks by meaning", "all of their Topic's keys")
		}},
		{"hybrid any-word fusion", func(s string) error {
			return describeContainsFold(s, "hybrid", "any-word lexical match", "semantic ranking")
		}},
		{"count on every embedding page", func(s string) error {
			return describeContainsFold(s, "Every semantic and hybrid page", "not_yet_searchable", "current Topic model", "0 when none", "absent on lexical pages")
		}},
		{"all unavailable causes", func(s string) error {
			return describeContainsFold(s, "embedder is down", "embed call ends as unavailable", "serve has no embedder", "CLI cannot resolve one", "no current Topic embedding model is recorded")
		}},
		{"terminal whole-input refusal", func(s string) error {
			return describeContainsExact(s, "after every other check", core.TopicTextQueryTooLong, "Query text is never truncated")
		}},
		{"refusal tier order", func(s string) error {
			_, tail, ok := strings.Cut(s, "Refusals, earliest first:")
			if !ok {
				return fmt.Errorf("missing ordered refusal catalogue")
			}
			return describeInOrder(tail, core.TopicTextDatabaseUnavailable, core.RefusalAcceptedCallerIdentityRequired, core.TopicTextAdminCallerRequired, core.TopicTextOwnerRequired, core.TopicTextCursorInvalid, core.TopicTextTextRequired, core.TopicTextKeyEmpty, core.TopicTextOwnerMalformed, core.TopicTextEmbedderUnavailable, core.TopicTextQueryTooLong)
		}},
	})
}
