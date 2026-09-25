package harness

// Storyline isolation: static proof that the #zine decisions-and-
// reversals storyline (b.55k, Epic t1.55k.ck, isolation rules 1-3 and
// the placement rules) cannot move any legacy vector or legacy lexical
// candidate.
//
// Scope:
//   - Concept axes: the 20 pre-existing concept names (the only
//     hard-coded data here) occupy the first 20 axis positions of the
//     full concepts.json table, and every added concept sorts after them.
//   - Embedding identity: every non-#zine ingestable message and every
//     distinct recorded legacy plan text embeds bit-identically (float32
//     bits) under the full table and under a table restricted to the 20
//     pre-existing concepts.
//   - Vocabulary: no #zine token is a pre-existing concept keyword; no
//     added keyword occurs in a legacy ingestable message or a recorded
//     legacy plan text; no #zine message contains a legacy content_check
//     term or a token of a recorded legacy plan text.
//   - Placement: #zine is the last manifest channel, only grace/frank
//     post there, 50..90 ingestable messages with at least one threaded
//     reply, all dated 2026-08-04..2026-09-10.
//
// Everything except the 20 legacy concept names is read at runtime: the
// manifest (#zine found by manifest key), corpus.jsonl, index.json,
// concepts.json, queries.yaml (legacy = any kind other than
// current_decision) and the tracked b.h7s-groom-run{1,2,3}.json reports
// (plan text = the positional query of each raw_invocation, parsed with
// ParseInvocation).
//
// Deliberately NOT covered: retrieval-level non-perturbation (BM25
// corpus statistics, hybrid tail filling, chunking) — that needs
// BuildState and lives in the fixed-plan legacy non-perturbation test.
// These checks are static and run on every untagged `go test`,
// including -short.

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/gabemahoney/recall/internal/embed/fake"
	slackmap "github.com/gabemahoney/recall/internal/ingest/slack"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

const (
	storylineManifestPath = "../corpus/manifest.yaml"
	storylineConceptsPath = "../concepts/concepts.json"
	storylineChannelKey   = "zine"
)

// storylineLegacyConcepts are the 20 concept names that existed before
// b.55k, in sorted (axis) order. The only hard-coded data in this file.
var storylineLegacyConcepts = []string{
	"baking", "bands", "deploy", "devtools", "dog-training",
	"dogs", "eating-out", "errors", "gigs", "grilling",
	"horror", "logistics", "movies", "music", "pizza",
	"pork", "recall-word", "scifi", "typescript", "vinyl",
}

// storylinePlanReports are the tracked reports whose recorded plans
// define "legacy plan text" (Epic t1.55k.ck, hatching correction 4).
var storylinePlanReports = []string{
	"b.h7s-groom-run1.json",
	"b.h7s-groom-run2.json",
	"b.h7s-groom-run3.json",
}

// Placement rules from the Epic's storyline design.
var (
	storylineAuthors     = []string{"grace", "frank"}
	storylineWindowStart = time.Date(2026, 8, 4, 0, 0, 0, 0, time.UTC)
	storylineWindowEnd   = time.Date(2026, 9, 11, 0, 0, 0, 0, time.UTC) // exclusive: through 2026-09-10
)

const (
	storylineMinMessages = 50
	storylineMaxMessages = 90
)

// storylineTokens mirrors internal/embed/fake/fake.go `tokenize` (the
// source of truth; unexported there): lowercase, split on any rune that
// is neither a letter nor a digit. Named differently from capture.go's
// shell `tokenize`.
func storylineTokens(s string) map[string]struct{} {
	set := map[string]struct{}{}
	current := make([]rune, 0, 16)
	flush := func() {
		if len(current) > 0 {
			set[string(current)] = struct{}{}
			current = current[:0]
		}
	}
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			current = append(current, r)
			continue
		}
		flush()
	}
	flush()
	return set
}

// storylineKeywordHit mirrors fake.go `anyKeywordPresent` for ONE
// keyword: a single-word keyword must be a token; a multi-word keyword
// fires when all of its whitespace-split parts are tokens. Keywords are
// normalized the way NewConceptTable does (trim + lowercase).
func storylineKeywordHit(keyword string, tokens map[string]struct{}) bool {
	kw := strings.ToLower(strings.TrimSpace(keyword))
	if strings.ContainsAny(kw, " \t") {
		for _, p := range strings.Fields(kw) {
			if _, ok := tokens[p]; !ok {
				return false
			}
		}
		return true
	}
	_, ok := tokens[kw]
	return ok
}

// storylineMessage is one ingestable corpus message.
type storylineMessage struct {
	Rec corpusfmt.Record
	Ref string // index.json key (channel/conv#i), or the ts if unindexed
}

// label names a message in failure output: ref, ts and text.
func (m storylineMessage) label() string {
	return m.Ref + " (ts " + m.Rec.Ts + ") " + strconv.Quote(m.Rec.Text)
}

// storylinePlan is one distinct recorded legacy plan text.
type storylinePlan struct {
	Text   string
	Origin string // first report/query_id it was recorded under
}

// storylineFixture is everything the isolation checks read at runtime.
type storylineFixture struct {
	Manifest      *corpusfmt.Manifest
	Zine          corpusfmt.Channel
	ZineRecords   []corpusfmt.Record // every corpus record in #zine (ingestable or not)
	ZineMsgs      []storylineMessage // ingestable #zine messages
	LegacyMsgs    []storylineMessage // ingestable non-#zine messages
	Concepts      map[string][]string
	NewConcepts   []string // sorted concept names not in storylineLegacyConcepts
	ContentTerms  []string // legacy content_check must/should terms
	ContentOrigin map[string]string
	Plans         []storylinePlan // distinct non-empty recorded legacy plan texts
	PlanRows      int             // recorded rows read across the reports
}

func loadStorylineFixture(t *testing.T) *storylineFixture {
	t.Helper()
	f := &storylineFixture{ContentOrigin: map[string]string{}}

	m, err := corpusfmt.LoadManifest(storylineManifestPath)
	if err != nil {
		t.Fatal(err)
	}
	f.Manifest = m
	zine, ok := m.ChannelByKey(storylineChannelKey)
	if !ok {
		t.Fatalf("manifest has no channel with key %q", storylineChannelKey)
	}
	f.Zine = zine

	idx, err := corpusfmt.ReadIndex(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	refByTs := make(map[string]string, len(idx))
	for ref, ts := range idx {
		refByTs[ts] = ref
	}

	recs, err := corpusfmt.ReadCorpus(corpusPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if r.ChannelID == zine.ID {
			f.ZineRecords = append(f.ZineRecords, r)
		}
		// Ingestability exactly as BuildState decides it.
		ch := slackmap.Channel{ID: r.ChannelID, Name: r.ChannelName, Kind: slackmap.ChannelKind(r.ChannelKind)}
		msg := slackmap.Message{
			Type: "message", Subtype: r.Subtype, User: r.UserID, BotID: r.BotID,
			Username: r.UserName, Text: r.Text, Ts: r.Ts, Permalink: r.Permalink,
		}
		_, ingestable, err := slackmap.MapNewMessage(ch, msg)
		if err != nil {
			t.Fatalf("map record %s: %v", r.Ts, err)
		}
		if !ingestable {
			continue
		}
		ref := refByTs[r.Ts]
		if ref == "" {
			ref = r.Ts
		}
		sm := storylineMessage{Rec: r, Ref: ref}
		if r.ChannelID == zine.ID {
			f.ZineMsgs = append(f.ZineMsgs, sm)
		} else {
			f.LegacyMsgs = append(f.LegacyMsgs, sm)
		}
	}
	if len(f.LegacyMsgs) == 0 {
		t.Fatal("no legacy ingestable messages in corpus")
	}

	raw, err := os.ReadFile(storylineConceptsPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &f.Concepts); err != nil {
		t.Fatalf("decode %s: %v", storylineConceptsPath, err)
	}
	legacy := map[string]bool{}
	for _, c := range storylineLegacyConcepts {
		legacy[c] = true
	}
	for c := range f.Concepts {
		if !legacy[c] {
			f.NewConcepts = append(f.NewConcepts, c)
		}
	}
	sort.Strings(f.NewConcepts)

	queries, err := LoadQueries(queriesPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range queries {
		if q.Expected.Kind == "current_decision" {
			continue
		}
		for _, term := range append(append([]string{}, q.Expected.MustContain...), q.Expected.ShouldContain...) {
			if _, seen := f.ContentOrigin[term]; seen {
				continue
			}
			f.ContentOrigin[term] = q.ID
			f.ContentTerms = append(f.ContentTerms, term)
		}
	}
	if len(f.ContentTerms) == 0 {
		t.Fatal("no legacy content_check terms found in queries.yaml")
	}

	seenPlan := map[string]bool{}
	for _, name := range storylinePlanReports {
		rep := decodeGoldenReport(t, goldenResultsDir+"/"+name)
		for _, row := range rep.Results {
			f.PlanRows++
			origin := name + "/" + row.QueryID
			res := ParseInvocation(row.RawInvocation)
			if res.Class != CaptureOK {
				t.Fatalf("%s: raw_invocation %q does not parse: %s", origin, row.RawInvocation, res.Err)
			}
			if res.Plan.Text != row.Plan.Text {
				t.Fatalf("%s: parsed plan text %q != recorded plan.text %q", origin, res.Plan.Text, row.Plan.Text)
			}
			if res.Plan.Text == "" || seenPlan[res.Plan.Text] {
				continue
			}
			seenPlan[res.Plan.Text] = true
			f.Plans = append(f.Plans, storylinePlan{Text: res.Plan.Text, Origin: origin})
		}
	}
	if len(f.Plans) == 0 {
		t.Fatal("no recorded legacy plan texts found")
	}
	return f
}

// TestStorylineIsolationConceptAxisOrder: the 20 pre-existing concepts
// keep axes 0..19 and every added concept sorts after all of them, so
// generateBasis draws the legacy axes first and unchanged.
func TestStorylineIsolationConceptAxisOrder(t *testing.T) {
	f := loadStorylineFixture(t)

	for _, c := range storylineLegacyConcepts {
		if _, ok := f.Concepts[c]; !ok {
			t.Errorf("pre-existing concept %q missing from %s", c, storylineConceptsPath)
		}
	}
	if !sort.StringsAreSorted(storylineLegacyConcepts) {
		t.Fatal("storylineLegacyConcepts must be listed in sorted order")
	}
	if len(f.NewConcepts) == 0 {
		t.Fatal("no concepts beyond the 20 pre-existing ones; the #zine concepts are missing")
	}

	tbl, err := fake.NewConceptTable(f.Concepts)
	if err != nil {
		t.Fatal(err)
	}
	axes := tbl.Concepts()
	for i, want := range storylineLegacyConcepts {
		if i >= len(axes) || axes[i] != want {
			got := "<none>"
			if i < len(axes) {
				got = axes[i]
			}
			t.Errorf("axis %d = %q, want pre-existing concept %q", i, got, want)
		}
	}
	last := storylineLegacyConcepts[len(storylineLegacyConcepts)-1]
	for _, c := range f.NewConcepts {
		if c <= last {
			t.Errorf("new concept %q does not sort after every pre-existing concept (last is %q)", c, last)
		}
	}
	t.Logf("checked %d axes: %d pre-existing, %d new %v", len(axes), len(storylineLegacyConcepts), len(f.NewConcepts), f.NewConcepts)
}

// TestStorylineIsolationLegacyEmbeddingsBitIdentical: every legacy
// ingestable message and every recorded legacy plan text embeds to the
// same float32 bits with and without the added concepts.
func TestStorylineIsolationLegacyEmbeddingsBitIdentical(t *testing.T) {
	f := loadStorylineFixture(t)
	ctx := context.Background()

	restricted := map[string][]string{}
	for _, c := range storylineLegacyConcepts {
		kws, ok := f.Concepts[c]
		if !ok {
			t.Fatalf("pre-existing concept %q missing from %s", c, storylineConceptsPath)
		}
		restricted[c] = kws
	}
	fullTbl, err := fake.NewConceptTable(f.Concepts)
	if err != nil {
		t.Fatal(err)
	}
	legacyTbl, err := fake.NewConceptTable(restricted)
	if err != nil {
		t.Fatal(err)
	}
	if len(fullTbl.Concepts()) <= len(legacyTbl.Concepts()) {
		t.Fatalf("full table has %d concepts, restricted has %d: nothing added to compare against",
			len(fullTbl.Concepts()), len(legacyTbl.Concepts()))
	}
	fullEmb, err := fake.New(fullTbl)
	if err != nil {
		t.Fatal(err)
	}
	legacyEmb, err := fake.New(legacyTbl)
	if err != nil {
		t.Fatal(err)
	}

	// firstDiff returns the first dimension whose float32 bits differ,
	// or -1 when the vectors are bit-identical.
	firstDiff := func(text string) (int, error) {
		a, err := fullEmb.EmbedOne(ctx, text)
		if err != nil {
			return 0, err
		}
		b, err := legacyEmb.EmbedOne(ctx, text)
		if err != nil {
			return 0, err
		}
		if len(a) != len(b) {
			return 0, nil
		}
		for i := range a {
			if math.Float32bits(a[i]) != math.Float32bits(b[i]) {
				return i, nil
			}
		}
		return -1, nil
	}

	for _, m := range f.LegacyMsgs {
		d, err := firstDiff(m.Rec.Text)
		if err != nil {
			t.Fatalf("embed %s: %v", m.label(), err)
		}
		if d >= 0 {
			t.Errorf("legacy message %s: vector changed under the full concept table (first differing dim %d)", m.label(), d)
		}
	}
	for _, p := range f.Plans {
		d, err := firstDiff(p.Text)
		if err != nil {
			t.Fatalf("embed plan %q: %v", p.Text, err)
		}
		if d >= 0 {
			t.Errorf("legacy plan text %q (%s): vector changed under the full concept table (first differing dim %d)", p.Text, p.Origin, d)
		}
	}
	t.Logf("bit-identical check: %d legacy ingestable messages, %d distinct legacy plan texts (from %d recorded rows); %d vs %d concepts",
		len(f.LegacyMsgs), len(f.Plans), f.PlanRows, len(fullTbl.Concepts()), len(legacyTbl.Concepts()))
}

// TestStorylineIsolationZineAvoidsLegacyConceptKeywords: no #zine
// message fires a pre-existing concept axis.
func TestStorylineIsolationZineAvoidsLegacyConceptKeywords(t *testing.T) {
	f := loadStorylineFixture(t)
	if len(f.ZineMsgs) == 0 {
		t.Fatal("no ingestable #zine messages")
	}
	checked := 0
	for _, m := range f.ZineMsgs {
		toks := storylineTokens(m.Rec.Text)
		for _, c := range storylineLegacyConcepts {
			for _, kw := range f.Concepts[c] {
				checked++
				if storylineKeywordHit(kw, toks) {
					t.Errorf("#zine message %s contains keyword %q of pre-existing concept %q", m.label(), kw, c)
				}
			}
		}
	}
	t.Logf("checked %d #zine messages against pre-existing concept keywords (%d message x keyword pairs)", len(f.ZineMsgs), checked)
}

// TestStorylineIsolationNewKeywordsAbsentFromLegacy: no added concept
// keyword occurs in any legacy ingestable message or recorded legacy
// plan text.
func TestStorylineIsolationNewKeywordsAbsentFromLegacy(t *testing.T) {
	f := loadStorylineFixture(t)
	type kwc struct{ kw, concept string }
	var newKWs []kwc
	for _, c := range f.NewConcepts {
		for _, kw := range f.Concepts[c] {
			newKWs = append(newKWs, kwc{kw, c})
		}
	}
	if len(newKWs) == 0 {
		t.Fatal("added concepts carry no keywords")
	}
	for _, m := range f.LegacyMsgs {
		toks := storylineTokens(m.Rec.Text)
		for _, k := range newKWs {
			if storylineKeywordHit(k.kw, toks) {
				t.Errorf("new keyword %q (concept %q) occurs in legacy message %s", k.kw, k.concept, m.label())
			}
		}
	}
	for _, p := range f.Plans {
		toks := storylineTokens(p.Text)
		for _, k := range newKWs {
			if storylineKeywordHit(k.kw, toks) {
				t.Errorf("new keyword %q (concept %q) occurs in legacy plan text %q (%s)", k.kw, k.concept, p.Text, p.Origin)
			}
		}
	}
	t.Logf("checked %d new keywords against %d legacy messages and %d legacy plan texts", len(newKWs), len(f.LegacyMsgs), len(f.Plans))
}

// TestStorylineIsolationZineAvoidsLegacyQueryVocabulary: no #zine
// message contains a legacy content_check term (case-insensitive
// substring of the content_check haystack line "#channel user: text")
// or a token of a recorded legacy plan text.
func TestStorylineIsolationZineAvoidsLegacyQueryVocabulary(t *testing.T) {
	f := loadStorylineFixture(t)
	if len(f.ZineMsgs) == 0 {
		t.Fatal("no ingestable #zine messages")
	}
	planTokOrigin := map[string]string{}
	for _, p := range f.Plans {
		for tok := range storylineTokens(p.Text) {
			if _, ok := planTokOrigin[tok]; !ok {
				planTokOrigin[tok] = strconv.Quote(p.Text) + " (" + p.Origin + ")"
			}
		}
	}
	for _, m := range f.ZineMsgs {
		// Same shape Runner.haystackOf renders for content_check grading.
		hay := strings.ToLower("#" + f.Zine.Name + " " + m.Rec.UserName + ": " + m.Rec.Text)
		for _, term := range f.ContentTerms {
			if strings.Contains(hay, strings.ToLower(term)) {
				t.Errorf("#zine message %s contains legacy content_check term %q (query %s)", m.label(), term, f.ContentOrigin[term])
			}
		}
		for tok := range storylineTokens(m.Rec.Text) {
			if origin, ok := planTokOrigin[tok]; ok {
				t.Errorf("#zine message %s contains token %q of legacy plan text %s", m.label(), tok, origin)
			}
		}
	}
	t.Logf("checked %d #zine messages against %d legacy content_check terms and %d legacy plan tokens",
		len(f.ZineMsgs), len(f.ContentTerms), len(planTokOrigin))
}

// TestStorylineIsolationPlacement: #zine is the last manifest channel,
// only grace/frank post, the message count is 50..90 with at least one
// threaded reply, and every message falls in 2026-08-04..2026-09-10.
func TestStorylineIsolationPlacement(t *testing.T) {
	f := loadStorylineFixture(t)

	chans := f.Manifest.Channels
	if last := chans[len(chans)-1]; last.Key != storylineChannelKey {
		t.Errorf("last manifest channel is %q, want %q (appended last so the planner roster stays legacy-first)", last.Key, storylineChannelKey)
	}

	allowed := map[string]string{} // user name -> user id
	for _, key := range storylineAuthors {
		u, ok := f.Manifest.UserByKey(key)
		if !ok {
			t.Fatalf("manifest has no user %q", key)
		}
		allowed[u.Name] = u.ID
	}

	if len(f.ZineRecords) != len(f.ZineMsgs) {
		t.Errorf("%d #zine records but only %d ingestable", len(f.ZineRecords), len(f.ZineMsgs))
	}
	if n := len(f.ZineMsgs); n < storylineMinMessages || n > storylineMaxMessages {
		t.Errorf("#zine has %d ingestable messages, want %d..%d", n, storylineMinMessages, storylineMaxMessages)
	}

	replies := 0
	for _, r := range f.ZineRecords {
		m := storylineMessage{Rec: r, Ref: r.Ts}
		if id, ok := allowed[r.UserName]; !ok || id != r.UserID || r.BotID != "" {
			t.Errorf("#zine message %s posted by user %q (id %q, bot %q); only %v may post", m.label(), r.UserName, r.UserID, r.BotID, storylineAuthors)
		}
		if r.ThreadTs != "" && r.ThreadTs != r.Ts {
			replies++
		}
		secStr, _, _ := strings.Cut(r.Ts, ".")
		sec, err := strconv.ParseInt(secStr, 10, 64)
		if err != nil {
			t.Errorf("#zine message %s: unparseable ts: %v", m.label(), err)
			continue
		}
		at := time.Unix(sec, 0).UTC()
		if at.Before(storylineWindowStart) || !at.Before(storylineWindowEnd) {
			t.Errorf("#zine message %s at %s is outside %s..%s", m.label(), at.Format(time.RFC3339),
				storylineWindowStart.Format("2006-01-02"), storylineWindowEnd.AddDate(0, 0, -1).Format("2006-01-02"))
		}
	}
	if replies == 0 {
		t.Error("#zine has no threaded reply; at least one Slack thread is required")
	}
	t.Logf("#zine: %d records, %d ingestable, %d threaded replies; %d manifest channels", len(f.ZineRecords), len(f.ZineMsgs), replies, len(chans))
}
