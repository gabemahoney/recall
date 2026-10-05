package jsonl_test

// Scope: JSONL format v1 parsing (SR-6.2): the header rule with blank
// lines ignored but counted, line endings, a parser left unchanged by
// a failed line, the one table of malformed cases, each asserted
// for its class, 1-based line and fixed reason, both from Parse and
// from what the connector reports for the same file, and malformed
// errors that never carry a value read from the file.
//
// Inputs come from the testkit JSONL fixture family and render helpers;
// no JSONL is written inline. Record-to-contract mapping, restated
// state and reading lifecycle at the connector are in
// connector_test.go; stored outcomes are in
// test/acceptance/jsonl_connector_test.go.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/testkit"
)

// wantMalformed fails unless err is a malformed_source *ingest.Error
// at line with reason as its detail.
func wantMalformed(t *testing.T, what string, err error, line int, reason string) {
	t.Helper()
	var ce *ingest.Error
	if !errors.As(err, &ce) {
		t.Errorf("%s: err = %v, want a malformed_source *ingest.Error", what, err)
		return
	}
	if ce.Class != ingest.ClassMalformedSource || ce.Line != line || ce.Detail != reason {
		t.Errorf("%s: class=%q line=%d detail=%q, want malformed_source line %d %q", what, ce.Class, ce.Line, ce.Detail, line, reason)
	}
}

// isHeaderRefusal reports whether a reason refuses the file at its
// header, so the connector fails StartCycle and applies nothing.
func isHeaderRefusal(reason string) bool {
	switch reason {
	case jsonl.ReasonUnknownFormat, jsonl.ReasonUnsupportedVersion, jsonl.ReasonMissingHeader:
		return true
	}
	return false
}

// TestMalformedCases_ClassAndLine is the SR-6.2 malformed table
// (testkit.JSONLMalformedCases): unknown fields on every kind, unknown
// kinds, a missing or unknown conversation_kind on a first record, an
// undeclared conversation for message, edit and delete, ':' in every
// conversation-ID and message-ID field of every kind, missing and
// wrongly typed fields, and the header cases. Each is refused as
// malformed_source with its 1-based line and fixed reason:
//   - by Parse, which returns only the records before the line;
//   - by the connector: a header refusal fails StartCycle and declares
//     nothing; a later line lets the cycle start and fails EndCycle and
//     every Membership with the same line.
//
// The health detail starts with the line and ends with the fixed
// reason, so no value from the file reaches it.
func TestMalformedCases_ClassAndLine(t *testing.T) {
	ctx := context.Background()
	cases := testkit.JSONLMalformedCases()
	if len(cases) == 0 {
		t.Fatal("no malformed cases")
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			recs, err := jsonl.Parse(bytes.NewReader(c.Data))
			wantMalformed(t, "Parse", err, c.Line, c.Reason)
			for _, r := range recs {
				if r.Line >= c.Line {
					t.Errorf("Parse returned a record at line %d, at or after the bad line %d", r.Line, c.Line)
				}
			}
			detail := ingest.HealthDetailOf(err)
			if c.Line > 0 && !strings.HasPrefix(detail, fmt.Sprintf("line %d", c.Line)) {
				t.Errorf("health detail %q does not start with the line %d", detail, c.Line)
			}
			if !strings.HasSuffix(detail, c.Reason) {
				t.Errorf("health detail %q does not end with the fixed reason %q", detail, c.Reason)
			}

			conn := newConnector(t, c.Data)
			startErr := conn.StartCycle(ctx)
			if isHeaderRefusal(c.Reason) {
				wantMalformed(t, "StartCycle", startErr, c.Line, c.Reason)
				if convs, _ := conn.Conversations(ctx); len(convs) != 0 {
					t.Errorf("Conversations after a header refusal = %v, want none", convs)
				}
				return
			}
			if startErr != nil {
				t.Fatalf("StartCycle = %v, want the cycle to start (the bad line is after the header)", startErr)
			}
			convs, err := conn.Conversations(ctx)
			if err != nil {
				t.Fatalf("Conversations: %v", err)
			}
			for _, cv := range convs {
				_, merr := conn.Membership(ctx, cv.ID)
				wantMalformed(t, "Membership("+cv.ID+")", merr, c.Line, c.Reason)
			}
			wantMalformed(t, "EndCycle", conn.EndCycle(ctx), c.Line, c.Reason)
		})
	}
}

// TestParse_HeaderFirstNonBlankLineAndLineCounting: blank lines (and
// whitespace-only lines) before the header and between records are
// ignored but counted, a CRLF file parses like its LF form, and the
// main fixture parses into one record per non-blank line.
func TestParse_HeaderFirstNonBlankLineAndLineCounting(t *testing.T) {
	spec := testkit.JSONLFixtureSpec{
		LeadingBlankLines: 2,
		Version:           jsonl.FormatVersion,
		Records: []testkit.JSONLRecord{
			{Kind: jsonl.KindPoster, ID: testkit.JSONLBotOne},
			{},
			{Kind: jsonl.KindConversation, ID: testkit.JSONLChannelOne, ConversationKind: string(ingest.ConversationDM), Members: testkit.JSONLDMMembers},
		},
	}
	recs, err := jsonl.Parse(bytes.NewReader(spec.Render()))
	if err != nil {
		t.Fatalf("Parse(leading blank lines): %v", err)
	}
	if len(recs) != 2 || recs[0].Line != 4 || recs[0].Kind != jsonl.KindPoster || recs[1].Line != 6 || recs[1].Kind != jsonl.KindConversation {
		t.Fatalf("records = %+v, want the poster on line 4 and the conversation on line 6", recs)
	}
	spaced := bytes.Replace(spec.Render(), []byte("\n\n"), []byte("\n \t\n"), 1)
	if _, err := jsonl.Parse(bytes.NewReader(spaced)); err != nil {
		t.Errorf("Parse(whitespace-only line): %v, want it treated as blank", err)
	}

	main := testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain)
	lf, err := jsonl.Parse(bytes.NewReader(main))
	if err != nil {
		t.Fatalf("Parse(main): %v", err)
	}
	nonBlank := 0
	for _, r := range testkit.JSONLMainRecords {
		if r.Kind != "" {
			nonBlank++
		}
	}
	if len(lf) != nonBlank {
		t.Errorf("Parse(main) = %d records, want %d", len(lf), nonBlank)
	}
	crlf, err := jsonl.Parse(bytes.NewReader(bytes.ReplaceAll(main, []byte("\n"), []byte("\r\n"))))
	if err != nil {
		t.Fatalf("Parse(main with CRLF): %v", err)
	}
	if len(crlf) != len(lf) || crlf[len(crlf)-1].Line != lf[len(lf)-1].Line {
		t.Errorf("CRLF parse = %d records ending at line %d, want %d ending at line %d",
			len(crlf), crlf[len(crlf)-1].Line, len(lf), lf[len(lf)-1].Line)
	}
}

// TestParser_FailedLineLeavesItUnchanged: a malformed line changes
// nothing, so parsing it again reports the same line, and the corrected
// line parses at that line number; a conversation becomes declared only
// once its record parses.
func TestParser_FailedLineLeavesItUnchanged(t *testing.T) {
	p := jsonl.NewParser()
	line := func(r testkit.JSONLRecord) []byte { return []byte(r.Line() + "\n") }
	if _, ok, err := p.Next([]byte(testkit.JSONLHeaderLine(jsonl.FormatVersion) + "\n")); err != nil || ok || !p.HeaderSeen() {
		t.Fatalf("header: ok=%v err=%v headerSeen=%v, want no record and the header seen", ok, err, p.HeaderSeen())
	}
	msg := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(1), testkit.JSONLBotOne, 1, testkit.JSONLTextFailure)
	for i := 0; i < 2; i++ {
		_, _, err := p.Next(line(msg))
		wantMalformed(t, fmt.Sprintf("undeclared message, attempt %d", i+1), err, 2, jsonl.ReasonUndeclaredConversation)
		if p.Lines() != 1 {
			t.Fatalf("Lines() after a failed line = %d, want 1", p.Lines())
		}
	}
	conv := testkit.JSONLRecord{Kind: jsonl.KindConversation, ID: testkit.JSONLChannelOne, ConversationKind: string(ingest.ConversationPublicChannel), Members: testkit.JSONLDMMembers}
	rec, ok, err := p.Next(line(conv))
	if err != nil || !ok || rec.Line != 2 || rec.Conversation == nil || rec.Conversation.ID != testkit.JSONLChannelOne {
		t.Fatalf("conversation after the failed line: rec=%+v ok=%v err=%v, want it at line 2", rec, ok, err)
	}
	rec, ok, err = p.Next(line(msg))
	if err != nil || !ok || rec.Line != 3 || rec.Message == nil {
		t.Fatalf("message once declared: rec=%+v ok=%v err=%v, want it at line 3", rec, ok, err)
	}
}

// leakProbe is one distinctive file value a malformed line carries: a
// word (a field name, string value or trailing garbage) and a number
// (a wrongly typed value). Two probes differ in every character, so an
// error that quotes even one of them differs between them.
type leakProbe struct {
	word string
	num  int64
}

var leakProbes = [2]leakProbe{
	{word: "Qorvexalpine", num: 918273645},
	{word: "Wyndralbasin", num: 546372819},
}

// TestMalformedErrors_NeverEchoFileValues: the error of a malformed
// line - an unknown field (name or value), a line that is not JSON, a
// timestamp that does not parse, a field of the wrong JSON type, an ID
// the ident rules refuse - never carries a value read from the file.
// Each shape is rendered once per probe; from Parse and from the
// connector's EndCycle, Error(), %v and %+v name no probe value and
// read the same for both probes, so not even one quoted character of
// the line reaches them. The malformed-line fixture's unknown field
// name (testkit.JSONLMalformedField) is checked the same way.
func TestMalformedErrors_NeverEchoFileValues(t *testing.T) {
	ctx := context.Background()
	prelude := []testkit.JSONLRecord{
		{Kind: jsonl.KindPoster, ID: testkit.JSONLBotOne, Name: testkit.JSONLBotOneName, IsBot: testkit.JSONLBool(true)},
		{Kind: jsonl.KindConversation, ID: testkit.JSONLChannelOne, ConversationKind: string(ingest.ConversationPublicChannel), Members: testkit.JSONLShrinkAfterMembers},
	}
	const badLine = 4 // header, poster, conversation, then the bad line
	msg := func() testkit.JSONLRecord {
		return testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(1), testkit.JSONLBotOne, 1, testkit.JSONLTextFailure)
	}
	poster := func(extra map[string]any) testkit.JSONLRecord {
		return testkit.JSONLRecord{Kind: jsonl.KindPoster, ID: testkit.JSONLBotTwo, Extra: extra}
	}
	file := func(bad testkit.JSONLRecord) []byte {
		return testkit.RenderJSONLFile(append(append([]testkit.JSONLRecord{}, prelude...), bad)...)
	}
	cases := []struct {
		name   string
		line   int
		reason string
		render func(p leakProbe) []byte
	}{
		{"unknown field value", badLine, jsonl.ReasonUnknownField, func(p leakProbe) []byte {
			r := msg()
			r.Extra = map[string]any{testkit.JSONLMalformedField: p.word}
			return file(r)
		}},
		{"unknown field name", badLine, jsonl.ReasonUnknownField, func(p leakProbe) []byte {
			r := msg()
			r.Extra = map[string]any{p.word: p.num}
			return file(r)
		}},
		{"unknown field name on the header", 1, jsonl.ReasonUnknownField, func(p leakProbe) []byte {
			return testkit.RenderJSONLRecords(testkit.JSONLRecord{Kind: jsonl.KindHeader, Extra: map[string]any{
				"format": jsonl.FormatName, "version": jsonl.FormatVersion, p.word: p.num,
			}})
		}},
		{"not JSON", badLine, jsonl.ReasonNotJSONObject, func(p leakProbe) []byte {
			return append(testkit.RenderJSONLFile(prelude...), []byte(msg().Line()+p.word+"\n")...)
		}},
		{"timestamp that does not parse", badLine, jsonl.ReasonInvalidTimestamp, func(p leakProbe) []byte {
			r := msg()
			r.Extra = map[string]any{"ts": p.word}
			return file(r)
		}},
		{"number where a boolean belongs", badLine, jsonl.ReasonInvalidValue, func(p leakProbe) []byte {
			return file(poster(map[string]any{"is_bot": p.num}))
		}},
		{"number where a string belongs", badLine, jsonl.ReasonInvalidValue, func(p leakProbe) []byte {
			return file(poster(map[string]any{"name": p.num}))
		}},
		{"number where a member list belongs", badLine, jsonl.ReasonInvalidValue, func(p leakProbe) []byte {
			return file(testkit.JSONLRecord{Kind: jsonl.KindConversation, ID: testkit.JSONLChannelOne, Extra: map[string]any{"members": p.num}})
		}},
		{"author ID with whitespace", badLine, jsonl.ReasonInvalidID, func(p leakProbe) []byte {
			r := msg()
			r.Author = testkit.JSONLBotOne + " " + p.word
			return file(r)
		}},
	}
	// renderings returns Error(), %v and %+v of err.
	renderings := func(err error) []string {
		return []string{err.Error(), fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err)}
	}
	// errorsFor returns the Parse and EndCycle errors of data, each
	// checked for its class, line and reason.
	errorsFor := func(t *testing.T, data []byte, line int, reason string) map[string]error {
		t.Helper()
		_, perr := jsonl.Parse(bytes.NewReader(data))
		wantMalformed(t, "Parse", perr, line, reason)
		conn := newConnector(t, data)
		cerr := conn.StartCycle(ctx)
		if cerr == nil {
			cerr = conn.EndCycle(ctx)
		}
		wantMalformed(t, "connector", cerr, line, reason)
		out := map[string]error{}
		if perr != nil {
			out["Parse"] = perr
		}
		if cerr != nil {
			out["connector"] = cerr
		}
		return out
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var seen [2]map[string]error
			for i, p := range leakProbes {
				seen[i] = errorsFor(t, c.render(p), c.line, c.reason)
				for from, err := range seen[i] {
					for _, s := range renderings(err) {
						if strings.Contains(s, p.word) || strings.Contains(s, fmt.Sprint(p.num)) {
							t.Errorf("%s error %q echoes a file value (%q / %d)", from, s, p.word, p.num)
							break
						}
					}
				}
			}
			for from, err := range seen[0] {
				other, ok := seen[1][from]
				if !ok {
					continue
				}
				a, b := renderings(err), renderings(other)
				if !reflect.DeepEqual(a, b) {
					t.Errorf("%s error depends on the file's value: %q vs %q", from, a, b)
				}
			}
		})
	}

	t.Run("malformed-line fixture", func(t *testing.T) {
		data := testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMalformedLine)
		spec := testkit.JSONLFixture(testkit.JSONLFixtureMalformedLine)
		for from, err := range errorsFor(t, data, spec.FailLine, spec.FailReason) {
			for _, s := range renderings(err) {
				if strings.Contains(s, testkit.JSONLMalformedField) {
					t.Errorf("%s error %q names the file's unknown field %q", from, s, testkit.JSONLMalformedField)
				}
			}
		}
	})
}
