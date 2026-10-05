package testkit

// JSONL sources at a path, for a real `recall serve` to read (an
// acceptance test of serve's connector wiring). The JSONL harness
// (jsonl_harness.go) changes only its own in-process source; these
// helpers change a source file a test created with WriteJSONLSource
// and named in connectors.yaml, the way an operator's source changes
// while serve runs.
//
//   - AppendJSONLSource appends records, in one write.
//   - The malformed-line round trip, built from the malformed-line
//     fixture spec (JSONLFixtureMalformedLine and
//     JSONLFixtureMalformedLineFixed): JSONLMalformedLinePrefix is a
//     valid source (the fixture's lines before its bad line, holding
//     JSONLMsgMalformedBefore), AppendJSONLMalformedLine appends the
//     bad line, which lands on JSONLMalformedLineNumber, and
//     RepairJSONLMalformedLine replaces the file with the prefix and the
//     fixed line, which adds JSONLMsgMalformedBad.

import (
	"bytes"
	"os"
	"testing"
)

// AppendJSONLSource appends recs, rendered by RenderJSONLRecords, to
// the source at path in one write, failing tb on an error.
func AppendJSONLSource(tb testing.TB, path string, recs ...JSONLRecord) {
	tb.Helper()
	appendJSONLSourceBytes(tb, path, RenderJSONLRecords(recs...))
}

func appendJSONLSourceBytes(tb testing.TB, path string, data []byte) {
	tb.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		tb.Fatalf("testkit: append to JSONL source: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		tb.Fatalf("testkit: append to JSONL source: %v", err)
	}
	if err := f.Close(); err != nil {
		tb.Fatalf("testkit: append to JSONL source: %v", err)
	}
}

// jsonlMalformedLineIndex is the bad line's index in the malformed-line
// specs' Records: line 1 is the header, so record i is line i+2.
const jsonlMalformedLineIndex = JSONLMalformedLineNumber - 2

// JSONLMalformedLinePrefix returns the malformed-line fixture's lines
// before its bad line: the header and the records of lines 2 to
// JSONLMalformedLineNumber-1, a valid source whose one message is
// JSONLMsgMalformedBefore.
func JSONLMalformedLinePrefix() []byte {
	spec := JSONLFixture(JSONLFixtureMalformedLine)
	return JSONLFixtureSpec{Version: spec.Version, Records: spec.Records[:jsonlMalformedLineIndex]}.Render()
}

// AppendJSONLMalformedLine appends the malformed-line fixture's bad
// line (an unknown field on the JSONLMsgMalformedBad message) to the
// source at path. The source must hold exactly JSONLMalformedLinePrefix,
// so the bad line lands on JSONLMalformedLineNumber; tb fails otherwise.
func AppendJSONLMalformedLine(tb testing.TB, path string) {
	tb.Helper()
	requireJSONLSource(tb, path, JSONLMalformedLinePrefix())
	bad := JSONLFixture(JSONLFixtureMalformedLine).Records[jsonlMalformedLineIndex]
	appendJSONLSourceBytes(tb, path, RenderJSONLRecords(bad))
}

// RepairJSONLMalformedLine fixes the line AppendJSONLMalformedLine
// appended: it renames a file holding JSONLMalformedLinePrefix and the
// fixed line (as in JSONLFixtureMalformedLineFixed) over the source at
// path, the way an editor saves. The source must hold the prefix and
// the bad line; tb fails otherwise.
func RepairJSONLMalformedLine(tb testing.TB, path string) {
	tb.Helper()
	bad := JSONLFixture(JSONLFixtureMalformedLine).Records[jsonlMalformedLineIndex]
	requireJSONLSource(tb, path, append(JSONLMalformedLinePrefix(), RenderJSONLRecords(bad)...))
	fixed := JSONLFixture(JSONLFixtureMalformedLineFixed)
	data := JSONLFixtureSpec{Version: fixed.Version, Records: fixed.Records[:jsonlMalformedLineIndex+1]}.Render()
	if err := WriteFileAtomic(path, data, 0o600); err != nil {
		tb.Fatalf("testkit: repair JSONL source: %v", err)
	}
}

// requireJSONLSource fails tb unless the source at path holds want.
func requireJSONLSource(tb testing.TB, path string, want []byte) {
	tb.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		tb.Fatalf("testkit: read JSONL source: %v", err)
	}
	if !bytes.Equal(got, want) {
		tb.Fatalf("testkit: JSONL source %s holds %d bytes, not the %d expected for this step of the malformed-line round trip", path, len(got), len(want))
	}
}
