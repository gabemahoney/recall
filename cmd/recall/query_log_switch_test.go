package main

// CLI-tier tests for the SR-3/SR-4/SR-7.3 query-log switch
// (RECALL_QUERY_LOG). These drive Execute in-process (run() + isolate()
// with t.Setenv) — the subprocess CLI path is acceptance-tier RunCLI,
// covered separately. The switch is resolved per invocation because the
// CLI is one-shot (query.go RunE calls config.ResolveQueryLogging()).
//
// Env vars only ever appear via internal/config constants
// (config.QueryLogEnvVar / QueryLogOff / QueryLogOn) — no env-name
// literals. --json page assertions route through the centralized
// unmarshalQueryPage / queryPageRequestID helpers, and the state-dir
// query_log store is read through the sole testkit reader
// (testkit.ReadQueryLogStateDir); no test here hand-writes SQL (SR-7.3).
// No corpus text literals — scope/source/order come from testkit data.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// queryLogRowCount reads every query_log row for the given state dir via
// the sole testkit reader and returns the count. A fresh query normally
// writes exactly one row and a continuation appends to that SAME row
// (never inserts a second), so under the SR-3 off switch the invariant is
// zero rows across the whole chain.
func queryLogRowCount(t *testing.T, stateDir string) int {
	t.Helper()
	rows, err := testkit.ReadQueryLogStateDir(context.Background(), stateDir)
	if err != nil {
		t.Fatalf("read query_log state dir: %v", err)
	}
	return len(rows)
}

// pageChainCursorSwitch decodes a `recall query --json` page far enough
// to walk a continuation chain: the results count, the has_more flag, and
// the resume cursor (nil on the final page). request_id is pulled
// separately through the centralized queryPageRequestID accessor so the
// wire key stays in one place.
type pageChainCursorSwitch struct {
	Results []map[string]any `json:"results"`
	HasMore bool             `json:"has_more"`
	Cursor  *string          `json:"cursor,omitempty"`
}

func decodePageSwitch(t *testing.T, stdout string) pageChainCursorSwitch {
	t.Helper()
	var page pageChainCursorSwitch
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("query --json parse: %v (%q)", err, stdout)
	}
	return page
}

// TestQueryLogSwitch_OffWritesZeroRowsAcrossChain_B pins SR-3: with
// RECALL_QUERY_LOG=off, a fresh query AND its continuation both suppress
// every query_log write, while the --json wire shape stays schema-
// identical (still a page with results + a well-formed request_id echoed
// verbatim across the whole chain via the cursor round-trip).
//
// The corpus/query mirrors the pagination golden path
// (--source slackfake --scope testkit.ChannelSecTriageRing --k 4 ⇒ 7 items: page1=4,
// page2=3) so the chain is deterministic and genuinely multi-page.
func TestQueryLogSwitch_OffWritesZeroRowsAcrossChain_B(t *testing.T) {
	isolate(t)
	t.Setenv(config.QueryLogEnvVar, config.QueryLogOff)
	h := testkit.Load(t)

	// Fresh page.
	code1, out1, err1 := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--source", string(testkit.SourceSlackfake),
		"--scope", testkit.ChannelSecTriageRing,
		"--k", "4",
		"--json",
	)
	if code1 != 0 {
		t.Fatalf("off fresh page: exit %d. stderr=%q", code1, err1)
	}
	page1 := decodePageSwitch(t, out1)
	if len(page1.Results) != 4 {
		t.Fatalf("off fresh page result count = %d, want 4", len(page1.Results))
	}
	if !page1.HasMore || page1.Cursor == nil {
		t.Fatalf("off fresh page must be non-final (has_more + cursor); got has_more=%v cursor=%v",
			page1.HasMore, page1.Cursor)
	}
	// Wire shape unchanged: request_id present and well-formed even with
	// capture off (the switch gates the DB write, not the response shape).
	freshID, present := queryPageRequestID(t, out1)
	if !present {
		t.Fatalf("off fresh page must still echo request_id; got %q", out1)
	}
	if !testkit.WellFormedRequestID(freshID) {
		t.Fatalf("off fresh request_id %q is not a canonical lowercase v4 UUID", freshID)
	}

	// Off + fresh ⇒ zero rows.
	if got := queryLogRowCount(t, h.StateDir); got != 0 {
		t.Fatalf("off fresh query wrote %d query_log rows, want 0", got)
	}

	// Continuation page (resume via the fresh cursor).
	code2, out2, err2 := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--cursor", *page1.Cursor,
		"--json",
	)
	if code2 != 0 {
		t.Fatalf("off continuation page: exit %d. stderr=%q", code2, err2)
	}
	page2 := decodePageSwitch(t, out2)
	if len(page2.Results) != 3 {
		t.Fatalf("off continuation result count = %d, want 3 (7 - 4)", len(page2.Results))
	}
	if page2.HasMore || page2.Cursor != nil {
		t.Fatalf("off continuation must be final (no has_more, no cursor); got has_more=%v cursor=%v",
			page2.HasMore, page2.Cursor)
	}
	// request_id chain-consistency: the continuation echoes the SAME id as
	// the fresh page (round-tripped verbatim through the cursor), still
	// well-formed.
	contID, present := queryPageRequestID(t, out2)
	if !present {
		t.Fatalf("off continuation must still echo request_id; got %q", out2)
	}
	if !testkit.WellFormedRequestID(contID) {
		t.Fatalf("off continuation request_id %q is not a canonical lowercase v4 UUID", contID)
	}
	if contID != freshID {
		t.Fatalf("request_id not chain-consistent: fresh=%q continuation=%q", freshID, contID)
	}

	// Off + continuation ⇒ STILL zero rows (a continuation normally
	// appends to the fresh row; off suppresses that write too).
	if got := queryLogRowCount(t, h.StateDir); got != 0 {
		t.Fatalf("off continuation left %d query_log rows, want 0 across the whole chain", got)
	}
}

// TestQueryLogSwitch_InvalidValueNonZeroExit_B pins SR-3/SR-7.3: an
// unrecognized RECALL_QUERY_LOG value errors the command with a non-zero
// exit, an error naming the variable and BOTH accepted values, and a
// clean stdout (no partial page leaks when the invocation is rejected
// before the query runs).
func TestQueryLogSwitch_InvalidValueNonZeroExit_B(t *testing.T) {
	isolate(t)
	t.Setenv(config.QueryLogEnvVar, "maybe")
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--json",
	)
	if code == 0 {
		t.Fatalf("invalid %s must exit non-zero", config.QueryLogEnvVar)
	}
	if !strings.Contains(stderr, config.QueryLogEnvVar) {
		t.Fatalf("stderr should name the variable %q; got %q", config.QueryLogEnvVar, stderr)
	}
	if !strings.Contains(stderr, config.QueryLogOn) {
		t.Fatalf("stderr should list the accepted value %q; got %q", config.QueryLogOn, stderr)
	}
	if !strings.Contains(stderr, config.QueryLogOff) {
		t.Fatalf("stderr should list the accepted value %q; got %q", config.QueryLogOff, stderr)
	}
	if strings.TrimSpace(stdout) != "" {
		t.Fatalf("stdout must be clean on a rejected invocation; got %q", stdout)
	}
}

// TestQueryLogSwitch_UnsetWritesRows_B pins the default-pinned side: with
// the switch unset (empty==unset ruling), a fresh query writes its
// query_log row — proving capture is ON by default and the off case above
// is a real suppression, not a corpus that never logs. isolate() pins the
// variable to its unset-equivalent (empty), so this test explicitly
// re-asserts that default rather than relying on ambient state.
func TestQueryLogSwitch_UnsetWritesRows_B(t *testing.T) {
	isolate(t)
	// Re-assert the unset default explicitly (isolate already pins empty;
	// this makes the intent local and immune to future isolate changes).
	t.Setenv(config.QueryLogEnvVar, "")
	h := testkit.Load(t)

	code, _, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--json",
	)
	if code != 0 {
		t.Fatalf("unset-default query: exit %d. stderr=%q", code, stderr)
	}
	if got := queryLogRowCount(t, h.StateDir); got != 1 {
		t.Fatalf("unset-default query wrote %d query_log rows, want exactly 1 (capture on by default)", got)
	}
}

// TestQueryLogSwitch_OffRefusedConnectorQueryWritesZeroRows_B pins SR-3
// for caller refusals (SR-11.3): in a connector deployment over an
// existing database, a CLI query refused "caller identity missing" or
// "caller not recognized" with RECALL_QUERY_LOG=off exits non-zero and
// writes zero query_log rows. The same undeclared query with the switch
// on then writes exactly one row, so the off result is a real
// suppression, not a refusal that never logs. (What the refused row
// holds is pinned by the acceptance placement test.)
func TestQueryLogSwitch_OffRefusedConnectorQueryWritesZeroRows_B(t *testing.T) {
	isolateConnectorCLI(t)
	st := testkit.PrepareConnectorInstanceData(t)
	testkit.ConnectorsSingle(st.JSONLPath).Write(t, st.StateDir)
	testkit.VisibilityEmpty().Write(t, st.StateDir)
	if got := queryLogRowCount(t, st.StateDir); got != 0 {
		t.Fatalf("test invariant: the prepared directory holds %d query_log rows, want 0", got)
	}

	refusedQuery := func(declare ...string) (int, string, string) {
		args := append([]string{"--state-dir", st.StateDir}, declare...)
		return run(t, append(args, "query", configErrorQueryText, "--json")...)
	}

	t.Setenv(config.QueryLogEnvVar, config.QueryLogOff)
	cases := []struct {
		name    string
		declare []string
		want    string
	}{
		{"caller identity missing", nil, core.RefusalCallerIdentityMissing},
		{"caller not recognized", []string{"--principal", testkit.ContractPosterID}, core.RefusalCallerNotRecognized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := refusedQuery(tc.declare...)
			if code == 0 {
				t.Fatalf("refused query exited 0; want non-zero. stdout=%q", stdout)
			}
			if !strings.Contains(stderr, tc.want) {
				t.Fatalf("stderr %q does not carry the refusal %q", stderr, tc.want)
			}
			if got := queryLogRowCount(t, st.StateDir); got != 0 {
				t.Fatalf("refused query with %s=%s wrote %d query_log rows, want 0",
					config.QueryLogEnvVar, config.QueryLogOff, got)
			}
		})
	}

	t.Run("control: logging on writes the refused row", func(t *testing.T) {
		t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
		if code, _, stderr := refusedQuery(); code == 0 || !strings.Contains(stderr, core.RefusalCallerIdentityMissing) {
			t.Fatalf("control query: exit %d, stderr %q; want the refusal %q", code, stderr, core.RefusalCallerIdentityMissing)
		}
		if got := queryLogRowCount(t, st.StateDir); got != 1 {
			t.Fatalf("refused query with %s=%s wrote %d query_log rows, want 1",
				config.QueryLogEnvVar, config.QueryLogOn, got)
		}
	})
}
