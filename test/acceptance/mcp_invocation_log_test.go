package acceptance

// MCP invocation-log row acceptance over the real Streamable HTTP wire
//
// This file proves, against a REAL logging-on `recall serve` subprocess and the
// actual on-disk SQLite invocation_log, that the five rejected recall_query
// shapes that reach the recorder each write EXACTLY ONE row of the right class
// with the verbatim raw arguments and an error_text byte-equal to the wire
// tool-error text the client saw — while the two failing core paths that do NOT
// reach the recorder write ZERO invocation_log rows (and the refusal path still
// writes its query_log row).
//
// # What each half pins, and why the seams are what they are
//
//   - Recorded rejections (the user-facing AC and its siblings). Rows are read
//     back through testkit.ReadInvocationLogStateDir and asserted with the core
//     constants (core.RejectionMCPSchema / core.RejectionMCPHandler,
//     core.SurfaceMCP) — no hand-written SQL, no enum-label literals. Each case
//     runs against its OWN fresh state dir (one startMCPServeEnv per case), so
//     the "exactly one row" claim reads the whole table and needs no cumulative
//     bookkeeping across sequential calls: a fresh table with one row is the
//     tightest possible witness. The two schema shapes an SDK client CAN emit
//     (an out-of-enum mode value and a wrong-typed field) plus the unknown-
//     property shape land as mcp_schema; the two conditional-requiredness shapes
//     the flat schema cannot express (missing intent on a fresh query, cursor
//     exclusivity) land as mcp_handler. The user-facing AC is the mode="lexcal"
//     mcp_schema row: its error_text must equal the exact wire tool-error text,
//     and its raw_input must be the verbatim bytes the client sent.
//
//   - Missing-intent uses callRecallQueryRaw so the harness does NOT substitute
//     testkit.DefaultMCPIntent on the call's behalf (withDefaultMCPIntent would
//     otherwise fill it in) — the row only appears if the truly-absent intent
//     reaches the handler.
//
//   - error_text == wire tool-error text. A schema/handler rejection returns an
//     IsError CallToolResult (not a JSON-RPC error object), and the recorder
//     stamps error_text with the SAME msg string it hands to toolError — so the
//     row's error_text equals textOf(res) verbatim. These are IsError results,
//     so callRecallQueryRaw (which fatals only on a TRANSPORT error) returns the
//     result and textOf reads the wire text.
//
//   - Zero-row negatives (the two failing core paths). Both reach the injected
//     QueryFunc and fail POST-closure, where the MCP no-record set (defined by closure RETURN VALUES) leaves them unrecorded:
//       * an unhealthy embedder drives a FRESH semantic query into the
//         refusal gate (a core.QueryRefusalError → toolError, no record). The
//         refusal STILL writes its query_log row (the fresh-query closure runs
//         far enough to mint and persist a refusal row), asserted via
//         testkit.ReadQueryLogStateDir — so this case proves invocation_log
//         stays empty WHILE query_log gains its refusal row.
//       * a malformed cursor value reaches the core and fails as a non-refusal
//         query error (reshapeQueryError → toolError, no record). A continuation
//         is not a fresh query, so it writes NO query_log row either; the only
//         claim here is the empty invocation_log.
//
//   - Responses unchanged vs a logging-off control. For every rejection shape,
//     the tool-error ARTIFACT (IsError + concatenated TextContent) must be
//     identical to the same call against a logging-OFF control serve. The
//     comparison is scoped to that content per the contract’s principle — recording is
//     a pure side effect — and deliberately excludes session/SSE/HTTP framing
//     (these rejections are IsError results, not JSON-RPC error objects, so
//     there is no error-object framing to compare). One shared logging-off
//     control server answers every shape.
//
//   - Topic rejections. A recall_topic_usage schema rejection
//     (TestInvocationLogMCP_TopicSchemaRejectionsRecordNamesOnly) writes an
//     mcp_schema row whose raw_input keeps the argument object's property
//     names and replaces every value with core.CallerPlaceholder (the
//     placeholder alone for arguments that are not an object); recall_query's
//     rows above stay verbatim. Values and the unknown property's name are
//     generated at run time; the stdio bridge leg is in
//     mcp_stdio_dispatch_test.go.
//
// # Placement
//
// A sibling of mcp_query_test.go (the recall_query behavior suite) and of the
// invocation_log_{dispatch,predispatch}_test.go row suites: those pin the
// dispatch (unknown-tool) row and the pre-dispatch zero-row framing faults; this
// file pins the schema/handler ROWS and the post-closure ZERO-row core paths —
// the remaining shapes. It reuses the package-shared MCP seams
// (startMCPServeEnv, callRecallQueryRaw, callToolRaw, textOf) and the testkit
// state-dir readers; it hand-rolls no serve launch, no HTTP client, and no SQL.

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// invocationLoggingOnEnv is the single KEY=VALUE the recorder-bearing hooks ride:
// RECALL_QUERY_LOG=on installs both the query-log capture and (gated on the same
// switch) the invocation-log recorder, so a rejection that reaches a hook
// site writes its row. Named once here so every logging-on launch in this file
// shares one spelling.
func invocationLoggingOnEnv() []string {
	return []string{config.QueryLogEnvVar + "=" + config.QueryLogOn}
}

// invocationLoggingOffEnv is the logging-off control posture: with a nil
// recorder no hook site records, so the control server answers the SAME
// client-visible tool error while writing nothing. Used only for the
// response-identity comparison.
func invocationLoggingOffEnv() []string {
	return []string{config.QueryLogEnvVar + "=" + config.QueryLogOff}
}

// recordedRejectionCase is one recall_query rejection that reaches a recorder
// hook and therefore writes exactly one invocation_log row. wantClass is the
// core rejection-class constant the row must carry; the surface is always
// core.SurfaceMCP. rawViaCallRaw selects the intent-substitution posture:
// the missing-intent case MUST go through callRecallQueryRaw so the harness does
// not fill in a default intent, while the others are indifferent (their args
// already trip a rejection before the intent gate) and use the same raw path for
// a uniform "verbatim args" byte-equality claim.
type recordedRejectionCase struct {
	name      string
	args      map[string]any
	wantClass core.RejectionClass
}

// recordedRejectionCases enumerates the five recorded shapes. The mode
// value "lexcal" is the user-facing AC's canonical typo (a near-miss of
// "lexical") — a value outside the retrieval-mode enum, rejected at the schema
// boundary as mcp_schema. The wrong-type case sends k as a string, which the
// schema's integer type rejects before the handler decodes it. None of the
// argument values name anything in the corpus fixture, so the no-corpus-
// literals lint does not apply; the enum/type-tripping tokens are surface
// contract, not fixture text.
func recordedRejectionCases() []recordedRejectionCase {
	return []recordedRejectionCase{
		{
			// USER-FACING AC: an out-of-enum mode value ("lexcal") is rejected
			// at the schema boundary → exactly one mcp_schema row.
			name:      "mode_lexcal_schema",
			args:      map[string]any{"mode": "lexcal", "intent": "find the deploy rollback thread"},
			wantClass: core.RejectionMCPSchema,
		},
		{
			// Unknown property (a misspelled field) → mcp_schema. The stray key
			// names nothing in the fixture.
			name:      "unknown_property_schema",
			args:      map[string]any{"txet": "deploy rollback", "intent": "find the deploy rollback thread"},
			wantClass: core.RejectionMCPSchema,
		},
		{
			// Wrong type: k declared integer in the schema, sent as a string →
			// mcp_schema (type violation caught before the handler decodes k).
			name:      "wrong_type_schema",
			args:      map[string]any{"mode": "browse", "k": "not-an-int", "intent": "browse the triage ring"},
			wantClass: core.RejectionMCPSchema,
		},
		{
			// Missing intent on a FRESH (cursorless) query → mcp_handler. The
			// flat schema cannot express this conditional requiredness, so the
			// handler enforces it before QueryFunc. callRecallQueryRaw keeps the
			// harness from substituting a default intent.
			name:      "missing_intent_handler",
			args:      map[string]any{"mode": "browse", "source": testkit.SourceSlackfake, "scope": testkit.ChannelSecTriageRing},
			wantClass: core.RejectionMCPHandler,
		},
		{
			// Cursor supplied alongside a fresh-query parameter (intent) → the
			// mcp_handler cursor-exclusivity rejection.
			name:      "cursor_conflict_handler",
			args:      map[string]any{"cursor": "not-a-real-cursor", "intent": "why is this here"},
			wantClass: core.RejectionMCPHandler,
		},
	}
}

// expectedRawInput is the JSON the recorder stamps as raw_input for a call: the
// verbatim bytes the SDK marshalled from the arguments map. encoding/json sorts
// map keys deterministically, so json.Marshal of the SAME map reproduces the
// exact recorded bytes — building the expectation from the case's own map (not a
// hand-typed literal) keeps the byte-equality assertion honest if a case's args
// ever change. Schema and handler rows keep their arguments verbatim; the
// unknown-tool (mcp_dispatch) row records {} instead, pinned in
// invocation_log_dispatch_test.go.
func expectedRawInput(t *testing.T, args map[string]any) string {
	t.Helper()
	b, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal case args: %v", err)
	}
	return string(b)
}

// TestInvocationLogMCP_RecordedRejectionsEachWriteOneRow is the recorded-
// shape witness (user-facing AC included). Each rejection runs against its OWN
// fresh logging-on serve subprocess, so the invocation_log holds exactly the one
// row that call produced. Every row is checked (via the testkit reader and core
// constants — no SQL) for: surface mcp, the expected class, verbatim raw_input,
// and error_text byte-equal to the exact wire tool-error text the client saw.
//
// It ALSO folds in the responses-unchanged pin: turning logging ON is a
// pure side effect on the client-visible response, so for every shape the wire
// tool-error text (already captured here as wireText) must byte-equal the SAME
// call against one shared logging-OFF control serve. The comparison is scoped to
// the tool-error TextContent (principle) and excludes session/SSE/HTTP
// framing — these are IsError results, not JSON-RPC error objects, so there is
// no error-object framing in play. Folding the off comparison here (rather than
// standing up a second per-case logging-on server elsewhere) reuses wireText and
// spends only one extra serve launch total.
func TestInvocationLogMCP_RecordedRejectionsEachWriteOneRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// One shared logging-off control answers every shape for the responses-
	// unchanged comparison. Recording is a pure side effect, so it never writes
	// and can be reused across cases without cross-contaminating the per-case
	// logging-on row reads.
	offMT := startMCPServeEnv(t, invocationLoggingOffEnv())

	for _, tc := range recordedRejectionCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			mt := startMCPServeEnv(t, invocationLoggingOnEnv())

			// callRecallQueryRaw sends the args verbatim (no default-intent
			// substitution) and returns the IsError result; a schema/handler
			// rejection is an IsError result, not a transport error, so this
			// does not fatal. textOf(res) is the exact wire tool-error text.
			res := callRecallQueryRaw(t, mt, tc.args)
			if !res.IsError {
				t.Fatalf("%s: recall_query returned IsError=false; want a rejection (payload=%s)",
					tc.name, textOf(res))
			}
			wireText := textOf(res)
			if wireText == "" {
				t.Fatalf("%s: rejection carried empty TextContent; want the wire tool-error text", tc.name)
			}

			// Responses-unchanged: the SAME call against the shared
			// logging-off control must yield a byte-identical tool-error artifact
			// (IsError + TextContent). Recording must not perturb the response.
			offRes := callRecallQueryRaw(t, offMT, tc.args)
			if !offRes.IsError {
				t.Fatalf("%s: logging-off control returned IsError=false; want the same rejection (payload=%s)",
					tc.name, textOf(offRes))
			}
			if offText := textOf(offRes); offText != wireText {
				t.Errorf("%s: tool-error TextContent diverges logging on vs off (recording must be a pure side effect)\n--- on ---\n%q\n--- off ---\n%q",
					tc.name, wireText, offText)
			}

			rows, err := testkit.ReadInvocationLogStateDir(ctx, mt.StateDir)
			if err != nil {
				t.Fatalf("%s: ReadInvocationLogStateDir: %v", tc.name, err)
			}
			if len(rows) != 1 {
				t.Fatalf("%s: invocation_log has %d row(s), want exactly 1 for one rejection", tc.name, len(rows))
			}
			row := rows[0]

			if row.Surface != core.SurfaceMCP {
				t.Errorf("%s: row surface = %q, want %q", tc.name, row.Surface, core.SurfaceMCP)
			}
			if row.RejectionClass != tc.wantClass {
				t.Errorf("%s: row rejection_class = %q, want %q", tc.name, row.RejectionClass, tc.wantClass)
			}
			// The tool name is the recall_query surface constant for every case.
			if !row.ToolName.Valid || row.ToolName.String != toolQuery {
				t.Errorf("%s: row tool_name = %#v, want valid %q", tc.name, row.ToolName, toolQuery)
			}
			if want := expectedRawInput(t, tc.args); row.RawInput != want {
				t.Errorf("%s: row raw_input not verbatim-equal to the client's arguments\n--- got  ---\n%s\n--- want ---\n%s",
					tc.name, row.RawInput, want)
			}
			// User-AC linchpin (asserted for every case): error_text equals the
			// exact wire tool-error text — the recorder stamps the SAME msg it
			// hands to toolError, so there is no second spelling.
			if row.ErrorText != wireText {
				t.Errorf("%s: row error_text does not equal the wire tool-error text\n--- error_text ---\n%q\n--- wire text ---\n%q",
					tc.name, row.ErrorText, wireText)
			}
		})
	}
}

// TestInvocationLogMCP_FailingCorePathsWriteZeroRows is the zero-row
// witness for the two failing core paths that do NOT reach a recorder hook. Both
// run against a fresh logging-on serve (where a row WOULD be written if the path
// recorded), and both must leave invocation_log empty. The refusal case
// additionally asserts its query_log refusal row still appears — proving the
// query_log capture is untouched while the invocation_log stays empty.
func TestInvocationLogMCP_FailingCorePathsWriteZeroRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("embedder_down_refusal_writes_query_log_not_invocation_log", func(t *testing.T) {
		// A down fake TEI makes the query-refusal gate fire on a FRESH semantic
		// query: the gate sits before mode dispatch, so the query refuses
		// with availability.ReasonEmbedderDown. The refusal is post-closure
		// (core.QueryRefusalError → toolError, no invocation_log record), but the
		// fresh-query closure still persists a query_log refusal row.
		tei := testkit.StartFakeTEIServer(t)
		tei.SetHealthy(false)
		llama := testkit.StartFakeLlamaServer(t)

		// Force the TEI tier (clear the serveEnv fake-tier default) and point the
		// embedder probe at the down fake; keep the chunker probe healthy so the
		// down signal is unambiguously the embedder. Logging stays ON so the
		// zero-row claim has teeth.
		env := append(invocationLoggingOnEnv(),
			config.EmbedderEnvVar+"=",
			config.TEIEndpointEnvVar+"="+tei.URL,
			config.LLMEndpointEnvVar+"="+llama.URL,
		)
		mt := startMCPServeEnv(t, env)

		res := callRecallQueryRaw(t, mt, map[string]any{
			"mode":   "semantic",
			"text":   "any question",
			"intent": "any question",
		})
		if !res.IsError {
			t.Fatalf("semantic query with embedder down: IsError=false; want the availability refusal (payload=%s)", textOf(res))
		}
		// Keep one actual attempt: a database timeout can outrank the down
		// embedder, and still exercises the same post-closure logging path.
		reason := placementMCPProbeReason(t, res)
		assertMCPRefusalReasonAndAdjacentID(t, res, reason)

		// invocation_log: ZERO rows — the refusal is a post-closure core path,
		// not a recorded pre-core rejection.
		invRows, err := testkit.ReadInvocationLogStateDir(ctx, mt.StateDir)
		if err != nil {
			t.Fatalf("ReadInvocationLogStateDir: %v", err)
		}
		if len(invRows) != 0 {
			t.Errorf("invocation_log has %d row(s), want 0; a core-path refusal must not be recorded there", len(invRows))
		}

		// query_log: the refusal row STILL appears (the fresh-query closure ran
		// far enough to mint and persist it). Exactly one refused row is the
		// witness that the query_log capture is untouched by the invocation-log
		// feature.
		qRows, err := testkit.ReadQueryLogStateDir(ctx, mt.StateDir)
		if err != nil {
			t.Fatalf("ReadQueryLogStateDir: %v", err)
		}
		refused := 0
		for _, r := range qRows {
			if r.Refused {
				refused++
			}
		}
		if refused != 1 {
			t.Errorf("query_log has %d refused row(s), want exactly 1; the refusal must still be captured", refused)
		}
		if len(qRows) != 1 {
			t.Fatalf("query_log has %d rows; want the one actual attempt", len(qRows))
		}
		row := qRows[0]
		_, shownID, _ := strings.Cut(textOf(res), mcpRequestIDLineSep)
		if !row.RefusalReason.Valid || row.RefusalReason.String != reason || row.RequestID != shownID {
			t.Errorf("query_log reason/ID = %v/%q; want actual refusal %q/%q", row.RefusalReason, row.RequestID, reason, shownID)
		}
	})

	t.Run("malformed_cursor_execution_error_writes_no_rows", func(t *testing.T) {
		// A malformed cursor value passes handler validation (cursor-only, no
		// fresh-query offenders) and fails INSIDE the core as a non-refusal query
		// error (reshapeQueryError → toolError, no record). A continuation is not
		// a fresh query, so it writes no query_log row either.
		mt := startMCPServeEnv(t, invocationLoggingOnEnv())

		res := callRecallQueryRaw(t, mt, map[string]any{"cursor": "not-a-real-cursor"})
		if !res.IsError {
			t.Fatalf("malformed cursor: IsError=false; want a core execution error (payload=%s)", textOf(res))
		}

		invRows, err := testkit.ReadInvocationLogStateDir(ctx, mt.StateDir)
		if err != nil {
			t.Fatalf("ReadInvocationLogStateDir: %v", err)
		}
		if len(invRows) != 0 {
			t.Errorf("invocation_log has %d row(s), want 0; a post-closure execution error is not a recorded rejection", len(invRows))
		}
	})
}

// topicRejectionCase is one recall_topic_usage schema rejection: the exact
// argument bytes sent, and the raw_input the row must hold (the
// property names kept, every value core.CallerPlaceholder, the placeholder
// alone when the arguments are not an object). Values and the unknown
// property's name are generated at run time.
type topicRejectionCase struct {
	name    string
	raw     json.RawMessage
	wantRaw string
	// absent are the argument values no column may hold.
	absent []string
}

// topicRejectionCases are the Topic schema rejections shared by the HTTP
// and the bridge leg: an unknown property after a well-typed owner, a
// wrong-typed owner, and arguments that are not an object.
func topicRejectionCases(t *testing.T) []topicRejectionCase {
	t.Helper()
	owner, other, value := topicRuntimeValue(t, ""), topicRuntimeValue(t, "p"), topicRuntimeValue(t, "")
	cases := []topicRejectionCase{
		{
			name:    "unknown property after owner",
			raw:     testkit.TopicRawArgsOwnerThenUnknown(owner, other, value),
			wantRaw: testkit.TopicRedactedRawInput(string(testkit.TopicParamOwner), other),
			absent:  []string{owner, value},
		},
		{
			name:    "wrong-typed owner",
			raw:     testkit.TopicRawArgsOwnerWrongType(),
			wantRaw: testkit.TopicRedactedRawInput(string(testkit.TopicParamOwner)),
		},
	}
	labels := make([]string, 0, len(testkit.TopicRawNonObjectArgs))
	for label := range testkit.TopicRawNonObjectArgs {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	for _, label := range labels {
		cases = append(cases, topicRejectionCase{
			name:    "arguments not an object: " + label,
			raw:     testkit.TopicRawNonObjectArgs[label],
			wantRaw: testkit.TopicRedactedRawInputNonObject(),
		})
	}
	return cases
}

// assertTopicRejectionRow fails unless row is the mcp_schema row of tool for
// c: surface mcp, the redacted raw_input, error_text equal to the wire
// text, and no argument value in either column.
func assertTopicRejectionRow(t *testing.T, row testkit.InvocationLogEntry, tool string, c topicRejectionCase, wireText string) {
	t.Helper()
	if row.Surface != core.SurfaceMCP || row.RejectionClass != core.RejectionMCPSchema {
		t.Errorf("%s: row surface %q class %q; want %q %q", c.name, row.Surface, row.RejectionClass, core.SurfaceMCP, core.RejectionMCPSchema)
	}
	if !row.ToolName.Valid || row.ToolName.String != tool {
		t.Errorf("%s: row tool_name = %#v, want valid %q", c.name, row.ToolName, tool)
	}
	if row.RawInput != c.wantRaw {
		t.Errorf("%s: raw_input %s; want %s", c.name, row.RawInput, c.wantRaw)
	}
	if row.ErrorText != wireText {
		t.Errorf("%s: error_text %q; want the wire text %q", c.name, row.ErrorText, wireText)
	}
	for _, v := range c.absent {
		if strings.Contains(row.RawInput, v) || strings.Contains(row.ErrorText, v) {
			t.Errorf("%s: a row column holds the argument value %q", c.name, v)
		}
	}
}

// TestInvocationLogMCP_TopicSchemaRejectionsRecordNamesOnly: over Streamable
// HTTP, each Topic schema rejection writes one mcp_schema row holding the
// property names with placeholder values (the placeholder alone for a
// non-object), unlike recall_query's rows above, which stay verbatim. One
// logging-on serve answers every case; its rows come back in call order.
func TestInvocationLogMCP_TopicSchemaRejectionsRecordNamesOnly(t *testing.T) {
	t.Parallel()
	op, err := testkit.TopicOperationFor(testkit.TopicOpUsage)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor: %v", err)
	}
	mt := startMCPServeEnv(t, invocationLoggingOnEnv())
	cases := topicRejectionCases(t)
	wire := make([]string, len(cases))
	for i, c := range cases {
		res, err := mt.Session.CallTool(topicStepCtx(t), &sdk.CallToolParams{Name: op.Tool, Arguments: c.raw})
		if err != nil {
			t.Fatalf("%s: CallTool: %v", c.name, err)
		}
		if !res.IsError {
			t.Fatalf("%s: IsError=false; want a schema rejection (%s)", c.name, textOf(res))
		}
		wire[i] = textOf(res)
	}
	rows, err := testkit.ReadInvocationLogStateDir(context.Background(), mt.StateDir)
	if err != nil {
		t.Fatalf("ReadInvocationLogStateDir: %v", err)
	}
	if len(rows) != len(cases) {
		t.Fatalf("invocation_log has %d row(s); want %d, one per rejection", len(rows), len(cases))
	}
	for i, c := range cases {
		assertTopicRejectionRow(t, rows[i], op.Tool, c, wire[i])
	}
}
