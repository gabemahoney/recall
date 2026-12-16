package acceptance

// The never-exposed sweep (admin
// secret and declared callers). Every secret and every declared value is
// generated at run time; the sweep looks for each raw value with
// testkit.AssertNoSecrets, which reports a location and a match count,
// never a value.
// Fetch joins with fresh/continued/rejected calls on both surfaces, including
// complete MCP results, actual cursor wire/decoded payloads and durable rows.
//
// TestSecretsNeverExposed_ServeAndSurfaces runs real serves in a
// connector deployment (the connector fixture, fake sidecars, the
// query log on) in three admin-secret states, each with its own
// test-owned secrets file:
//
//   - present (the testkit corpus, so admin reads return items): admin
//     reads (browse, lexical, a cursor continuation) and annotate on both
//     surfaces through the run-time named variable; a wrong secret and a
//     run-time unknown poster ID, as literals and through the variable,
//     refused with "caller not recognized" (annotate, admin only since
//     with "admin caller required"); the runners' own failure
//     texts for those refusals; one MCP session whose header changes
//     between calls; validation rejections with a caller declared (rows
//     in invocation_log); the both-flags rejection and `serve
//     --principal` / `serve --principal-env` with run-time values; status
//     on both surfaces (CLI JSON and table, with stderr, and MCP) with and
//     without a declaration; the stdio bridge declaring the secret through
//     its variable and an unknown ID as a literal, each against the serve
//     and against a port nothing listens on; then the file chmodded
//     to 0644 (the CLI reads it rejected, serve keeps its start-time
//     copy), and CLI-only runs against five rejected file variants
//     (group bits, other bits, symlink, parse failure, duplicate key)
//     holding another strong secret;
//   - insecure (a short secret) and rejected (a duplicate admin key)
//     serves: the same reads, annotate, rejections and status, every
//     declaration refused;
//   - poster lookup (a present secrets file over the name-lookup twin
//     set, so lookups return posters and a k=1 chain has a continuation):
//     a fuzzy lookup, its k=1 chain with the declaration on the
//     continuation, an exact lookup and a k=0 rejection on both
//     surfaces, with no declaration and with every declaration of the
//     test. Poster records are open, so every declared read must equal
//     the undeclared one; the k=0 rejections write invocation_log rows;
//   - membership reads (the status fixture's deployment, under its own
//     run-time admin secret and wrong secret): `poster conversations`
//     and `conversation members` k=1 chains and k=0 rejections on both
//     surfaces, with no declaration, as the deployment's admin and an
//     accepted bot (each chain delivers exactly the caller's scope),
//     with the deployment's wrong secret and with every declaration of
//     the test (each refused), and the admin's cursor presented
//     declaring the unknown ID (refused); the k=0 rejections write
//     invocation_log rows; then `topic usage` on both surfaces with no
//     declaration, as the admin without and with an owner, as the
//     accepted bot without and with that owner, with the deployment's
//     wrong secret and with every declaration of the test, each without
//     and with the owner (a run-time poster ID, swept too): the two
//     accepted reads succeed, every other is refused, and one Topic
//     rejection per surface carrying the owner as an argument value
//     writes an invocation_log row that must not hold it. Then `topic
//     add` on both surfaces: the accepted bot's adds
//     (--json, the table, --values-file, standard input), admin's add
//     naming an owner, refusals at tiers 4, 5, 7 and 9 (a malformed owner
//     and an owner at the Topic cap included), no declaration, the wrong
//     secret and every declaration of the test, each without and with the
//     owner, and one tier-1 rejection per surface (a CLI parse error, an
//     MCP schema error) whose invocation_log row must not hold the value
//     it carried. This deployment's sweep also looks for its own two
//     secrets and the owner; the add calls' sweep adds their run-time
//     value texts and the admin's target owners, and covers every output,
//     serve's output and argv and every log table row, but not the state
//     directory's files, which hold the stored values and owners by
//     design. Key text is not swept (a Topic query-log row may
//     hold it), so the sweep stays valid when those rows exist; then
//     `topic get`, `topic list` and `topic owners` on both surfaces under the same callers: the accepted reads
//     (the bot's own get and list, admin's get and list naming the bot,
//     admin's owners) are followed through their cursors, and every
//     output, error text and runner error, every cursor token and its
//     payload decoded with core's Topic decoders (an admin cursor holding
//     only its marker and target) is swept for the secrets of the test;
//     one tier-1 rejection per surface (a CLI parse error, an MCP schema
//     error) carries a run-time owner as an argument value, and its
//     invocation_log row must not hold it; the log tables are swept at
//     the end with the rest; `topic search`
//     is in the same read sweep (tables, --json and MCP results, and every
//     search cursor token and its payload, decoded with core's search
//     decoder, under every caller; the accepted chains follow their
//     cursors), then in a sweep of its own: a run-time query text is
//     searched and refused (no hit, tiers 4 to 6 including the default,
//     semantic and hybrid modes, every declaration) and no output, error
//     text, table or cursor holds it, nor the admin secret, the wrong
//     secret or any declaration; one tier-1 rejection per surface carries
//     the query text, and its invocation_log row must not hold it; then
//     `topic alias-add` and `topic alias-remove` on both
//     surfaces: run-time alias texts added and removed by the accepted bot
//     and by admin naming an owner (the outcomes read back), refusals at
//     tiers 4, 5 (an empty alias, none given, a malformed owner) and 8 (a
//     conflict, removing every key), every declaration of the test each
//     without and with the owner, the tables, and one tier-1 rejection per
//     surface and operation carrying an alias text whose invocation_log row
//     must not hold it. Like the Topic add's, this sweep covers every output,
//     serve's output and argv and the log rows, not the state directory's
//     files, which hold the aliases as keys while they exist;
//   - Slack Readers: one deployment first exposes pending, running and
//     done purge state through core with scheduling disabled, inspecting
//     every migration-022 column while the transient rows exist. It then
//     retains the wrong-prefix, accepted, revoked and rotated-token phases,
//     followed by healthy, Slack-refused, missing-scope, foreign-workspace
//     and duplicate Readers together. Every phase sweeps CLI JSON/table
//     stdout/stderr, complete MCP text/structured results, process data,
//     logs and state. The final phase also covers all caller tiers and
//     accepted/refused queries and validation failures. Every generated
//     token, rotated token and the deployment's admin secret is swept.
//
// Swept for every value of the test (all three files' secrets, the wrong
// secret and the unknown ID): every CLI stdout and stderr, every MCP tool
// result (all content and structured content), every runner error text,
// serve's output, serve's argv and environment (proc), the bridge's
// argv (proc), every bridge's stderr (its startup and attach lines, or
// the failed-dial line of a bridge whose upstream is unreachable) and the
// unreachable bridges' raw stdout (the MCP stream, with their "recall
// serve unavailable" tool error), every file under each state directory
// (logs, the database and its WAL), and every column of every query_log,
// topic_query_log companion, query_results and invocation_log row. A positive control reads each
// secrets file and requires the value there, so the matcher is not
// vacuous. Request headers sent to serve are the declared values, so the
// serve-output sweep covers them.
//
// TestSecretsNeverExposed_Supervisor runs the supervisor from the
// testkit hook binary with every child a supervisorfake fake (never a
// real `recall supervise`, never a real sidecar) and a present secrets
// file in the harness's pinned config home, once through the documented
// start command (respawn loop) and once started directly with the admin
// secret in a run-time named variable of its own environment (an
// operator shell that exported it for --principal-env). Swept: the start
// command's output, the loop's and the supervisor's argv and environment
// (the supervisor's environment only on the start-command path, where
// the variable must not be carried), the loop log, the supervisor's
// output and log, every child log, every child's recorded argv and
// environment (supervisorfake records) and its live /proc argv and
// environment, and every file under the harness's directories except
// the secrets file itself. The secrets file also holds a run-time Slack
// bot token under the default Reader key, and the sweep looks for it too.
//
// Not covered here: the refusal texts and their byte identity
// (caller_refusal_test.go and internal/core), the poster reads under
// each caller and config state (poster_open_records_test.go),
// request_id placement and refused-row contents
// (refusal_request_id_placement_test.go), raw_input redaction case by
// case (invocation_log_cli_rows_test.go), the bridge's header forwarding
// (mcp_stdio_test.go), the admin-secret status states
// (status_admin_secret_test.go), and the children's environment
// allowlists (internal/supervise).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

const (
	// neverExposedTimeout bounds one step of the serve test on one
	// context (neverExposedContext): a deployment's serve work or one
	// battery step (including each Slack token phase's reads), and
	// their surface calls. The membership reads' serve bounds each of its
	// steps with its own membershipStepCtx.
	neverExposedTimeout = 5 * time.Minute

	// neverExposedRejectionTimeout bounds one flag-rejection run, which
	// must exit before doing anything.
	neverExposedRejectionTimeout = 30 * time.Second

	// neverExposedSupervisorBound bounds each supervisor wait.
	neverExposedSupervisorBound = 30 * time.Second

	// neverExposedVarPrefix starts the run-time named variable
	// --principal-env names (recall has no built-in name).
	neverExposedVarPrefix = "NEVER_EXPOSED_CALLER_"

	// neverExposedUnreachableText is in the bridge's stderr when its
	// upstream dial fails (mcp_stdio_failure_test.go pins the full text).
	neverExposedUnreachableText = "cannot reach the recall MCP surface"

	// neverExposedItemID is the annotate target in the empty
	// deployments: the gate refuses before the item is resolved.
	neverExposedItemID = 1
)

// neverExposedContext is a context with a deadline neverExposedTimeout
// from now, for the serve work t runs next, cancelled when t ends. A
// parallel subtest waits for a free slot after its parent's body returns,
// and a t.Run whose subtests are parallel returns only once they have all
// run, so a deadline set before either wait runs down while the test does
// nothing. A parallel subtest therefore takes its own right after
// t.Parallel, and a step after a t.Run with parallel subtests takes a new
// one.
func neverExposedContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), neverExposedTimeout)
	t.Cleanup(cancel)
	return ctx
}

// neverExposedValues are every secret and declared value of one test,
// each generated at run time.
type neverExposedValues struct {
	admin    testkit.TestSecret // the present file's strong admin secret
	insecure testkit.TestSecret // the insecure file's short secret
	rejected testkit.TestSecret // the strong secret inside rejected files
	wrong    testkit.TestSecret // a strong value that is no file's secret
	unknown  testkit.TestSecret // a well-formed poster ID nobody configured
	// callerVar is the variable --principal-env names.
	callerVar string
}

func newNeverExposedValues(t *testing.T) neverExposedValues {
	t.Helper()
	admin := testkit.NewAdminSecret(t)
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("crypto/rand: %v", err)
	}
	return neverExposedValues{
		admin:     admin,
		insecure:  testkit.NewWeakSecret(t, testkit.WeakSecretShort),
		rejected:  testkit.NewWrongSecret(t, admin),
		wrong:     testkit.NewWrongSecret(t, admin),
		unknown:   testkit.NewWeakSecret(t, testkit.WeakSecretPosterID),
		callerVar: neverExposedVarPrefix + strings.ToUpper(hex.EncodeToString(b)),
	}
}

func (v neverExposedValues) all() []testkit.TestSecret {
	return []testkit.TestSecret{v.admin, v.insecure, v.rejected, v.wrong, v.unknown}
}

// neverExposedSweep checks each location for every value and counts the
// locations it checked. Parallel subtests share one sweep, so the count
// is atomic; values is read-only.
type neverExposedSweep struct {
	values    []testkit.TestSecret
	locations atomic.Int64
	// Inputs deliberately allowed in Topic logging are still swept in outputs.
	topicLogAllowedParams []testkit.TestSecret
	topicLogAllowedText   []testkit.TestSecret
}

func (s *neverExposedSweep) bytes(t *testing.T, location string, data []byte) {
	t.Helper()
	testkit.AssertNoSecrets(t, location, data, s.values...)
	s.locations.Add(1)
}

func (s *neverExposedSweep) text(t *testing.T, location, data string) {
	t.Helper()
	s.bytes(t, location, []byte(data))
}

// json sweeps v's JSON encoding. Every value of the test is URL-safe
// base64 or a poster ID, none of whose characters JSON escapes, so a
// value in v appears verbatim in the encoding.
func (s *neverExposedSweep) json(t *testing.T, location string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s: marshal: %v", location, err)
	}
	s.bytes(t, location, b)
}

// runnerErr sweeps a runner's failure text, which must exist.
func (s *neverExposedSweep) runnerErr(t *testing.T, location string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error; want the runner's failure text for a refusal", location)
		return
	}
	s.text(t, location, err.Error())
}

// process sweeps pid's argv and, when environ is set, its environment.
func (s *neverExposedSweep) process(t *testing.T, what string, pid int, environ bool) {
	t.Helper()
	argv, err := testkit.ProcessCmdline(pid)
	if err != nil {
		t.Errorf("read %s argv (pid %d): %v", what, pid, err)
		return
	}
	s.text(t, what+" argv", strings.Join(argv, "\x00"))
	if !environ {
		return
	}
	env, err := testkit.ProcessEnviron(pid)
	if err != nil {
		t.Errorf("read %s environment (pid %d): %v", what, pid, err)
		return
	}
	s.text(t, what+" environment", strings.Join(env, "\x00"))
}

// tree sweeps every regular file under root except the paths in skip
// (compared with os.SameFile). A file removed while the walk runs is
// skipped.
func (s *neverExposedSweep) tree(t *testing.T, what, root string, skip ...string) {
	t.Helper()
	var skipInfo []os.FileInfo
	for _, p := range skip {
		if fi, err := os.Stat(p); err == nil {
			skipInfo = append(skipInfo, fi)
		}
	}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		for _, sk := range skipInfo {
			if os.SameFile(fi, sk) {
				return nil
			}
		}
		data, err := os.ReadFile(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		rel, _ := filepath.Rel(root, path)
		s.bytes(t, what+" file "+rel, data)
		return nil
	})
	if err != nil {
		t.Errorf("walk %s: %v", what, err)
	}
}

// columns sweeps every field of row (one typed log row; each field is
// one column) on its own.
func (s *neverExposedSweep) columns(t *testing.T, where string, row any) {
	t.Helper()
	v := reflect.ValueOf(row)
	for i := 0; i < v.NumField(); i++ {
		field := v.Type().Field(i).Name
		data := fmt.Sprint(v.Field(i).Interface())
		if field == "Text" || field == "TopicParamsJSON" {
			if e, ok := row.(testkit.QueryLogEntry); ok && e.Operation.Valid {
				allowed := s.topicLogAllowedParams
				if field == "Text" {
					allowed = s.topicLogAllowedText
				}
				values := slices.Clone(s.values)
				values = slices.DeleteFunc(values, func(value testkit.TestSecret) bool {
					return slices.ContainsFunc(allowed, func(allowed testkit.TestSecret) bool { return value.Reveal() == allowed.Reveal() })
				})
				testkit.AssertNoSecrets(t, where+" column "+field, []byte(data), values...)
				s.locations.Add(1)
				continue
			}
		}
		s.text(t, where+" column "+field, data)
	}
}

// logTables sweeps every column of every query_log, query_results and
// invocation_log row in stateDir and returns the row counts. Each database
// read has its own bound.
func (s *neverExposedSweep) logTables(t *testing.T, ctx context.Context, stateDir string) (queries, refused, results, invocations int) {
	t.Helper()
	readCtx, cancel := context.WithTimeout(ctx, topicStepTimeout)
	rows, err := testkit.ReadQueryLogStateDir(readCtx, stateDir)
	cancel()
	if err != nil {
		t.Fatalf("read query_log: %v", err)
	}
	for _, row := range rows {
		s.columns(t, fmt.Sprintf("query_log row %d", row.ID), row)
		if row.Refused {
			refused++
		}
		readCtx, cancel := context.WithTimeout(ctx, topicStepTimeout)
		res, err := testkit.ReadQueryResultsStateDir(readCtx, stateDir, row.ID)
		cancel()
		if err != nil {
			t.Fatalf("read query_results of query_log row %d: %v", row.ID, err)
		}
		for i, r := range res {
			s.columns(t, fmt.Sprintf("query_results row %d of query_log row %d", i+1, row.ID), r)
		}
		results += len(res)
	}
	readCtx, cancel = context.WithTimeout(ctx, topicStepTimeout)
	inv, err := testkit.ReadInvocationLogStateDir(readCtx, stateDir)
	cancel()
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	for _, row := range inv {
		s.columns(t, fmt.Sprintf("invocation_log row %d", row.ID), row)
	}
	return len(rows), refused, results, len(inv)
}

// invocationRows counts stateDir's invocation_log rows.
func invocationRows(t *testing.T, ctx context.Context, stateDir string) int {
	t.Helper()
	rows, err := testkit.ReadInvocationLogStateDir(ctx, stateDir)
	if err != nil {
		t.Fatalf("read invocation_log: %v", err)
	}
	return len(rows)
}

// Fetch joins the existing sweep with its raw CLI outcome and complete MCP
// result, including unknown fields and JSON-escaped strings before conversion.
func sweepFetch(t *testing.T, sw *neverExposedSweep, d *testkit.MatrixDeployment, surface string, req testkit.FetchRequest) testkit.FetchResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testkit.SurfaceCallTimeout)
	defer cancel()
	var r testkit.FetchResult
	var err error
	if surface == testkit.StatusSurfaceCLI {
		r, err = testkit.RunCLIFetch(ctx, d.CLI, req)
	} else {
		var session *testkit.MCPCallerSession
		session, err = testkit.DialMCPHTTPCaller(ctx, d.Serve.MCPURL, req.Caller)
		if err == nil {
			defer session.Close()
			var raw json.RawMessage
			raw, err = testkit.CallMCPToolRaw(ctx, d.Serve.MCPURL, session, "recall_fetch", req.MCPArgs())
			if err == nil {
				sw.bytes(t, "fetch complete MCP wire result", raw)
				// Decode every field, including unknown fields, so escaped
				// strings are swept too; retain all numeric tokens unchanged.
				var decoded any
				decoder := json.NewDecoder(bytes.NewReader(raw))
				decoder.UseNumber()
				if err := decoder.Decode(&decoded); err != nil {
					t.Fatal("decode fetch complete MCP result for secret sweep")
				}
				sw.json(t, "fetch complete MCP result", decoded)
				r, err = testkit.FetchResultFromMCP(raw)
			}
		}
	}
	if err != nil {
		sw.text(t, "fetch runner failure", err.Error())
		t.Fatal("fetch runner failed (text swept)")
	}
	sw.bytes(t, "fetch stdout/text", r.Output)
	sw.text(t, "fetch stderr/error", r.ErrText)
	if testkit.CountSecretMatches(append(slices.Clone(r.Output), r.ErrText...), sw.values...) != 0 {
		t.FailNow()
	}
	if token := r.NextCursor(); token != "" {
		sw.text(t, "fetch cursor token", token)
		payload, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil {
			t.Fatal("fetch cursor base64 failed")
		}
		sw.bytes(t, "fetch cursor wire payload", payload)
		c, err := core.DecodeFetchCursor(token)
		if err != nil {
			t.Fatal("fetch cursor decode failed")
		}
		sw.json(t, "fetch decoded cursor", c)
	}
	return r
}

func driveFetch(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment, ids []int64) {
	t.Helper()
	before := fetchLogs(t, d.StateDir)
	inv := invocationRows(t, t.Context(), d.StateDir)
	callers := []neverExposedCaller{
		{name: "admin", caller: d.Admin(), accepted: true},
		{name: "accepted bot", caller: d.Caller(testkit.RosterBotFresh), accepted: true},
		{name: "no declaration"},
		{name: "deployment wrong secret", caller: d.WrongSecret()},
	}
	callers = append(callers, neverExposedCallers(v, v.admin, false)...)
	issued := sweepFetch(t, sw, d, testkit.StatusSurfaceMCP, testkit.FetchRequest{IDs: &ids, Caller: d.Admin()})
	matrixFetchCursor(t, issued, ids)
	for _, c := range callers {
		t.Run(c.name, func(t *testing.T) {
			for _, surface := range matrixSurfaces {
				requests := []testkit.FetchRequest{{IDs: &ids, Caller: c.caller}}
				if !c.accepted {
					// Refused calls have no successful suffix: keep both forms.
					requests = append(requests, testkit.FetchRequest{Cursor: issued.NextCursor(), Caller: c.caller})
				}
				for _, req := range requests {
					r := sweepFetch(t, sw, d, surface, req)
					if c.accepted {
						p := requireMatrixFetch(t, r)
						if len(p.Messages) == 0 || p.Messages[0].ItemID != ids[0] {
							t.Error("accepted fetch has no visible head")
						}
						// Each fresh chain must continue successfully; sweep it once
						// through the terminal page, including every cursor.
						matrixFetchCursor(t, r, ids)
						for page := 1; r.NextCursor() != ""; page++ {
							if page > posterMaxChainPages {
								t.Fatal("fetch sweep chain did not terminate")
							}
							r = sweepFetch(t, sw, d, surface, testkit.FetchRequest{Cursor: r.NextCursor(), Caller: c.caller})
							p = requireMatrixFetch(t, r)
						}
						if p.HasMore {
							t.Error("terminal fetch sweep page still has more")
						}
					} else {
						want := core.RefusalCallerNotRecognized
						if c.caller.IsZero() {
							want = core.RefusalCallerIdentityMissing
						}
						assertMatrixFetchRefusal(t, r, want)
					}
				}
				if c.name == "accepted bot" {
					// Present the admin's cursor under the bot on each surface.
					// Its remaining suffix was already swept by the fresh walk.
					r := sweepFetch(t, sw, d, surface, testkit.FetchRequest{Cursor: issued.NextCursor(), Caller: c.caller})
					p := requireMatrixFetch(t, r)
					if len(p.Messages) == 0 || p.Messages[0].ItemID != ids[0] {
						t.Error("foreign-caller fetch continuation has no visible head")
					}
				}
			}
		})
	}
	assertFetchLogsUnchanged(t, d, before, inv)
	// Cursor failures still write no row, while argument validation rejects
	// before caller gating and gives the durable sweep real raw-input columns.
	for _, c := range callers {
		for _, surface := range matrixSurfaces {
			bad := sweepFetch(t, sw, d, surface, testkit.FetchRequest{Caller: c.caller})
			if !bad.Rejected() {
				t.Error("fetch required-IDs rejection accepted")
			}
		}
	}
	if got := invocationRows(t, t.Context(), d.StateDir); got != inv+2*len(callers) {
		t.Error("fetch rejection sweep has wrong durable row delta")
	}
	for _, surface := range matrixSurfaces {
		r := sweepFetch(t, sw, d, surface, testkit.FetchRequest{Cursor: "bad*cursor", Caller: d.Admin()})
		if !r.Rejected() {
			t.Error("malformed fetch cursor accepted")
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		run := testkit.RunCLIFetch
		if surface == testkit.StatusSurfaceMCP {
			run = testkit.RunMCPFetch
		}
		h := d.CLI
		if surface == testkit.StatusSurfaceMCP {
			h = d.Serve
		}
		_, err := run(ctx, h, testkit.FetchRequest{IDs: &ids, Caller: d.Admin()})
		sw.runnerErr(t, "cancelled fetch runner", err)
	}
	if got := invocationRows(t, t.Context(), d.StateDir); got != inv+2*len(callers) {
		t.Error("fetch cursor/runner failure wrote invocation_log")
	}
	if !reflect.DeepEqual(fetchLogs(t, d.StateDir), before) {
		t.Error("fetch sweep changed query log tables")
	}
}

// positiveControl requires path to hold want: proof that the matcher
// sees the value where it legitimately is.
func positiveControl(t *testing.T, what, path string, want testkit.TestSecret) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", what, err)
	}
	if n := testkit.CountSecretMatches(data, want); n == 0 {
		t.Fatalf("positive control: %s holds no match for its own secret; the sweep would be vacuous", what)
	}
}

// neverExposedResultText is the text content of an MCP tool result.
func neverExposedResultText(res *sdk.CallToolResult) string {
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*sdk.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}

// neverExposedCaller is one declaration a battery drives.
type neverExposedCaller struct {
	name     string
	caller   testkit.SurfaceCaller
	accepted bool
}

// neverExposedCallers declares every value of v: each through the named
// variable, and the wrong secret and the unknown ID also as literals
// (never an admin secret on argv). Only fileSecret, when admin is
// enabled, is accepted.
func neverExposedCallers(v neverExposedValues, fileSecret testkit.TestSecret, adminEnabled bool) []neverExposedCaller {
	named := []struct {
		name  string
		value testkit.TestSecret
	}{
		{"present file's secret", v.admin},
		{"insecure file's secret", v.insecure},
		{"rejected file's secret", v.rejected},
		{"wrong secret", v.wrong},
		{"unknown ID", v.unknown},
	}
	var out []neverExposedCaller
	for _, n := range named {
		out = append(out, neverExposedCaller{
			name:     n.name + " via named variable",
			caller:   testkit.CallerEnv(v.callerVar, n.value.Reveal()),
			accepted: adminEnabled && n.value.Reveal() == fileSecret.Reveal(),
		})
	}
	return append(out,
		neverExposedCaller{name: "wrong secret literal", caller: testkit.CallerLiteral(v.wrong.Reveal())},
		neverExposedCaller{name: "unknown ID literal", caller: testkit.CallerLiteral(v.unknown.Reveal())},
	)
}

// neverExposedBrowse is the browse request every battery reads: one
// corpus channel, one item per page, so an accepted read has a cursor.
func neverExposedBrowse() testkit.SurfaceRequest {
	return testkit.SurfaceRequest{
		Mode:   string(coretype.RetrievalModeBrowse),
		Source: testkit.SourceSlackfake,
		Scope:  testkit.ChannelSecTriageRing,
		K:      ptr(1),
	}
}

// neverExposedLexical is a ranked fresh read (logged with its text).
func neverExposedLexical() testkit.SurfaceRequest {
	return testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: deploymentRefusalQueryText}
}

// checkCLIOutcome sweeps a CLI outcome and checks it was accepted or
// refused with "caller not recognized".
func checkCLIOutcome(t *testing.T, sw *neverExposedSweep, where string, out testkit.CLIOutcome, err error, accepted bool) {
	t.Helper()
	checkCLIOutcomeRefusedWith(t, sw, where, out, err, accepted, core.RefusalCallerNotRecognized)
}

// checkCLIOutcomeRefusedWith is checkCLIOutcome with refusal as the
// refusal text: annotate's, admin only, is "admin caller
// required".
func checkCLIOutcomeRefusedWith(t *testing.T, sw *neverExposedSweep, where string, out testkit.CLIOutcome, err error, accepted bool, refusal string) {
	t.Helper()
	sw.text(t, where+" stdout", out.Stdout)
	sw.text(t, where+" stderr", out.Stderr)
	if err != nil {
		sw.text(t, where+" runner error", err.Error())
		t.Fatalf("%s: runner failed; output and error swept", where)
	}
	switch {
	case accepted && (out.ExitCode != 0 || out.Stdout == ""):
		t.Errorf("%s: exit %d, stdout %d bytes; want accepted (the stderr is swept, not shown)", where, out.ExitCode, len(out.Stdout))
	case !accepted && (out.ExitCode == 0 || !strings.Contains(out.Stderr, refusal)):
		t.Errorf("%s: exit %d; want refused with %q", where, out.ExitCode, refusal)
	}
}

// checkMCPResult sweeps an MCP result and checks it was accepted or
// refused with "caller not recognized".
func checkMCPResult(t *testing.T, sw *neverExposedSweep, where string, res *sdk.CallToolResult, err error, accepted bool) {
	t.Helper()
	checkMCPResultRefusedWith(t, sw, where, res, err, accepted, core.RefusalCallerNotRecognized)
}

// checkMCPResultRefusedWith is checkMCPResult with refusal as the
// refusal text.
func checkMCPResultRefusedWith(t *testing.T, sw *neverExposedSweep, where string, res *sdk.CallToolResult, err error, accepted bool, refusal string) {
	t.Helper()
	sw.json(t, where+" result", res)
	if err != nil {
		sw.text(t, where+" runner error", err.Error())
		t.Fatalf("%s: runner failed; output and error swept", where)
	}
	text := neverExposedResultText(res)
	switch {
	case accepted && res.IsError:
		t.Errorf("%s: tool error; want accepted", where)
	case !accepted && (!res.IsError || !strings.Contains(text, refusal)):
		t.Errorf("%s: is_error %v; want refused with %q", where, res.IsError, refusal)
	}
}

// neverExposedDeployment is one serve under one secrets file.
type neverExposedDeployment struct {
	srv          *testkit.ServeHarness
	fileSecret   testkit.TestSecret
	adminEnabled bool
	adminState   string
	target       testkit.RefusalAnnotate
}

// driveBattery runs every operation of the file comment's battery
// against d on both surfaces and sweeps every output as it comes back.
// Each subtest takes its own context once it runs (neverExposedContext).
func driveBattery(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d neverExposedDeployment) {
	t.Helper()
	srv := d.srv
	callers := neverExposedCallers(v, d.fileSecret, d.adminEnabled)

	// The callers run in parallel against the one serve: each reads and
	// writes only its own outputs, and at most one caller is accepted, so
	// only it annotates and continues a cursor. The group returns when
	// every caller has finished, before the flag rejections count their
	// own invocation_log rows.
	t.Run("reads and annotate", func(t *testing.T) {
		for _, c := range callers {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				driveCaller(t, neverExposedContext(t), sw, v, d, c)
			})
		}
	})

	t.Run("one session, header changes between calls", func(t *testing.T) {
		ctx := neverExposedContext(t)
		admin := testkit.CallerEnv(v.callerVar, d.fileSecret.Reveal())
		session, err := testkit.DialMCPHTTPCaller(ctx, srv.MCPURL, admin)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = session.Close() }()
		for _, step := range []struct {
			name     string
			caller   testkit.SurfaceCaller
			accepted bool
		}{
			{"file secret", admin, d.adminEnabled},
			{"unknown ID", testkit.CallerLiteral(v.unknown.Reveal()), false},
			{"wrong secret", testkit.CallerEnv(v.callerVar, v.wrong.Reveal()), false},
		} {
			session.SetCaller(step.caller)
			res, err := session.CallQuery(ctx, neverExposedLexical())
			checkMCPResult(t, sw, "session call, "+step.name, res, err, step.accepted)
		}
		session.SetCaller(testkit.SurfaceCaller{})
		res, err := session.CallQuery(ctx, neverExposedLexical())
		if err != nil {
			t.Fatalf("session call, header cleared: %v", err)
		}
		sw.json(t, "session call, header cleared", res)
	})

	t.Run("flag rejections with run-time values", func(t *testing.T) {
		ctx := neverExposedContext(t)
		// The declaration flags themselves are the subject here, and no
		// runner can carry two declarations or declare on serve, so the
		// argv is built by hand. The secret is only ever in the named
		// variable; the literal is the unknown ID. The port is picked as
		// every serve's is (testkit.PickServePort) but never bound:
		// serve refuses before it starts.
		port, err := testkit.PickServePort()
		if err != nil {
			t.Fatalf("pick port: %v", err)
		}
		// SpawnStandaloneCLI passes --state-dir srv.StateDir, so every
		// rejection's invocation_log row, an unknown command's included,
		// lands in this deployment's state directory (counted below).
		env := append(append([]string(nil), srv.Env...),
			v.callerVar+"="+d.fileSecret.Reveal())
		rejections := []struct {
			name string
			args []string
		}{
			{"both flags", []string{"--principal", v.unknown.Reveal(), "--principal-env", v.callerVar, "query", "--json", deploymentRefusalQueryText}},
			{"serve --principal", []string{"serve", "--principal", v.unknown.Reveal(), "--mcp-port", strconv.Itoa(port)}},
			{"serve --principal-env", []string{"serve", "--principal-env", v.callerVar, "--mcp-port", strconv.Itoa(port)}},
			// Parse rejections (cobra's error and usage output) with a
			// declared literal.
			{"unknown command", []string{"--principal", v.unknown.Reveal(), "never-exposed-no-such-command"}},
			{"unknown flag", []string{"query", "--principal=" + v.unknown.Reveal(), "--never-exposed-no-such-flag"}},
			{"bad flag value", []string{"--principal-env", v.callerVar, "query", "--k", "not-a-number"}},
		}
		before := invocationRows(t, ctx, srv.StateDir)
		for _, rc := range rejections {
			rctx, cancel := context.WithTimeout(ctx, neverExposedRejectionTimeout)
			code, out, err := testkit.SpawnStandaloneCLI(rctx, srv.StateDir, env, rc.args...)
			cancel()
			if err != nil {
				t.Fatalf("%s: %v", rc.name, err)
			}
			sw.bytes(t, rc.name+" output", out)
			if code == 0 {
				t.Errorf("%s exited 0; want a rejection", rc.name)
			}
		}
		// Each rejection wrote its row here (so the table sweep sees it),
		// not into a state directory resolved elsewhere.
		if got := invocationRows(t, ctx, srv.StateDir) - before; got != len(rejections) {
			t.Errorf("the flag rejections wrote %d invocation_log rows in the state directory; want %d", got, len(rejections))
		}
	})

	t.Run("status on both surfaces", func(t *testing.T) {
		ctx := neverExposedContext(t)
		// Each surface on its own: the connector instance's health may
		// change between the two reads, so no field-by-field comparison.
		cliStatus, err := testkit.RunCLIStatus(ctx, srv)
		if err != nil {
			t.Fatalf("CLI status: %v", err)
		}
		assertAdminSecretState(t, testkit.StatusSurfaceCLI, cliStatus, d.adminState)
		mcpStatus, err := testkit.RunMCPStatus(ctx, srv)
		if err != nil {
			t.Fatalf("MCP status: %v", err)
		}
		assertAdminSecretState(t, testkit.StatusSurfaceMCP, mcpStatus, d.adminState)
		for _, c := range []neverExposedCaller{
			{name: "no declaration"},
			{name: "file secret via named variable", caller: testkit.CallerEnv(v.callerVar, d.fileSecret.Reveal())},
			{name: "unknown ID literal", caller: testkit.CallerLiteral(v.unknown.Reveal())},
		} {
			for _, asJSON := range []bool{true, false} {
				out, err := testkit.RunCLIStatusOutputCaller(ctx, srv, asJSON, c.caller)
				if err != nil {
					sw.text(t, "CLI status runner error", err.Error())
					t.Fatalf("CLI status (%s, json %v): %v", c.name, asJSON, err)
				}
				sw.bytes(t, fmt.Sprintf("CLI status (%s, json %v)", c.name, asJSON), out)
			}
			text, err := testkit.RunMCPStatusTextCaller(ctx, srv, c.caller)
			if err != nil {
				sw.text(t, "MCP status runner error", err.Error())
				t.Fatalf("MCP status (%s): %v", c.name, err)
			}
			sw.text(t, "MCP status ("+c.name+")", text)
		}
		for _, args := range [][]string{{"status"}, {"status", "--json"}} {
			code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, srv.Env, args...)
			if err != nil || code != 0 {
				t.Fatalf("recall %s: exit %d, err %v", strings.Join(args, " "), code, err)
			}
			sw.bytes(t, "CLI "+strings.Join(args, " ")+" stdout and stderr", out)
		}
	})
}

// driveCaller runs the battery's reads, annotate, refusal texts and k=0
// rejection for one declaration c against d on both surfaces.
func driveCaller(t *testing.T, ctx context.Context, sw *neverExposedSweep, v neverExposedValues, d neverExposedDeployment, c neverExposedCaller) {
	t.Helper()
	srv := d.srv
	for _, op := range []struct {
		name string
		req  testkit.SurfaceRequest
	}{{"browse", neverExposedBrowse()}, {"lexical", neverExposedLexical()}} {
		req := op.req
		req.Caller = c.caller
		out, err := testkit.RunCLIQueryOutcome(ctx, srv, req)
		checkCLIOutcome(t, sw, "CLI "+op.name, out, err, c.accepted)
		res, err := testkit.RunMCPQueryResult(ctx, srv, req)
		checkMCPResult(t, sw, "MCP "+op.name, res, err, c.accepted)

		if op.name == "browse" && c.accepted {
			driveContinuations(t, ctx, sw, v, srv, out, c.caller)
		}
	}
	// Annotate is admin only: every caller but admin is refused
	// with "admin caller required".
	out, err := testkit.RunCLIAnnotateOutcome(ctx, srv, d.target, c.caller)
	checkCLIOutcomeRefusedWith(t, sw, "CLI annotate", out, err, c.accepted, core.RefusalAdminCallerRequired)
	res, err := testkit.RunMCPAnnotateResult(ctx, srv, d.target, c.caller)
	checkMCPResultRefusedWith(t, sw, "MCP annotate", res, err, c.accepted, core.RefusalAdminCallerRequired)

	if !c.accepted {
		// The runners' own failure texts quote the refusal.
		req := neverExposedLexical()
		req.Caller = c.caller
		_, err := testkit.RunCLI(ctx, srv, req)
		sw.runnerErr(t, "RunCLI failure text", err)
		_, err = testkit.RunMCP(ctx, srv, req)
		sw.runnerErr(t, "RunMCP failure text", err)
	}

	// A validation rejection with the caller declared writes an
	// invocation_log row (or is refused at the gate first).
	bad := neverExposedLexical()
	bad.K = ptr(0)
	bad.Caller = c.caller
	out, err = testkit.RunCLIQueryOutcome(ctx, srv, bad)
	if err != nil {
		t.Fatalf("CLI k=0: %v", err)
	}
	sw.text(t, "CLI k=0 stdout", out.Stdout)
	sw.text(t, "CLI k=0 stderr", out.Stderr)
	if out.ExitCode == 0 {
		t.Errorf("CLI k=0 exited 0; want a rejection")
	}
	res, err = testkit.RunMCPQueryResult(ctx, srv, bad)
	if err != nil {
		t.Fatalf("MCP k=0: %v", err)
	}
	sw.json(t, "MCP k=0 result", res)
}

// driveContinuations continues an accepted browse page with the same
// caller (accepted) and with the unknown ID (refused).
func driveContinuations(t *testing.T, ctx context.Context, sw *neverExposedSweep, v neverExposedValues, srv *testkit.ServeHarness, first testkit.CLIOutcome, caller testkit.SurfaceCaller) {
	t.Helper()
	var page core.Page
	if err := json.Unmarshal([]byte(first.Stdout), &page); err != nil {
		t.Fatalf("decode accepted browse page: %v", err)
	}
	if len(page.Results) == 0 || page.NextCursor == nil || *page.NextCursor == "" {
		t.Fatalf("accepted browse page: %d results, cursor %v; want results and a cursor", len(page.Results), page.NextCursor != nil)
	}
	for _, c := range []neverExposedCaller{
		{name: "continuation, same caller", caller: caller, accepted: true},
		{name: "continuation, unknown ID", caller: testkit.CallerLiteral(v.unknown.Reveal())},
	} {
		req := testkit.SurfaceRequest{Cursor: *page.NextCursor, Caller: c.caller}
		out, err := testkit.RunCLIQueryOutcome(ctx, srv, req)
		checkCLIOutcome(t, sw, "CLI "+c.name, out, err, c.accepted)
		res, err := testkit.RunMCPQueryResult(ctx, srv, req)
		checkMCPResult(t, sw, "MCP "+c.name, res, err, c.accepted)
	}
}

// neverExposedLookupReads are the poster lookup reads of the sweep over
// the twin set: a fuzzy lookup, its k=1 chain (two pages, the
// continuation declaring the same caller), an exact lookup and a k=0
// rejection.
func neverExposedLookupReads() []posterOpenRead {
	fuzzy, exact, one, zero, yes := testkit.NameLookupQueryMycc, testkit.NameLookupMyccTargetName, 1, 0, true
	return []posterOpenRead{
		{"lookup", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &fuzzy}},
		{"lookup chain", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &fuzzy, K: &one}},
		{"lookup exact", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &exact, Exact: &yes}},
		{"lookup k=0", testkit.PosterRequest{Op: testkit.PosterOpLookup, Name: &fuzzy, K: &zero}},
	}
}

// sweepPosterReads runs reads on surface of srv declaring caller,
// following each read's cursor chain with the same declaration,
// sweeping every output, error text and runner error before anything
// can print it, and returns each result keyed "<read> page <n>".
func sweepPosterReads(t *testing.T, ctx context.Context, sw *neverExposedSweep, srv *testkit.ServeHarness, reads []posterOpenRead, surface, label string, caller testkit.SurfaceCaller) map[string]testkit.PosterResult {
	t.Helper()
	run := testkit.RunCLIPosterCaller
	if surface == testkit.StatusSurfaceMCP {
		run = testkit.RunMCPPosterCaller
	}
	out := map[string]testkit.PosterResult{}
	for _, rd := range reads {
		req := rd.req
		for page := 1; ; page++ {
			key := fmt.Sprintf("%s page %d", rd.name, page)
			where := fmt.Sprintf("%s %s (%s)", surface, key, label)
			if page > posterMaxChainPages {
				t.Fatalf("%s: chain did not end within %d pages", where, posterMaxChainPages)
			}
			r, err := run(ctx, srv, req, caller)
			if err != nil {
				sw.text(t, where+" runner error", err.Error())
				t.Fatalf("%s: runner failed (its text is swept, not shown)", where)
			}
			sw.bytes(t, where+" output", r.Output)
			sw.text(t, where+" error text", r.ErrText)
			if testkit.CountSecretMatches(append(slices.Clone(r.Output), r.ErrText...), sw.values...) > 0 {
				// Reported by the sweep; stop before a later check prints it.
				t.FailNow()
			}
			out[key] = r
			if r.NextCursor() == "" {
				break
			}
			req = testkit.PosterRequest{Op: rd.req.Op, Cursor: r.NextCursor()}
		}
	}
	return out
}

// driveLookup runs the lookup reads on both surfaces of srv with no
// declaration, checks that baseline (the twin set's IDs, the k=0
// rejection), then runs them with every declaration of v and requires
// each declared read to equal the undeclared one on its surface: poster
// records are open, whatever the declaration. Each k=0 rejection must
// write an invocation_log row, so the table sweep sees each declared
// invocation's recorded input. The undeclared reads, each declaration
// and the final count each take their own context once they run
// (neverExposedContext).
func driveLookup(t *testing.T, sw *neverExposedSweep, v neverExposedValues, srv *testkit.ServeHarness) {
	t.Helper()
	ctx := neverExposedContext(t)
	surfaces := []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}
	callers := neverExposedCallers(v, v.admin, true)
	invBefore := invocationRows(t, ctx, srv.StateDir)

	baseline := map[string]map[string]testkit.PosterResult{}
	for _, surface := range surfaces {
		baseline[surface] = sweepPosterReads(t, ctx, sw, srv, neverExposedLookupReads(), surface, "no declaration", testkit.SurfaceCaller{})
		want := map[string][]string{
			"lookup page 1":       {testkit.NameLookupMyccTargetID, testkit.NameLookupMyccTwinID},
			"lookup chain page 1": {testkit.NameLookupMyccTargetID},
			"lookup chain page 2": {testkit.NameLookupMyccTwinID},
			"lookup exact page 1": {testkit.NameLookupMyccTargetID},
		}
		for key, ids := range want {
			if p := baseline[surface][key].LookupPage; p == nil || !slices.Equal(lookupPageIDs(p), ids) {
				t.Fatalf("undeclared %s %s = %s%s; want IDs %q", surface, key, baseline[surface][key].Output, baseline[surface][key].ErrText, ids)
			}
		}
		if r := baseline[surface]["lookup k=0 page 1"]; !r.Rejected() {
			t.Fatalf("undeclared %s lookup k=0 = %s; want a rejection", surface, r.Output)
		}
	}

	// The declarations run in parallel against the one serve (baseline is
	// read-only from here); the group returns when every one has finished,
	// before the invocation_log count.
	t.Run("declared", func(t *testing.T) {
		for _, c := range callers {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				ctx := neverExposedContext(t)
				for _, surface := range surfaces {
					got := sweepPosterReads(t, ctx, sw, srv, neverExposedLookupReads(), surface, c.name, c.caller)
					if !slices.Equal(slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(baseline[surface]))) {
						t.Errorf("%s (%s) reads %q; undeclared reads %q", surface, c.name,
							slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(baseline[surface])))
						continue
					}
					for key, r := range got {
						// Both results were swept above, so the checker's text
						// holds no value of the test.
						if err := testkit.CheckPosterEquivalence(map[string]testkit.PosterResult{
							"undeclared": baseline[surface][key], c.name: r,
						}); err != nil {
							t.Errorf("%s %s: %v", surface, key, err)
						}
					}
				}
			})
		}
	})

	// One k=0 rejection on each surface with no declaration and per
	// declaration; every other read succeeds and writes no row.
	if got, want := invocationRows(t, neverExposedContext(t), srv.StateDir)-invBefore, len(surfaces)*(1+len(callers)); got != want {
		t.Errorf("the lookup reads wrote %d invocation_log rows; want %d (one per k=0 rejection)", got, want)
	}
}

// neverExposedMembershipReads are the membership reads of the sweep over
// the status fixture: a k=1 chain of each (the continuations declaring
// the same caller) and a k=0 rejection of each.
func neverExposedMembershipReads() []posterOpenRead {
	human, channelOne, one, zero := testkit.JSONLPosterID(testkit.JSONLHuman), testkit.JSONLConversationRef(testkit.JSONLChannelOne), 1, 0
	return []posterOpenRead{
		{"conversations chain", testkit.PosterRequest{Op: testkit.PosterOpConversations, PosterID: human, K: &one}},
		{"conversations k=0", testkit.PosterRequest{Op: testkit.PosterOpConversations, PosterID: human, K: &zero}},
		{"members chain", testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: channelOne, K: &one}},
		{"members k=0", testkit.PosterRequest{Op: testkit.PosterOpMembers, Conversation: channelOne, K: &zero}},
	}
}

// driveMembership runs the membership reads on both surfaces of d with
// no declaration, as d's admin and accepted bot, with d's wrong secret
// and with every declaration of v. Membership is protected, so the
// accepted callers' chains must deliver exactly their scope's entries
// and every other declaration is refused on page 1 (caller identity
// missing undeclared, caller not recognized otherwise). The admin's
// first conversations cursor is also presented declaring v's unknown ID
// (refused). Each k=0 rejection must write an invocation_log row, so the
// table sweep sees each declared invocation's recorded input. Each
// declaration and each invocation_log count bounds its reads with its
// own membershipStepCtx.
func driveMembership(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment) {
	t.Helper()
	type membershipCaller struct {
		neverExposedCaller
		scope testkit.MembershipScope
	}
	callers := []membershipCaller{
		{neverExposedCaller: neverExposedCaller{name: "no declaration"}},
		{neverExposedCaller: neverExposedCaller{name: "deployment's wrong secret literal", caller: d.WrongSecret()}},
	}
	for _, c := range membershipParityCallers(d) {
		callers = append(callers, membershipCaller{neverExposedCaller{name: c.name, caller: c.caller, accepted: true}, c.scope})
	}
	for _, c := range neverExposedCallers(v, v.admin, false) {
		callers = append(callers, membershipCaller{neverExposedCaller: c})
	}
	surfaces := []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}
	reads := neverExposedMembershipReads()
	m := testkit.StatusFixtureMemberships()
	invBefore := invocationRows(t, membershipStepCtx(t), d.StateDir)

	// The declarations run in parallel against the one serve; the group
	// returns when every one has finished, before the invocation_log
	// count.
	t.Run("declarations", func(t *testing.T) {
		for _, c := range callers {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				ctx := membershipStepCtx(t)
				for _, surface := range surfaces {
					got := sweepPosterReads(t, ctx, sw, d.Serve, reads, surface, c.name, c.caller)
					for _, rd := range reads {
						first := got[rd.name+" page 1"]
						if rd.req.K != nil && *rd.req.K == 0 {
							if !first.Rejected() {
								t.Errorf("%s %s accepted; want a rejection", surface, rd.name)
							}
							continue
						}
						if !c.accepted {
							want := core.RefusalCallerNotRecognized
							if c.caller == (testkit.SurfaceCaller{}) {
								want = core.RefusalCallerIdentityMissing
							}
							// Swept above, so the text holds no value of the test.
							if !first.Rejected() || !strings.Contains(first.ErrText, want) {
								t.Errorf("%s %s = %s%s; want refused with %q", surface, rd.name, first.Output, first.ErrText, want)
							}
							continue
						}
						var keys []string
						for page := 1; ; page++ {
							r, ok := got[fmt.Sprintf("%s page %d", rd.name, page)]
							if !ok {
								break
							}
							if r.Rejected() {
								t.Fatalf("%s %s page %d rejected: %s", surface, rd.name, page, r.ErrText)
							}
							keys = append(keys, r.MembershipKeys()...)
						}
						if want := membershipKeysFor(m, rd.req, c.scope); len(want) < 2 || !slices.Equal(keys, want) {
							t.Errorf("%s %s delivered %q; want %q (at least two, so the chain continues)", surface, rd.name, keys, want)
						}
					}
					if c.name != "admin" {
						continue
					}
					cursor := got["conversations chain page 1"].NextCursor()
					if cursor == "" {
						t.Fatalf("%s admin conversations page 1 issued no cursor", surface)
					}
					cont := []posterOpenRead{{"conversations continuation", testkit.PosterRequest{Op: testkit.PosterOpConversations, Cursor: cursor}}}
					r := sweepPosterReads(t, ctx, sw, d.Serve, cont, surface, "unknown ID literal", testkit.CallerLiteral(v.unknown.Reveal()))["conversations continuation page 1"]
					if !r.Rejected() || !strings.Contains(r.ErrText, core.RefusalCallerNotRecognized) {
						t.Errorf("%s admin's cursor declaring the unknown ID = %s%s; want refused with %q", surface, r.Output, r.ErrText, core.RefusalCallerNotRecognized)
					}
				}
			})
		}
	})

	// One k=0 rejection per read, surface and declaration; every other
	// read succeeds or is refused, and writes no row.
	if got, want := invocationRows(t, membershipStepCtx(t), d.StateDir)-invBefore, 2*len(surfaces)*len(callers); got != want {
		t.Errorf("the membership reads wrote %d invocation_log rows; want %d (one per k=0 rejection)", got, want)
	}
}

// driveTopic runs `topic usage` on both surfaces of d: with no
// declaration, as d's admin without and with an owner (owner, a run-time
// poster ID), as d's accepted bot without and with that owner, with d's
// wrong secret, and with every declaration of v, each without and with
// the owner. Each result's output, error text and runner error is swept
// for every value of sw and owner, and the two accepted reads (the admin
// naming the owner, the bot reading its own figures) must succeed, so the
// sweep reads real output too. Then one Topic rejection per surface
// carries the owner as an argument value (the CLI as the flag's value,
// the MCP call as a property of the arguments object next to an unknown
// property): each writes an invocation_log row, which the table sweep
// reads afterwards, and which must not hold the owner.
func driveTopic(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment, owner testkit.TestSecret) {
	t.Helper()
	usage, named := topicUsageReq(), topicOwnerReq(owner.Reveal())
	type topicCaller struct {
		name     string
		caller   testkit.SurfaceCaller
		req      testkit.TopicRequest
		accepted bool
	}
	callers := []topicCaller{
		{"no declaration", testkit.SurfaceCaller{}, usage, false},
		{"admin", d.Admin(), usage, false},
		{"admin naming the owner", d.Admin(), named, true},
		{"accepted bot", d.Caller(testkit.RosterBotFresh), usage, true},
		{"accepted bot naming the owner", d.Caller(testkit.RosterBotFresh), named, false},
		{"deployment's wrong secret", d.WrongSecret(), usage, false},
		{"deployment's wrong secret naming the owner", d.WrongSecret(), named, false},
	}
	for _, c := range neverExposedCallers(v, v.admin, false) {
		callers = append(callers, topicCaller{c.name, c.caller, usage, false}, topicCaller{c.name + " naming the owner", c.caller, named, false})
	}
	sw.values = append(sw.values, owner)
	invBefore := invocationRows(t, topicStepCtx(t), d.StateDir)

	t.Run("topic usage declarations", func(t *testing.T) {
		for _, c := range callers {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				for surface, run := range map[string]func(context.Context, *testkit.ServeHarness, testkit.TopicRequest, testkit.SurfaceCaller) (testkit.TopicResult, error){
					testkit.StatusSurfaceCLI: testkit.RunCLITopic,
					testkit.StatusSurfaceMCP: testkit.RunMCPTopic,
				} {
					where := surface + " topic usage (" + c.name + ")"
					r, err := run(ctx, d.Serve, c.req, c.caller)
					if err != nil {
						sw.text(t, where+" runner error", err.Error())
						t.Fatalf("%s: runner failed (its text is swept, not shown)", where)
					}
					sw.bytes(t, where+" output", r.Output)
					sw.text(t, where+" error text", r.ErrorText)
					if r.Rejected() == c.accepted {
						t.Errorf("%s: rejected %v; want %v", where, r.Rejected(), !c.accepted)
					}
				}
			})
		}
	})

	ctx := t.Context()
	flagName, propName := topicRuntimeValue(t, "f"), topicRuntimeValue(t, "p")
	cli := runRecallCLI(t, d.StateDir, append(testkit.TopicCommand(testkit.TopicOpUsage), testkit.TopicFlag(testkit.TopicParamOwner), owner.Reveal(), "--"+flagName))
	sw.text(t, "topic rejection CLI stdout", cli.stdout)
	sw.text(t, "topic rejection CLI stderr", cli.stderr)
	raw, err := json.Marshal(map[string]any{string(testkit.TopicParamOwner): owner.Reveal(), propName: 1})
	if err != nil {
		t.Fatalf("marshal arguments: %v", err)
	}
	res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpUsage, raw, d.Admin())
	if err != nil {
		sw.text(t, "topic rejection MCP runner error", err.Error())
		t.Fatalf("topic rejection MCP runner failed (its text is swept, not shown)")
	}
	sw.bytes(t, "topic rejection MCP output", res.Output)
	sw.text(t, "topic rejection MCP error text", res.ErrorText)
	if cli.exitCode == 0 || !res.Rejected() {
		t.Errorf("the Topic rejections were accepted: CLI exit %d, MCP rejected %v", cli.exitCode, res.Rejected())
	}
	if got := invocationRows(t, topicStepCtx(t), d.StateDir) - invBefore; got != 2 {
		t.Errorf("the Topic rejections wrote %d invocation_log rows; want 2 (one per surface, the refusals none)", got)
	}
}

// driveTopicAdd runs `topic add` on both surfaces of d and returns the sweep
// it used, which looks for sw's values and for the add calls' own: the value
// texts, the oversized and the malformed-owner texts, and the admin's target
// owners. Those are stored (the value texts, the owners) or sent as values,
// so the state directory's files hold them by design: the returned sweep is
// for the printed and logged locations (the outputs, serve's output, the
// log tables), never the tree. Key text is not swept: a Topic
// query-log row may hold it.
//
// Rows, each on both surfaces: the accepted bot adds (--json, a table, a
// values file and standard input), admin adds naming an owner; refusals at
// tier 4 (a bot's owner, admin without one), tier 5 (an empty value, a
// malformed owner), tier 7 (an oversized value) and tier 9 (an owner at the
// Topic cap); no declaration, d's wrong secret and every declaration of v,
// each without and with the owner; then one tier-1 rejection per surface (a
// CLI parse error, an MCP schema error) carrying a value text, each writing
// an invocation_log row that must not hold it. A refusal never repeats
// what was submitted, and no output, error text or runner error holds a
// swept value.
func driveTopicAdd(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment) *neverExposedSweep {
	t.Helper()
	text := func() testkit.TestSecret { return testkit.NewWrongSecret(t, d.Secrets.AdminSecret) }
	first, second, fromFile, fromStdin, oversized, malformed := text(), text(), text(), text(), text(), text()
	owner := testkit.NewWeakSecret(t, testkit.WeakSecretPosterID)
	capOwner := testkit.NewWeakSecret(t, testkit.WeakSecretPosterID)
	asw := &neverExposedSweep{values: append(slices.Clone(sw.values), first, second, fromFile, fromStdin, oversized, malformed, owner, capOwner)}

	// The cap owner holds as many Topics as the cap allows, so a further
	// add is refused at tier 9.
	full := testkit.TopicUsageBotOne.Usage
	full.TopicsUsed = testkit.TopicsConfigDefaults().MaxTopics
	testkit.SeedTopicUsageStateDir(t, d.StateDir, capOwner.Reveal(), full)

	over := testkit.TopicAddOversizeOfDefaults()
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()
	type addCaller struct {
		name     string
		caller   testkit.SurfaceCaller
		req      testkit.TopicRequest
		accepted bool
		// want is the refusal text, when it is a known one.
		want string
	}
	named := func(o testkit.TestSecret, values ...string) testkit.TopicRequest {
		return topicAddOwnerReq(topicAddKey(t), o.Reveal(), values...)
	}
	plain := func(values ...string) testkit.TopicRequest { return topicAddReq(topicAddKey(t), values...) }
	fileReq := plain()
	fileReq.Input = testkit.TopicInput{Mode: testkit.TopicInputFile, Items: []string{fromFile.Reveal()}}
	stdinReq := plain()
	stdinReq.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: []string{fromStdin.Reveal()}}
	callers := []addCaller{
		{"accepted bot", bot, plain(first.Reveal(), second.Reveal()), true, ""},
		{"accepted bot, a values file", bot, fileReq, true, ""},
		{"accepted bot, standard input", bot, stdinReq, true, ""},
		{"admin naming the owner", admin, named(owner, first.Reveal(), second.Reveal()), true, ""},
		{"tier 4: a bot naming the owner", bot, named(owner, first.Reveal()), false, core.TopicTextAdminCallerRequired},
		{"tier 4: admin without an owner", admin, plain(first.Reveal()), false, core.TopicTextOwnerRequired},
		{"tier 5: an empty value", bot, plain(first.Reveal(), ""), false, core.TopicValueError(1, core.TopicValueEmpty).Error()},
		{"tier 5: a malformed owner", admin, named(malformed, first.Reveal()), false, core.TopicTextOwnerMalformed},
		{"tier 7: an oversized value", bot, plain(oversized.Reveal() + over.Value), false, ""},
		{"tier 9: an owner at the Topic cap", admin, named(capOwner, first.Reveal()), false, core.TopicCapTopicsError(full.TopicsUsed, full.TopicsUsed).Error()},
		{"no declaration", testkit.SurfaceCaller{}, plain(first.Reveal()), false, ""},
		{"deployment's wrong secret", d.WrongSecret(), plain(first.Reveal()), false, ""},
		{"deployment's wrong secret naming the owner", d.WrongSecret(), named(owner, first.Reveal()), false, ""},
	}
	for _, c := range neverExposedCallers(v, v.admin, false) {
		callers = append(callers,
			addCaller{c.name, c.caller, plain(first.Reveal()), false, ""},
			addCaller{c.name + " naming the owner", c.caller, named(owner, first.Reveal()), false, ""})
	}
	invBefore := invocationRows(t, topicStepCtx(t), d.StateDir)

	ctx := t.Context()
	for _, c := range callers {
		for surface, run := range map[string]func(context.Context, *testkit.ServeHarness, testkit.TopicRequest, testkit.SurfaceCaller) (testkit.TopicResult, error){
			testkit.StatusSurfaceCLI: testkit.RunCLITopic,
			testkit.StatusSurfaceMCP: testkit.RunMCPTopic,
		} {
			where := surface + " topic add (" + c.name + ")"
			r, err := run(ctx, d.Serve, c.req, c.caller)
			if err != nil {
				asw.text(t, where+" runner error", err.Error())
				t.Fatalf("%s: runner failed (its text is swept, not shown)", where)
			}
			asw.bytes(t, where+" output", r.Output)
			asw.text(t, where+" error text", r.ErrorText)
			switch {
			case r.Rejected() == c.accepted:
				t.Errorf("%s: rejected %v; want %v (error text swept, not shown)", where, r.Rejected(), !c.accepted)
			case c.accepted && r.Add == nil:
				t.Errorf("%s: no add result", where)
			case c.want != "" && !strings.Contains(r.ErrorText, c.want):
				t.Errorf("%s: refused with a text that is not %q (swept, not shown)", where, c.want)
			}
		}
	}

	// The table a person reads, for the accepted bot.
	table, err := testkit.RunCLITopicTable(ctx, d.Serve, plain(first.Reveal(), second.Reveal()), bot)
	if err != nil {
		asw.text(t, "topic add table runner error", err.Error())
		t.Fatalf("topic add table runner failed (its text is swept, not shown)")
	}
	asw.text(t, "topic add table stdout", table.Stdout)
	asw.text(t, "topic add table stderr", table.Stderr)
	if table.ExitCode != 0 {
		t.Errorf("topic add table: exit %d; want 0", table.ExitCode)
	}

	// The tier-1 rejections, each carrying a value text: a CLI parse error
	// and an MCP schema error. Each writes an invocation_log row.
	flagName, propName := topicRuntimeValue(t, "f"), topicRuntimeValue(t, "p")
	cli := runRecallCLI(t, d.StateDir, append(testkit.TopicCommand(testkit.TopicOpAdd), topicAddKey(t), first.Reveal(), "--"+flagName))
	asw.text(t, "topic add rejection CLI stdout", cli.stdout)
	asw.text(t, "topic add rejection CLI stderr", cli.stderr)
	raw, err := json.Marshal(map[string]any{
		string(testkit.TopicParamKey):    topicAddKey(t),
		string(testkit.TopicParamValues): []string{first.Reveal()},
		propName:                         1,
	})
	if err != nil {
		t.Fatalf("marshal arguments: %v", err)
	}
	res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpAdd, raw, bot)
	if err != nil {
		asw.text(t, "topic add rejection MCP runner error", err.Error())
		t.Fatalf("topic add rejection MCP runner failed (its text is swept, not shown)")
	}
	asw.bytes(t, "topic add rejection MCP output", res.Output)
	asw.text(t, "topic add rejection MCP error text", res.ErrorText)
	if cli.exitCode == 0 || !res.Rejected() {
		t.Errorf("the Topic add rejections were accepted: CLI exit %d, MCP rejected %v", cli.exitCode, res.Rejected())
	}
	if got := invocationRows(t, topicStepCtx(t), d.StateDir) - invBefore; got != 2 {
		t.Errorf("the Topic add rejections wrote %d invocation_log rows; want 2 (one per surface, the refusals none)", got)
	}
	return asw
}

// driveTopicRemoveDelete runs `topic remove` and `topic delete` on both
// surfaces of d and returns the sweep it used, which looks for sw's values and
// for the calls' own: the value texts, the malformed-owner text and the
// admin's target owner. Like driveTopicAdd's, the sweep is for the printed and
// logged locations, never the state directory's tree: the Topics the calls
// make and unmake hold those texts while they exist. A key or value that is a
// run-time secret appears only in the Topic tables themselves.
//
// Rows, each on both surfaces: the accepted bot removes values from a Topic
// of its own and deletes it, admin does both naming an owner (not_stored
// outcomes and state absent read back); refusals at tier 4 (a bot's
// owner, admin without one) and tier 5 (an empty value, a malformed owner);
// no declaration, d's wrong secret and every declaration of v, each without
// and with the owner; a table for each operation; then one tier-1 rejection
// per surface and operation carrying a value text, each writing an
// invocation_log row that must not hold it. A refusal never repeats what was
// submitted, and no output, error text or runner error holds a swept value.
func driveTopicRemoveDelete(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment) *neverExposedSweep {
	t.Helper()
	text := func() testkit.TestSecret { return testkit.NewWrongSecret(t, d.Secrets.AdminSecret) }
	first, second, malformed := text(), text(), text()
	owner := testkit.NewWeakSecret(t, testkit.WeakSecretPosterID)
	rsw := &neverExposedSweep{values: append(slices.Clone(sw.values), first, second, malformed, owner)}
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()
	ctx := t.Context()
	invBefore := invocationRows(t, topicStepCtx(t), d.StateDir)

	runners := map[string]func(context.Context, *testkit.ServeHarness, testkit.TopicRequest, testkit.SurfaceCaller) (testkit.TopicResult, error){
		testkit.StatusSurfaceCLI: testkit.RunCLITopic,
		testkit.StatusSurfaceMCP: testkit.RunMCPTopic,
	}
	// swept runs req on surface and sweeps everything it printed.
	swept := func(where, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicResult {
		t.Helper()
		r, err := runners[surface](ctx, d.Serve, req, c)
		if err != nil {
			rsw.text(t, where+" runner error", err.Error())
			t.Fatalf("%s: runner failed (its text is swept, not shown)", where)
		}
		rsw.bytes(t, where+" output", r.Output)
		rsw.text(t, where+" error text", r.ErrorText)
		return r
	}

	// The accepted calls: a Topic made by an add, then a remove of one value
	// and a delete, for the bot and for admin naming the owner.
	for surface := range runners {
		for _, w := range []struct {
			name   string
			caller testkit.SurfaceCaller
			owner  *string
		}{
			{"accepted bot", bot, nil},
			{"admin naming the owner", admin, testkit.TopicOwnerArg(owner.Reveal())},
		} {
			where := surface + " (" + w.name + ")"
			key := topicAddKey(t)
			if r := swept(where+" topic add", surface, topicNaming(topicAddReq(key, first.Reveal(), second.Reveal()), w.owner), w.caller); r.Rejected() || r.Add == nil {
				t.Fatalf("%s: seeding the Topic failed (error text swept, not shown)", where)
			}
			r := swept(where+" topic remove", surface, topicNaming(topicRemoveReq(key, first.Reveal()), w.owner), w.caller)
			if r.Rejected() || r.Remove == nil || !slices.Equal(r.Remove.Outcomes, testkit.TopicNotStoredOutcomes(1)) {
				t.Errorf("%s: remove: rejected %v, result %+v; want not_stored (error text swept, not shown)", where, r.Rejected(), r.Remove)
			}
			r = swept(where+" topic delete", surface, topicNaming(topicDeleteReq(key), w.owner), w.caller)
			if r.Rejected() || r.Delete == nil || r.Delete.State != core.TopicStateAbsent {
				t.Errorf("%s: delete: rejected %v, result %+v; want state absent (error text swept, not shown)", where, r.Rejected(), r.Delete)
			}
		}
	}

	// The refusals: the same calls by every caller that cannot make them.
	type refusal struct {
		name   string
		caller testkit.SurfaceCaller
		owner  *string
		values []string
		// want is the refusal text, when it is a known one.
		want string
	}
	named := testkit.TopicOwnerArg(owner.Reveal())
	refusals := []refusal{
		{"tier 4: a bot naming the owner", bot, named, []string{first.Reveal()}, core.TopicTextAdminCallerRequired},
		{"tier 4: admin without an owner", admin, nil, []string{first.Reveal()}, core.TopicTextOwnerRequired},
		{"tier 5: an empty value", bot, nil, []string{first.Reveal(), ""}, core.TopicValueError(1, core.TopicValueEmpty).Error()},
		{"tier 5: a malformed owner", admin, testkit.TopicOwnerArg(malformed.Reveal()), []string{first.Reveal()}, core.TopicTextOwnerMalformed},
		{"no declaration", testkit.SurfaceCaller{}, nil, []string{first.Reveal()}, ""},
		{"deployment's wrong secret", d.WrongSecret(), nil, []string{first.Reveal()}, ""},
		{"deployment's wrong secret naming the owner", d.WrongSecret(), named, []string{first.Reveal()}, ""},
	}
	for _, c := range neverExposedCallers(v, v.admin, false) {
		refusals = append(refusals,
			refusal{c.name, c.caller, nil, []string{first.Reveal()}, ""},
			refusal{c.name + " naming the owner", c.caller, named, []string{first.Reveal()}, ""})
	}
	for _, c := range refusals {
		for surface := range runners {
			for _, req := range []testkit.TopicRequest{
				topicNaming(topicRemoveReq(topicAddKey(t), c.values...), c.owner),
				topicNaming(topicDeleteReq(topicAddKey(t)), c.owner),
			} {
				if req.Op == testkit.TopicOpDelete && c.name == "tier 5: an empty value" {
					continue // delete takes no values
				}
				where := surface + " topic " + string(req.Op) + " (" + c.name + ")"
				r := swept(where, surface, req, c.caller)
				switch {
				case !r.Rejected():
					t.Errorf("%s: accepted; want a refusal", where)
				case c.want != "" && !strings.Contains(r.ErrorText, c.want):
					t.Errorf("%s: refused with a text that is not %q (swept, not shown)", where, c.want)
				}
			}
		}
	}

	// The tables a person reads, for the accepted bot.
	for _, op := range []testkit.TopicOp{testkit.TopicOpRemove, testkit.TopicOpDelete} {
		key := topicAddKey(t)
		if r := swept("topic add (seeding the "+string(op)+" table)", testkit.StatusSurfaceCLI, topicAddReq(key, first.Reveal(), second.Reveal()), bot); r.Rejected() {
			t.Fatalf("seeding the %s table's Topic failed (error text swept, not shown)", op)
		}
		req := topicDeleteReq(key)
		if op == testkit.TopicOpRemove {
			req = topicRemoveReq(key, first.Reveal())
		}
		table, err := testkit.RunCLITopicTable(ctx, d.Serve, req, bot)
		if err != nil {
			rsw.text(t, "topic "+string(op)+" table runner error", err.Error())
			t.Fatalf("topic %s table runner failed (its text is swept, not shown)", op)
		}
		rsw.text(t, "topic "+string(op)+" table stdout", table.Stdout)
		rsw.text(t, "topic "+string(op)+" table stderr", table.Stderr)
		if table.ExitCode != 0 {
			t.Errorf("topic %s table: exit %d; want 0", op, table.ExitCode)
		}
	}

	// The tier-1 rejections, each carrying a value text: a CLI parse error
	// and an MCP schema error per operation. Each writes an invocation_log row.
	propName, flagName := topicRuntimeValue(t, "p"), topicRuntimeValue(t, "f")
	for _, op := range []testkit.TopicOp{testkit.TopicOpRemove, testkit.TopicOpDelete} {
		args := append(testkit.TopicCommand(op), topicAddKey(t))
		members := map[string]any{string(testkit.TopicParamKey): topicAddKey(t), propName: 1}
		if op == testkit.TopicOpRemove {
			args = append(args, first.Reveal())
			members[string(testkit.TopicParamValues)] = []string{first.Reveal()}
		}
		cli := runRecallCLI(t, d.StateDir, append(args, "--"+flagName))
		rsw.text(t, "topic "+string(op)+" rejection CLI stdout", cli.stdout)
		rsw.text(t, "topic "+string(op)+" rejection CLI stderr", cli.stderr)
		raw, err := json.Marshal(members)
		if err != nil {
			t.Fatalf("marshal arguments: %v", err)
		}
		res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, op, raw, bot)
		if err != nil {
			rsw.text(t, "topic "+string(op)+" rejection MCP runner error", err.Error())
			t.Fatalf("topic %s rejection MCP runner failed (its text is swept, not shown)", op)
		}
		rsw.bytes(t, "topic "+string(op)+" rejection MCP output", res.Output)
		rsw.text(t, "topic "+string(op)+" rejection MCP error text", res.ErrorText)
		if cli.exitCode == 0 || !res.Rejected() {
			t.Errorf("the Topic %s rejections were accepted: CLI exit %d, MCP rejected %v", op, cli.exitCode, res.Rejected())
		}
	}
	if got := invocationRows(t, topicStepCtx(t), d.StateDir) - invBefore; got != 4 {
		t.Errorf("the Topic remove and delete rejections wrote %d invocation_log rows; want 4 (one per surface and operation, the refusals none)", got)
	}
	return rsw
}

// driveTopicAlias runs `topic alias-add` and `topic alias-remove` on both
// surfaces of d and returns the sweep it used, which looks for sw's values and
// for the calls' own: the run-time alias texts, the malformed-owner text and
// the admin's target owner. Like driveTopicAdd's, the sweep is for the printed
// and logged locations, never the state directory's tree, which holds the
// aliases while they are keys. An alias's text is never echoed: the table, the
// --json result and the MCP result carry positions and outcome words only, a
// refusal a position at most, and the alias log rows hold none.
//
// Rows, each on both surfaces: the accepted bot adds aliases to a Topic of its
// own (set at every supplied position) and removes them (not_set), and admin does both naming an owner, each outcome read back;
// refusals at tier 4 (a bot's owner, admin without one), tier 5 (an empty
// alias, none given, a malformed owner), tier 8 (an alias that is another
// Topic's key, removing every key); no declaration, d's wrong secret and every
// declaration of v, each without and with the owner; a table for each
// operation; then one tier-1 rejection per surface and operation carrying an
// alias text, each writing an invocation_log row that must not hold it.
func driveTopicAlias(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment) *neverExposedSweep {
	t.Helper()
	text := func() testkit.TestSecret { return testkit.NewWrongSecret(t, d.Secrets.AdminSecret) }
	malformed := text()
	owner := testkit.NewWeakSecret(t, testkit.WeakSecretPosterID)
	rsw := &neverExposedSweep{values: append(slices.Clone(sw.values), malformed, owner)}
	// fresh makes n alias texts, swept from now on.
	fresh := func(n int) []string {
		var out []string
		for range n {
			a := text()
			rsw.values = append(rsw.values, a)
			rsw.topicLogAllowedParams = append(rsw.topicLogAllowedParams, a)
			out = append(out, a.Reveal())
		}
		return out
	}
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()
	ctx := t.Context()
	invBefore := invocationRows(t, topicStepCtx(t), d.StateDir)

	runners := map[string]func(context.Context, *testkit.ServeHarness, testkit.TopicRequest, testkit.SurfaceCaller) (testkit.TopicResult, error){
		testkit.StatusSurfaceCLI: testkit.RunCLITopic,
		testkit.StatusSurfaceMCP: testkit.RunMCPTopic,
	}
	swept := func(where, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicResult {
		t.Helper()
		r, err := runners[surface](ctx, d.Serve, req, c)
		if err != nil {
			rsw.text(t, where+" runner error", err.Error())
			t.Fatalf("%s: runner failed (its text is swept, not shown)", where)
		}
		rsw.bytes(t, where+" output", r.Output)
		rsw.text(t, where+" error text", r.ErrorText)
		return r
	}
	add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
	aliasReq := func(op testkit.TopicOp, key string, owner *string, aliases ...string) testkit.TopicRequest {
		return topicNaming(testkit.TopicAliasReq(op, key, aliases...), owner)
	}
	// outcomes reads back the per-position alias states.
	outcomes := func(r testkit.TopicResult) ([]string, bool) {
		switch {
		case r.AliasAdd != nil:
			return r.AliasAdd.Outcomes, true
		case r.AliasRemove != nil:
			return r.AliasRemove.Outcomes, true
		}
		return nil, false
	}

	// The accepted calls.
	for surface := range runners {
		for _, w := range []struct {
			name   string
			caller testkit.SurfaceCaller
			owner  *string
		}{
			{"accepted bot", bot, nil},
			{"admin naming the owner", admin, testkit.TopicOwnerArg(owner.Reveal())},
		} {
			where := surface + " (" + w.name + ")"
			key := topicAddKey(t)
			if r := swept(where+" topic add", surface, topicNaming(topicAddReq(key, testkit.TopicAddValueFirst), w.owner), w.caller); r.Rejected() || r.Add == nil {
				t.Fatalf("%s: seeding the Topic failed (error text swept, not shown)", where)
			}
			a := fresh(3)
			for _, step := range []struct {
				op      testkit.TopicOp
				aliases []string
				want    []string
			}{
				{add, []string{a[0], a[1], a[1]}, []string{core.TopicOutcomeSet, core.TopicOutcomeSet, core.TopicOutcomeSet}},
				{add, []string{a[0], a[2]}, []string{core.TopicOutcomeSet, core.TopicOutcomeSet}},
				{remove, []string{a[0], key, a[2], topicAddKey(t)}, []string{core.TopicOutcomeNotSet, core.TopicOutcomeNotSet, core.TopicOutcomeNotSet, core.TopicOutcomeNotSet}},
			} {
				r := swept(where+" topic "+string(step.op), surface, aliasReq(step.op, key, w.owner, step.aliases...), w.caller)
				got, ok := outcomes(r)
				if r.Rejected() || !ok || !slices.Equal(got, step.want) {
					t.Errorf("%s: %s: rejected %v, outcomes %v; want %v (error text swept, not shown)", where, step.op, r.Rejected(), got, step.want)
				}
			}
		}
	}

	// The refusals: calls by every caller that cannot make them, and the
	// tier 4 to 8 refusals of the accepted callers.
	type refusal struct {
		name    string
		caller  testkit.SurfaceCaller
		owner   *string
		aliases []string
		// want is the refusal text, when it is a known one; whole means the
		// text is the call's own whole error (matched as a suffix).
		want string
	}
	named := testkit.TopicOwnerArg(owner.Reveal())
	a := fresh(1)
	refusals := []refusal{
		{"tier 4: a bot naming the owner", bot, named, a, core.TopicTextAdminCallerRequired},
		{"tier 4: admin without an owner", admin, nil, a, core.TopicTextOwnerRequired},
		{"tier 5: an empty alias", bot, nil, []string{a[0], ""}, testkit.TopicAliasRefusalOfRule(1, testkit.TopicKeyRuleEmpty).Error()},
		{"tier 5: no alias given", bot, nil, []string{}, core.TopicTextAliasesNoneGiven},
		{"tier 5: a malformed owner", admin, testkit.TopicOwnerArg(malformed.Reveal()), a, core.TopicTextOwnerMalformed},
		{"no declaration", testkit.SurfaceCaller{}, nil, a, ""},
		{"deployment's wrong secret", d.WrongSecret(), nil, a, ""},
		{"deployment's wrong secret naming the owner", d.WrongSecret(), named, a, ""},
	}
	for _, c := range neverExposedCallers(v, v.admin, false) {
		refusals = append(refusals,
			refusal{c.name, c.caller, nil, a, ""},
			refusal{c.name + " naming the owner", c.caller, named, a, ""})
	}
	for _, c := range refusals {
		for surface := range runners {
			for _, op := range []testkit.TopicOp{add, remove} {
				where := surface + " topic " + string(op) + " (" + c.name + ")"
				r := swept(where, surface, aliasReq(op, topicAddKey(t), c.owner, c.aliases...), c.caller)
				switch {
				case !r.Rejected():
					t.Errorf("%s: accepted; want a refusal", where)
				case c.want != "" && !strings.Contains(r.ErrorText, c.want):
					t.Errorf("%s: refused with a text that is not %q (swept, not shown)", where, c.want)
				}
			}
		}
	}

	// Tier 8, as the accepted bot: an alias that is another Topic's key, and
	// removing every key of a Topic.
	for surface := range runners {
		where := surface + " (tier 8)"
		first, second := topicAddKey(t), topicAddKey(t)
		for _, k := range []string{first, second} {
			if r := swept(where+" topic add", surface, topicAddReq(k, testkit.TopicAddValueFirst), bot); r.Rejected() {
				t.Fatalf("%s: seeding a Topic failed (error text swept, not shown)", where)
			}
		}
		extra := fresh(1)
		for _, c := range []struct {
			name string
			req  testkit.TopicRequest
			want string
		}{
			{"an alias that is another Topic's key", aliasReq(add, first, nil, extra[0], second), core.TopicAliasConflictError(1).Error()},
			{"removing every key", aliasReq(remove, first, nil, first), core.ErrTopicAliasesLastKey.Error()},
		} {
			r := swept(where+" "+c.name, surface, c.req, bot)
			if !r.Rejected() || !strings.Contains(r.ErrorText, c.want) {
				t.Errorf("%s: %s: rejected %v; want the refusal %q (text swept, not shown)", where, c.name, r.Rejected(), c.want)
			}
		}
	}

	// The tables a person reads, for the accepted bot.
	for _, op := range []testkit.TopicOp{add, remove} {
		key := topicAddKey(t)
		if r := swept("topic add (seeding the "+string(op)+" table)", testkit.StatusSurfaceCLI, topicAddReq(key, testkit.TopicAddValueFirst), bot); r.Rejected() {
			t.Fatalf("seeding the %s table's Topic failed (error text swept, not shown)", op)
		}
		al := fresh(2)
		if op == remove {
			if r := swept("topic alias-add (seeding the table)", testkit.StatusSurfaceCLI, aliasReq(add, key, nil, al...), bot); r.Rejected() {
				t.Fatalf("seeding the alias-remove table's aliases failed (error text swept, not shown)")
			}
		}
		table, err := testkit.RunCLITopicTable(ctx, d.Serve, aliasReq(op, key, nil, al...), bot)
		if err != nil {
			rsw.text(t, "topic "+string(op)+" table runner error", err.Error())
			t.Fatalf("topic %s table runner failed (its text is swept, not shown)", op)
		}
		rsw.text(t, "topic "+string(op)+" table stdout", table.Stdout)
		rsw.text(t, "topic "+string(op)+" table stderr", table.Stderr)
		if table.ExitCode != 0 {
			t.Errorf("topic %s table: exit %d; want 0", op, table.ExitCode)
		}
	}

	// The tier-1 rejections, each carrying an alias text: a CLI parse error
	// and an MCP schema error per operation. Each writes an invocation_log row.
	propName, flagName := topicRuntimeValue(t, "p"), topicRuntimeValue(t, "f")
	for _, op := range []testkit.TopicOp{add, remove} {
		al := fresh(1)
		key := topicAddKey(t)
		args := append(testkit.TopicCommand(op), key, al[0])
		cli := runRecallCLI(t, d.StateDir, append(args, "--"+flagName))
		rsw.text(t, "topic "+string(op)+" rejection CLI stdout", cli.stdout)
		rsw.text(t, "topic "+string(op)+" rejection CLI stderr", cli.stderr)
		raw, err := json.Marshal(map[string]any{
			string(testkit.TopicParamKey):     key,
			string(testkit.TopicParamAliases): al,
			propName:                          1,
		})
		if err != nil {
			t.Fatalf("marshal arguments: %v", err)
		}
		res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, op, raw, bot)
		if err != nil {
			rsw.text(t, "topic "+string(op)+" rejection MCP runner error", err.Error())
			t.Fatalf("topic %s rejection MCP runner failed (its text is swept, not shown)", op)
		}
		rsw.bytes(t, "topic "+string(op)+" rejection MCP output", res.Output)
		rsw.text(t, "topic "+string(op)+" rejection MCP error text", res.ErrorText)
		if cli.exitCode == 0 || !res.Rejected() {
			t.Errorf("the Topic %s rejections were accepted: CLI exit %d, MCP rejected %v", op, cli.exitCode, res.Rejected())
		}
	}
	if got := invocationRows(t, topicStepCtx(t), d.StateDir) - invBefore; got != 4 {
		t.Errorf("the Topic alias rejections wrote %d invocation_log rows; want 4 (one per surface and operation, the refusals none)", got)
	}
	return rsw
}

// driveTopicSearch runs `topic search` on both surfaces of d and returns the
// sweep it used, which looks for sw's values and for the calls' own: the query
// text (a run-time value, so any echo of what was submitted shows) and the
// malformed owner and the admin's target owner. As driveTopicAdd's, the sweep
// is for the printed and logged locations, never the state directory's tree,
// which holds the target owner by design. The accepted reads over the
// placeholder words, under every caller and followed through their cursors,
// are in driveTopicRead.
//
// Rows, each on both surfaces: the accepted bot and admin naming an owner
// search the run-time query text (no hit, so a page that echoed it would
// hold it) and, within the Topic made for each, the stored placeholders'
// shared word (both hits); refusals at
// tier 4 (a bot's owner, admin without one), tier 5 (a malformed owner) and
// tier 6 (the default mode, semantic and hybrid, all carrying the query
// text), no declaration, d's wrong secret and every declaration of v, each
// without and with the owner; a table for an accepted and a refused search;
// then one tier-1 rejection per surface carrying the query text, each writing
// an invocation_log row that must not hold it. No output, error text or
// runner error holds a swept value.
func driveTopicSearch(t *testing.T, sw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment) *neverExposedSweep {
	t.Helper()
	text := func() testkit.TestSecret { return testkit.NewWrongSecret(t, d.Secrets.AdminSecret) }
	query, malformed := text(), text()
	owner := testkit.NewWeakSecret(t, testkit.WeakSecretPosterID)
	ssw := &neverExposedSweep{values: append(slices.Clone(sw.values), query, malformed, owner), topicLogAllowedText: []testkit.TestSecret{query}}
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()
	ctx := t.Context()
	invBefore := invocationRows(t, topicStepCtx(t), d.StateDir)
	lexical := testkit.TopicModeArg(core.TopicSearchModeLexical)
	named := testkit.TopicOwnerArg(owner.Reveal())

	runners := map[string]func(context.Context, *testkit.ServeHarness, testkit.TopicRequest, testkit.SurfaceCaller) (testkit.TopicResult, error){
		testkit.StatusSurfaceCLI: testkit.RunCLITopic,
		testkit.StatusSurfaceMCP: testkit.RunMCPTopic,
	}
	// swept runs req on surface and sweeps everything it printed.
	swept := func(where, surface string, req testkit.TopicRequest, c testkit.SurfaceCaller) testkit.TopicResult {
		t.Helper()
		r, err := runners[surface](ctx, d.Serve, req, c)
		if err != nil {
			ssw.text(t, where+" runner error", err.Error())
			t.Fatalf("%s: runner failed (its text is swept, not shown)", where)
		}
		ssw.bytes(t, where+" output", r.Output)
		ssw.text(t, where+" error text", r.ErrorText)
		return r
	}
	search := func(text string, mode, owner *string) testkit.TopicRequest {
		return testkit.TopicRequest{Op: testkit.TopicOpSearch, Text: testkit.TopicTextArg(text), Mode: mode, Owner: owner}
	}

	// The Topics searched: the bot's, and the one admin makes for the owner.
	key := topicAddKey(t)
	for _, w := range []struct {
		name   string
		caller testkit.SurfaceCaller
		owner  *string
	}{{"accepted bot", bot, nil}, {"admin naming the owner", admin, named}} {
		if r := swept(w.name+" topic add", testkit.StatusSurfaceCLI, topicNaming(topicAddReq(key, testkit.TopicAddValueFirst, testkit.TopicAddValueSecond), w.owner), w.caller); r.Rejected() || r.Add == nil {
			t.Fatalf("%s: seeding the Topic failed (error text swept, not shown)", w.name)
		}
	}

	// The accepted calls.
	for surface := range runners {
		for _, w := range []struct {
			name   string
			caller testkit.SurfaceCaller
			owner  *string
		}{{"accepted bot", bot, nil}, {"admin naming the owner", admin, named}} {
			where := surface + " (" + w.name + ")"
			for _, q := range []struct {
				name string
				text string
				hits int
				in   *string
			}{{"the query text", query.Reveal(), 0, nil}, {"the shared word within the Topic", testkit.TopicAddValueSharedWord(), 2, testkit.TopicKeyArg(key)}} {
				req := search(q.text, lexical, w.owner)
				req.Key = q.in
				r := swept(where+" topic search of "+q.name, surface, req, w.caller)
				if r.Rejected() || r.Search == nil || len(r.Search.Results) != q.hits {
					t.Errorf("%s: search of %s: rejected %v, result %+v; want a page of %d hits (error text swept, not shown)", where, q.name, r.Rejected(), r.Search, q.hits)
				}
			}
		}
	}

	testkit.WaitTopicEmbedded(t, d.StateDir)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for surface := range runners {
			req := search(query.Reveal(), testkit.TopicModeArg(mode), nil)
			page := swept(surface+" "+mode+" JSON", surface, req, bot)
			if page.Rejected() || page.Search == nil || page.Search.NotYetSearchable == nil {
				t.Fatalf("%s missing embedding page", mode)
			}
			// Cursor payloads intentionally carry the query. Use fixture
			// text for this chain, then sweep its decoded binding and fields.
			req = search(testkit.TopicAddValueSharedWord(), testkit.TopicModeArg(mode), nil)
			req.Key = testkit.TopicKeyArg(key)
			req.K = testkit.TopicKArg(1)
			pages := d.TopicPages(t, ctx, req, bot, 0, surface)
			if len(pages) < 2 {
				t.Fatal("secret sweep has no embedding cursor")
			}
			for _, p := range pages {
				ssw.bytes(t, surface+" "+mode+" chain", p.Output)
				ssw.text(t, "embedding error", p.ErrorText)
				if p.NextCursor() != "" {
					ssw.topicCursor(t, surface+" "+mode, testkit.TopicOpSearch, p.NextCursor(), testkit.RosterBotFresh.Poster, readBot)
				}
			}
			table, err := testkit.RunCLITopicTable(ctx, d.CLI, req, bot)
			if err != nil {
				ssw.runnerErr(t, mode+" table", err)
			}
			ssw.text(t, mode+" table stdout", table.Stdout)
			ssw.text(t, mode+" table stderr", table.Stderr)
			if err != nil || table.ExitCode != 0 || !strings.Contains(table.Stdout, "--- not yet searchable: ") {
				t.Fatal("embedding table missing count")
			}
		}
	}

	// The refusals: the same calls by every caller that cannot make them, and
	// every call the mode refuses.
	type refusal struct {
		name   string
		caller testkit.SurfaceCaller
		owner  *string
		mode   *string
		// want is the refusal text, when it is a known one.
		want string
	}
	refusals := []refusal{
		{"tier 4: a bot naming the owner", bot, named, lexical, core.TopicTextAdminCallerRequired},
		{"tier 4: admin without an owner", admin, nil, lexical, core.TopicTextOwnerRequired},
		{"tier 5: a malformed owner", admin, testkit.TopicOwnerArg(malformed.Reveal()), lexical, core.TopicTextOwnerMalformed},
		{"no declaration", testkit.SurfaceCaller{}, nil, lexical, ""},
		{"deployment's wrong secret", d.WrongSecret(), nil, lexical, ""},
		{"deployment's wrong secret naming the owner", d.WrongSecret(), named, lexical, ""},
	}
	for _, c := range neverExposedCallers(v, v.admin, false) {
		refusals = append(refusals,
			refusal{c.name, c.caller, nil, lexical, ""},
			refusal{c.name + " naming the owner", c.caller, named, lexical, ""})
	}
	for _, c := range refusals {
		for surface := range runners {
			where := surface + " topic search (" + c.name + ")"
			r := swept(where, surface, search(query.Reveal(), c.mode, c.owner), c.caller)
			switch {
			case !r.Rejected():
				t.Errorf("%s: accepted; want a refusal", where)
			case c.want != "" && !strings.Contains(r.ErrorText, c.want):
				t.Errorf("%s: refused with a text that is not %q (swept, not shown)", where, c.want)
			}
		}
	}

	// The tables a person reads, accepted and refused, for the bot.
	for _, tb := range []struct {
		name string
		req  testkit.TopicRequest
	}{
		{"accepted", func() testkit.TopicRequest {
			req := search(testkit.TopicAddValueSharedWord(), lexical, nil)
			req.Key = testkit.TopicKeyArg(key)
			return req
		}()},
		{"refused", search(strings.Repeat(query.Reveal(), core.TopicEmbeddingBound/len(query.Reveal())+1), nil, nil)},
	} {
		table, err := testkit.RunCLITopicTable(ctx, d.Serve, tb.req, bot)
		if err != nil {
			ssw.text(t, "topic search "+tb.name+" table runner error", err.Error())
			t.Fatalf("topic search %s table runner failed (its text is swept, not shown)", tb.name)
		}
		ssw.text(t, "topic search "+tb.name+" table stdout", table.Stdout)
		ssw.text(t, "topic search "+tb.name+" table stderr", table.Stderr)
		if (table.ExitCode == 0) != (tb.name == "accepted") {
			t.Errorf("topic search %s table: exit %d", tb.name, table.ExitCode)
		}
	}

	// The tier-1 rejections, each carrying the query text: a CLI parse error
	// and an MCP schema error. Each writes an invocation_log row.
	propName, flagName := topicRuntimeValue(t, "p"), topicRuntimeValue(t, "f")
	cli := runRecallCLI(t, d.StateDir, append(testkit.TopicCommand(testkit.TopicOpSearch), query.Reveal(), "--"+flagName))
	ssw.text(t, "topic search rejection CLI stdout", cli.stdout)
	ssw.text(t, "topic search rejection CLI stderr", cli.stderr)
	raw, err := json.Marshal(map[string]any{string(testkit.TopicParamText): query.Reveal(), propName: 1})
	if err != nil {
		t.Fatalf("marshal arguments: %v", err)
	}
	res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpSearch, raw, bot)
	if err != nil {
		ssw.text(t, "topic search rejection MCP runner error", err.Error())
		t.Fatalf("topic search rejection MCP runner failed (its text is swept, not shown)")
	}
	ssw.bytes(t, "topic search rejection MCP output", res.Output)
	ssw.text(t, "topic search rejection MCP error text", res.ErrorText)
	if cli.exitCode == 0 || !res.Rejected() {
		t.Errorf("the Topic search rejections were accepted: CLI exit %d, MCP rejected %v", cli.exitCode, res.Rejected())
	}
	if got := invocationRows(t, topicStepCtx(t), d.StateDir) - invBefore; got != 2 {
		t.Errorf("the Topic search rejections wrote %d invocation_log rows; want 2 (one per surface, the refusals none)", got)
	}
	return ssw
}

// neverExposedReadPages is how many pages of each accepted read chain the
// topic read sweep follows: the first and one continuation.
const neverExposedReadPages = 2

// neverExposedReadKind is how a read's caller stands to the operation.
type neverExposedReadKind int

const (
	readRefused neverExposedReadKind = iota
	readBot
	readAdmin
	readAdminNamed
)

// topicReadAccepted reports whether a caller of kind (naming an owner or
// not) is accepted for op: get, list and search by the bot's own call and by
// admin naming an owner, owners by admin alone.
func topicReadAccepted(op testkit.TopicOp, kind neverExposedReadKind) bool {
	if op == testkit.TopicOpOwners {
		return kind == readAdmin
	}
	return kind == readBot || kind == readAdminNamed
}

// topicCursor sweeps the token and its decoded payload and requires
// the binding to be the caller's: the owner for the bot, for admin the
// marker alone with, on get and list, the target it named.
func (s *neverExposedSweep) topicCursor(t *testing.T, where string, op testkit.TopicOp, token, target string, kind neverExposedReadKind) {
	t.Helper()
	s.text(t, where+" cursor token", token)
	var payload any
	var binding core.TopicCursorBinding
	var err error
	switch op {
	case testkit.TopicOpGet:
		var c *core.TopicGetCursor
		if c, err = core.DecodeTopicGetCursor(token); err == nil {
			payload, binding = c, c.TopicCursorBinding
		}
	case testkit.TopicOpList:
		var c *core.TopicListCursor
		if c, err = core.DecodeTopicListCursor(token); err == nil {
			payload, binding = c, c.TopicCursorBinding
		}
	case testkit.TopicOpSearch:
		var c *core.TopicSearchCursor
		if c, err = core.DecodeTopicSearchCursor(token); err == nil {
			payload, binding = c, c.TopicCursorBinding
		}
	default:
		var c *core.TopicOwnersCursor
		if c, err = core.DecodeTopicOwnersCursor(token); err == nil {
			payload, binding = c, c.TopicCursorBinding
		}
	}
	if err != nil {
		t.Errorf("%s: the cursor does not decode with core's Topic decoder: %v", where, err)
		return
	}
	s.json(t, where+" cursor payload", payload)
	want := core.TopicCursorBinding{Owner: target}
	if kind == readAdmin || kind == readAdminNamed {
		want = core.TopicCursorBinding{Admin: true}
		if op != testkit.TopicOpOwners {
			want.Target = target
		}
	}
	if binding != want {
		t.Errorf("%s: the cursor's binding is not the caller's (owner set %v, admin %v, target set %v)", where, binding.Owner != "", binding.Admin, binding.Target != "")
	}
}

// driveTopicRead runs `topic get`, `topic list` and `topic owners` on both
// surfaces of d under every kind of caller: no declaration, admin without
// and with the bot as owner, the accepted bot without and with an owner,
// d's wrong secret and every declaration of v, each with and without the
// owner. Every result's output, error text and runner error is swept for
// every value of sw; the accepted reads must succeed and are followed
// through their cursors (page size one), each cursor token and decoded
// payload swept and its binding checked. The stored values and owners are
// placeholders, which the reads return by design, so they are not among
// sw's values; the log tables are swept by the caller afterwards. Then one
// tier-1 rejection per surface (a CLI parse error, an MCP schema error)
// carries a run-time owner as an argument value; its invocation_log row
// must not hold it, so the owner joins osw, the caller's sweep of the log
// tables for the run-time values.
func driveTopicRead(t *testing.T, sw, osw *neverExposedSweep, v neverExposedValues, d *testkit.MatrixDeployment) {
	t.Helper()
	ctx := t.Context()
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()
	botOwner := testkit.RosterBotFresh.Poster
	key := testkit.TopicKeyPlaceholder
	if r, err := testkit.RunCLITopic(ctx, d.Serve, topicAddReq(key, testkit.TopicAddValueFirst, testkit.TopicAddValueSecond), bot); err != nil || r.Rejected() {
		t.Fatalf("seeding the bot's Topic: err %v, rejected %v", err != nil, r.Rejected())
	}
	other := testkit.NewWeakSecret(t, testkit.WeakSecretPosterID)
	otherKey := testkit.TopicAddKeys(1)[0]
	for _, k := range []string{key, otherKey} {
		if r, err := testkit.RunCLITopic(ctx, d.Serve, topicAddOwnerReq(k, other.Reveal(), testkit.TopicAddValueFirst, testkit.TopicAddValueSecond), admin); err != nil || r.Rejected() {
			t.Fatalf("seeding another owner's Topic: err %v, rejected %v", err != nil, r.Rejected())
		}
	}

	type readCaller struct {
		name   string
		caller testkit.SurfaceCaller
		kind   neverExposedReadKind
		named  bool
	}
	callers := []readCaller{
		{"no declaration", testkit.SurfaceCaller{}, readRefused, false},
		{"admin", admin, readAdmin, false},
		{"admin naming the bot", admin, readAdminNamed, true},
		{"accepted bot", bot, readBot, false},
		{"accepted bot naming an owner", bot, readRefused, true},
		{"deployment's wrong secret", d.WrongSecret(), readRefused, false},
		{"deployment's wrong secret naming an owner", d.WrongSecret(), readRefused, true},
	}
	for _, c := range neverExposedCallers(v, v.admin, false) {
		callers = append(callers, readCaller{c.name, c.caller, readRefused, false}, readCaller{c.name + " naming an owner", c.caller, readRefused, true})
	}
	request := func(op testkit.TopicOp, named bool) testkit.TopicRequest {
		req := testkit.TopicRequest{Op: op, K: testkit.TopicKArg(1)}
		if op == testkit.TopicOpGet {
			req.Key = testkit.TopicKeyArg(key)
		}
		if op == testkit.TopicOpSearch {
			// A word both stored values hold: two pages at page size one.
			req.Text, req.Mode = testkit.TopicTextArg(testkit.TopicAddValueSharedWord()), testkit.TopicModeArg(core.TopicSearchModeLexical)
		}
		if named {
			req.Owner = testkit.TopicOwnerArg(botOwner)
		}
		return req
	}

	t.Run("topic read declarations", func(t *testing.T) {
		for _, c := range callers {
			for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners, testkit.TopicOpSearch} {
				t.Run(c.name+" "+string(op), func(t *testing.T) {
					t.Parallel()
					ctx := t.Context()
					accepted := topicReadAccepted(op, c.kind)
					for surface, run := range map[string]func(context.Context, *testkit.ServeHarness, testkit.TopicRequest, testkit.SurfaceCaller) (testkit.TopicResult, error){
						testkit.StatusSurfaceCLI: testkit.RunCLITopic,
						testkit.StatusSurfaceMCP: testkit.RunMCPTopic,
					} {
						req := request(op, c.named)
						for page := 1; page <= neverExposedReadPages; page++ {
							where := fmt.Sprintf("%s topic %s page %d (%s)", surface, op, page, c.name)
							r, err := run(ctx, d.Serve, req, c.caller)
							if err != nil {
								sw.text(t, where+" runner error", err.Error())
								t.Fatalf("%s: runner failed (its text is swept, not shown)", where)
							}
							sw.bytes(t, where+" output", r.Output)
							sw.text(t, where+" error text", r.ErrorText)
							if r.Rejected() == accepted {
								t.Errorf("%s: rejected %v; want %v", where, r.Rejected(), !accepted)
								break
							}
							cursor := r.NextCursor()
							if !accepted || cursor == "" {
								if accepted && page == 1 {
									t.Errorf("%s: no cursor at page size one; the chain was not followed", where)
								}
								break
							}
							sw.topicCursor(t, where, op, cursor, botOwner, c.kind)
							// The cursor carries the target: a continuation names no owner.
							req = testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(cursor)}
						}
					}
				})
			}
		}
	})

	// The tier-1 rejections: an unknown flag and an unknown property on
	// `topic get`, each carrying the other owner as its --owner value.
	// Each writes an invocation_log row; the refusals above write none.
	osw.values = append(osw.values, other)
	// Admin follows a cursor chain on the run-time owner, on each surface,
	// so a continuation that recorded the owner would reach the caller's
	// sweep of the log tables. Page size one: two pages per chain.
	for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList} {
		req := testkit.TopicRequest{Op: op, K: testkit.TopicKArg(1), Owner: testkit.TopicOwnerArg(other.Reveal())}
		if op == testkit.TopicOpGet {
			req.Key = testkit.TopicKeyArg(key)
		}
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			pages := d.TopicPages(t, ctx, req, admin, 0, surface)
			if last := pages[len(pages)-1]; len(pages) < 2 || last.Rejected() {
				t.Errorf("admin's %s chain on the run-time owner over %s: %d page(s), last rejected %v; want at least two, accepted", op, surface, len(pages), last.Rejected())
			}
		}
	}
	invBefore := invocationRows(t, topicStepCtx(t), d.StateDir)
	flagName, propName := topicRuntimeValue(t, "f"), topicRuntimeValue(t, "p")
	cli := runRecallCLI(t, d.StateDir, append(testkit.TopicCommand(testkit.TopicOpGet), key, testkit.TopicFlag(testkit.TopicParamOwner), other.Reveal(), "--"+flagName))
	osw.text(t, "topic read rejection CLI stdout", cli.stdout)
	osw.text(t, "topic read rejection CLI stderr", cli.stderr)
	raw, err := json.Marshal(map[string]any{
		string(testkit.TopicParamKey):   key,
		string(testkit.TopicParamOwner): other.Reveal(),
		propName:                        1,
	})
	if err != nil {
		t.Fatalf("marshal arguments: %v", err)
	}
	res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpGet, raw, admin)
	if err != nil {
		osw.text(t, "topic read rejection MCP runner error", err.Error())
		t.Fatalf("topic read rejection MCP runner failed (its text is swept, not shown)")
	}
	osw.bytes(t, "topic read rejection MCP output", res.Output)
	osw.text(t, "topic read rejection MCP error text", res.ErrorText)
	if cli.exitCode == 0 || !res.Rejected() {
		t.Errorf("the Topic read rejections were accepted: CLI exit %d, MCP rejected %v", cli.exitCode, res.Rejected())
	}
	if got := invocationRows(t, topicStepCtx(t), d.StateDir) - invBefore; got != 2 {
		t.Errorf("the Topic read rejections wrote %d invocation_log rows; want 2 (one per surface)", got)
	}
}

// driveBridge declares through the stdio bridge: the present secret via
// its named variable (accepted) and the unknown ID as a literal
// (refused), each against the serve and against a port nothing listens
// on, where a tool call makes the bridge dial, fail, report it on stderr
// and answer with its unavailable tool error. Every bridge's stderr is
// swept, the reachable bridges' tool results, and the unreachable
// bridges' raw stdout. The named-variable bridge's argv must not hold
// the secret; the literal bridge's argv holds the unknown ID by design,
// and every bridge's environment holds the variable by design, so
// neither is swept.
func driveBridge(t *testing.T, ctx context.Context, sw *neverExposedSweep, v neverExposedValues, srv *testkit.ServeHarness) {
	t.Helper()
	args := map[string]any{
		"text":   deploymentRefusalQueryText,
		"mode":   string(coretype.RetrievalModeLexical),
		"intent": testkit.DefaultMCPIntent,
	}
	bridges := []struct {
		name     string
		decl     bridgeDeclaration
		accepted bool
		argv     bool
	}{
		{"named variable", declareNamedVar(v.admin.Reveal()), true, true},
		{"unknown ID literal", declareLiteral(v.unknown.Reveal()), false, false},
	}
	for _, b := range bridges {
		stderr := &safeBuffer{}
		bridge := spawnBridgeCapturingStderr(t, srv.StateDir, srv.MCPPort, b.decl, stderr)
		if b.argv {
			sw.process(t, "bridge ("+b.name+")", bridge.Cmd.Process.Pid, false)
		}
		// The bridge's first call: callToolRaw calls again while the
		// bridge's dial is still under way.
		res, err := callToolRaw(t, bridge.Session, testkit.MCPQueryToolName, args)
		checkMCPResult(t, sw, "bridge query ("+b.name+")", res, err, b.accepted)
		res, err = bridge.Session.CallTool(ctx, &sdk.CallToolParams{Name: toolStatus, Arguments: map[string]any{}})
		if err != nil {
			t.Fatalf("bridge status (%s): %v", b.name, err)
		}
		sw.json(t, "bridge status ("+b.name+")", res)
		// Close waits for the bridge to exit, so its stderr is complete.
		_ = bridge.Session.Close()
		if !strings.Contains(stderr.String(), bridgeAttachedText) {
			t.Errorf("bridge (%s) stderr lacks %q; want its attach line, so the stderr sweep is not vacuous", b.name, bridgeAttachedText)
		}
		sw.text(t, "bridge stderr ("+b.name+")", stderr.String())
	}
	for _, b := range bridges {
		stdout, stderr := runUnreachableBridge(t, ctx, srv.StateDir, b.decl)
		sw.text(t, "unreachable bridge stdout ("+b.name+")", stdout)
		sw.text(t, "unreachable bridge stderr ("+b.name+")", stderr)
	}
}

// runUnreachableBridge runs the bridge with decl against a port nothing
// can listen on while the test runs (testkit.ReserveClosedPort),
// so no parallel test's listener can answer its dial, and drives one
// stdio session through it:
// initialize, a recall_status call, which must be the bridge's "recall
// serve unavailable" tool error, then stdin closed. It owns the process
// and its Wait (no SDK CommandTransport, so it sees the raw stdout) and
// returns everything the bridge wrote: its stdout, the MCP stream with
// the unavailable result in it, and its stderr, which must report the
// failed dial. The bridge must exit 0. Nothing it wrote is shown.
func runUnreachableBridge(t *testing.T, ctx context.Context, stateDir string, decl bridgeDeclaration) (stdout, stderr string) {
	t.Helper()
	bin, err := testkit.EnsureRecallBinary()
	if err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}
	port := testkit.ReserveClosedPort(t)
	var out, errOut safeBuffer
	cmd := exec.Command(bin, decl.command(stateDir, port)...)
	cmd.Env = decl.env(serveEnv())
	testkit.RequireSidecarEnv(t, cmd.Env)
	cmd.Stderr = &errOut
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("unreachable bridge stdin: %v", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("unreachable bridge stdout: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start unreachable bridge: %v", err)
	}
	// Until the session ends, a failure here leaves the bridge running;
	// killing it at the end is harmless once it has exited.
	defer func() { _ = cmd.Process.Kill() }()

	reader := struct {
		io.Reader
		io.Closer
	}{io.TeeReader(stdoutPipe, &out), stdoutPipe}
	client := sdk.NewClient(&sdk.Implementation{Name: "never-exposed-unreachable-bridge", Version: "1"}, nil)
	session, err := client.Connect(ctx, &sdk.IOTransport{Reader: reader, Writer: stdin}, nil)
	if err != nil {
		t.Fatalf("initialize the unreachable bridge: %v", err)
	}
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: toolStatus, Arguments: map[string]any{}})
	if err != nil {
		t.Fatalf("unreachable bridge status: transport error (not shown); want the unavailable tool error")
	}
	if !res.IsError || !strings.HasPrefix(neverExposedResultText(res), bridgeUnavailableText) {
		t.Errorf("unreachable bridge status: is_error %v; want the %q tool error (the text is swept, not shown)", res.IsError, bridgeUnavailableText)
	}

	// Close stdin, as a stdio client that goes away does, and read the
	// stdout to its end (the session's reader sees EOF when the bridge
	// exits) before Wait closes the pipe.
	if err := stdin.Close(); err != nil {
		t.Fatalf("close the unreachable bridge's stdin: %v", err)
	}
	ended := make(chan struct{})
	go func() {
		_ = session.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(bridgeOutageDeadline):
		t.Fatalf("the unreachable bridge's stdout did not end within %s of its stdin closing", bridgeOutageDeadline)
	}
	if code := bridgeExitCode(ownedWait(t, cmd, bridgeOutageDeadline)); code != 0 {
		t.Errorf("unreachable bridge exit code %d after its stdin closed; want 0", code)
	}
	if !strings.Contains(errOut.String(), neverExposedUnreachableText) {
		t.Errorf("unreachable bridge stderr (%d bytes) lacks %q; the stderr is swept, not shown", len(errOut.String()), neverExposedUnreachableText)
	}
	return out.String(), errOut.String()
}

// sweepDeployment sweeps what one serve left: its output, its argv and
// environment (it must still run), every file under its state directory
// and every log-table column; it returns the table counts.
func sweepDeployment(t *testing.T, ctx context.Context, sw *neverExposedSweep, what string, d neverExposedDeployment) (queries, refused, results, invocations int) {
	t.Helper()
	positiveControl(t, what+" secrets file", d.srv.Secrets.Path, d.fileSecret)
	sw.process(t, what+" serve", d.srv.Cmd.Process.Pid, true)
	sw.text(t, what+" serve output", d.srv.Output.String())
	sw.tree(t, what+" state directory", d.srv.StateDir)
	return sw.logTables(t, ctx, d.srv.StateDir)
}

// startNeverExposedServe starts a connector-deployment serve on stateDir
// with the query log on and the secrets file fixture describes.
func startNeverExposedServe(t *testing.T, env []string, stateDir string, fixture testkit.SecretsFixture) *testkit.ServeHarness {
	t.Helper()
	srv, err := testkit.StartServe(t, testkit.ServeOptions{
		StateDir:   stateDir,
		Env:        env,
		Connectors: ptr(testkit.ConnectorsSingle(filepath.Join(t.TempDir(), "source.jsonl"))),
		Visibility: ptr(testkit.VisibilityEmpty()),
		Secrets:    &fixture,
	})
	if err != nil {
		t.Fatalf("testkit.StartServe: %v", err)
	}
	return srv
}

// neverExposedSlackCallers are the status callers of the Slack token
// part: undeclared, the deployment's admin and the test's wrong secret
// through the named variable, the bot member and the unknown ID as
// literals.
func neverExposedSlackCallers(t *testing.T, v neverExposedValues, admin testkit.TestSecret) []neverExposedCaller {
	t.Helper()
	bot, err := ident.PosterID(testkit.ConnectorsInstanceWork, fakeslack.UserBot)
	if err != nil {
		t.Fatalf("ident.PosterID: %v", err)
	}
	return []neverExposedCaller{
		{name: "undeclared"},
		{name: "admin via named variable", caller: testkit.CallerEnv(v.callerVar, admin.Reveal()), accepted: true},
		{name: "wrong secret via named variable", caller: testkit.CallerEnv(v.callerVar, v.wrong.Reveal())},
		{name: "bot member literal", caller: testkit.CallerLiteral(bot)},
		{name: "unknown ID literal", caller: testkit.CallerLiteral(v.unknown.Reveal())},
	}
}

// sweepSlackPhase reads everything one Slack token phase shows and
// sweeps it: status on both surfaces (CLI --json, the CLI table, MCP)
// for the undeclared caller and admin, and with last for every caller of
// neverExposedSlackCallers, and the undeclared CLI table with its
// stderr; with last also an admin lexical read on both surfaces, the
// unknown ID's refused read on both surfaces with the runners' failure
// texts and a k=0 rejection on both surfaces (an invocation_log row);
// then serve's argv, environment and output so far. What differs
// between phases is the connector's state, which every audience's
// status carries; the other audiences and the reads never touch the
// connector, so the last phase alone runs them.
func sweepSlackPhase(t *testing.T, ctx context.Context, sw *neverExposedSweep, v neverExposedValues, srv *testkit.SlackServe, phase string, last bool, readers []availability.ConnectorCredentialStatus, purge *availability.ConnectorCutoverPurgeStatus) {
	t.Helper()
	callers := neverExposedSlackCallers(t, v, srv.Secrets.AdminSecret)
	if !last {
		callers = callers[:2]
	}
	for _, c := range callers {
		where := phase + ", " + c.name
		check := func(surface string, raw []byte) {
			sw.bytes(t, where+" "+surface, raw)
			requireStatusNoSecrets(t, where+" "+surface, raw, sw.values...)
			if purge != nil {
				assertStatusPurgeSample(t, where, raw, c.accepted, slackStatusView{purge: purge})
			}
			if readers != nil {
				isAdmin := c.accepted
				assertSlackReaderSample(t, where, raw, isAdmin, readers, 3)
				assertStatusTenantSample(t, where, raw, isAdmin, fakeslack.TeamID)
			}
		}
		statuses := map[string]availability.Status{}
		for _, asJSON := range []bool{true, false} {
			args := []string{"status"}
			if asJSON {
				args = append(args, "--json")
			}
			// The raw-outcome runner preserves successful stderr too.
			read := func() (map[string][]byte, error) {
				out, err := testkit.RunCLICommandOutcome(ctx, srv.ServeHarness, c.caller, args...)
				sw.text(t, where+" CLI status stdout", out.Stdout)
				sw.text(t, where+" CLI status stderr", out.Stderr)
				requireStatusNoSecrets(t, where+" CLI status stdout", []byte(out.Stdout), sw.values...)
				requireStatusNoSecrets(t, where+" CLI status stderr", []byte(out.Stderr), sw.values...)
				requireSlackSweepStep(t, sw, where, "CLI status", err)
				if out.ExitCode != 0 {
					t.Fatalf("%s: CLI status failed (exit=%d); output scanned", where, out.ExitCode)
				}
				return map[string][]byte{testkit.StatusSurfaceCLI: []byte(out.Stdout)}, nil
			}
			if asJSON {
				var st *availability.Status
				raw, _ := untilProbesAnswer(t, ctx, read, func(raw map[string][]byte, _ error) string {
					if err := json.Unmarshal(raw[testkit.StatusSurfaceCLI], &st); err != nil || st == nil {
						t.Fatalf("%s: CLI status is not an object; output omitted", where)
					}
					return statusesSign(map[string]availability.Status{testkit.StatusSurfaceCLI: *st}, connectorBlockMissing)
				})
				check(testkit.StatusSurfaceCLI, raw[testkit.StatusSurfaceCLI])
				statuses[testkit.StatusSurfaceCLI] = *st
			} else {
				_, _ = read()
			}
		}
		session, err := testkit.DialMCPHTTPCaller(ctx, srv.MCPURL, c.caller)
		requireSlackSweepStep(t, sw, where, "MCP dial", err)
		t.Cleanup(func() { _ = session.Close() })
		payloads := readRawMCPStatusUntilProbesAnswer(t, ctx, "http", func() (json.RawMessage, error) {
			raw, err := testkit.CallMCPToolRaw(ctx, srv.MCPURL, session, toolStatus, map[string]any{})
			sw.bytes(t, where+" complete MCP result", raw)
			requireSlackSweepStep(t, sw, where, "MCP status", err)
			return raw, err
		}, check, sw.values...)
		_ = session.Close()
		for form, raw := range payloads {
			var st availability.Status
			if err := json.Unmarshal(raw, &st); err != nil {
				t.Fatalf("%s: MCP status is not JSON; output omitted", where)
			}
			statuses[form] = st
		}
		// Compare the connector blocks through the shared recursive walker;
		// independent availability probes may have timed out on one surface.
		for form, st := range statuses {
			if _, found := connectorEntry(st, testkit.ConnectorsInstanceWork); len(st.Connectors) != 1 || !found {
				t.Fatalf("%s: %s connector block missing or unexpected (count=%d); cannot verify Reader/purge fields", where, form, len(st.Connectors))
			}
			statuses[form] = availability.Status{Connectors: st.Connectors}
		}
		requireSlackSweepStep(t, sw, where, "connector status equivalence", testkit.CheckStatusEquivalence(statuses))
	}
	code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, srv.Env, "status")
	sw.bytes(t, phase+" CLI status table and stderr", out)
	requireSlackSweepStep(t, sw, phase, "standalone CLI status", err)
	if code != 0 {
		t.Fatalf("%s: standalone CLI status failed (exit=%d); output scanned", phase, code)
	}
	defer func() {
		sw.process(t, phase+" serve", srv.Cmd.Process.Pid, true)
		sw.text(t, phase+" serve output", srv.Output.String())
		sw.tree(t, phase+" state directory", srv.StateDir)
		sweepConnectorSecurityState(t, ctx, sw, srv.StateDir, phase)
	}()
	if !last {
		return
	}

	read := testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeLexical), Text: fakeslack.MessageToken(fakeslack.MsgPhaseTopLevel)}
	read.Caller = testkit.CallerEnv(v.callerVar, srv.Secrets.AdminSecret.Reveal())
	cli, err := testkit.RunCLIQueryOutcome(ctx, srv.ServeHarness, read)
	checkCLIOutcome(t, sw, phase+" CLI admin read", cli, err, true)
	res, err := testkit.RunMCPQueryResult(ctx, srv.ServeHarness, read)
	checkMCPResult(t, sw, phase+" MCP admin read", res, err, true)
	read.Caller = testkit.CallerLiteral(v.unknown.Reveal())
	cli, err = testkit.RunCLIQueryOutcome(ctx, srv.ServeHarness, read)
	checkCLIOutcome(t, sw, phase+" CLI unknown ID read", cli, err, false)
	res, err = testkit.RunMCPQueryResult(ctx, srv.ServeHarness, read)
	checkMCPResult(t, sw, phase+" MCP unknown ID read", res, err, false)
	_, err = testkit.RunCLI(ctx, srv.ServeHarness, read)
	sw.runnerErr(t, phase+" RunCLI failure text", err)
	_, err = testkit.RunMCP(ctx, srv.ServeHarness, read)
	sw.runnerErr(t, phase+" RunMCP failure text", err)
	read.K = ptr(0)
	cli, err = testkit.RunCLIQueryOutcome(ctx, srv.ServeHarness, read)
	sw.text(t, phase+" CLI k=0 stdout", cli.Stdout)
	sw.text(t, phase+" CLI k=0 stderr", cli.Stderr)
	requireSlackSweepStep(t, sw, phase, "CLI k=0", err)
	res, err = testkit.RunMCPQueryResult(ctx, srv.ServeHarness, read)
	sw.json(t, phase+" MCP k=0 result", res)
	requireSlackSweepStep(t, sw, phase, "MCP k=0", err)
}

// sweepConnectorSecurityState scans every cell, returning only safe counts.
func sweepConnectorSecurityState(t *testing.T, ctx context.Context, sw *neverExposedSweep, dir, phase string) map[string]int {
	t.Helper()
	counts, err := testkit.InspectConnectorSecurityStateDir(ctx, dir, func(location string, data []byte) {
		sw.bytes(t, phase+" "+location, data)
	})
	if err != nil {
		t.Fatal(err) // The inspector returns no row values or underlying errors.
	}
	return counts
}

// requireSlackSweepStep scans errors before reporting only a fixed cause kind,
// Go type and test-owned phase/operation labels, never the error's values.
func requireSlackSweepStep(t *testing.T, sw *neverExposedSweep, phase, operation string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	sw.text(t, phase+" "+operation+" error", err.Error())
	kind := "other"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		kind = "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		kind = "canceled"
	}
	cause := err
	for errors.Unwrap(cause) != nil {
		cause = errors.Unwrap(cause)
	}
	t.Fatalf("%s: %s failed (kind=%s, cause_type=%T); error scanned", phase, operation, kind, cause)
}

// driveSlackPurge exposes transient tables through core while the enabled
// served connector waits on auth.test's Retry-After. Disabled connectors are
// omitted from status. Post-commit inspection stays outside the write lock.
func driveSlackPurge(t *testing.T, sw *neverExposedSweep, v neverExposedValues, h *testkit.Handle, env []string) (*testkit.SlackServe, *availability.ConnectorCutoverPurgeStatus) {
	t.Helper()
	// Finish every observation before the authentication hold can expire.
	// This is a hold backstop; each core operation gets its own fresh bound.
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(slackStatusRetryAfter)*time.Second/2)
	defer cancel()
	stepContext := func() context.Context {
		step, cancel := context.WithTimeout(ctx, neverExposedTimeout)
		t.Cleanup(cancel)
		return step
	}
	ci := h.Slack.Instance()
	check := func(phase, operation string, err error) {
		t.Helper()
		requireSlackSweepStep(t, sw, phase, operation, err)
	}
	kept := ingest.Conversation{ID: fakeslack.ChannelPublic, Kind: ingest.ConversationPublicChannel}
	population := []ingest.Conversation{kept,
		{ID: fakeslack.ChannelOffAllowlist, Kind: ingest.ConversationPublicChannel},
		{ID: fakeslack.DMOwner, Kind: ingest.ConversationDM},
	}
	check("purge seed", "sync population", ci.SyncConversations(stepContext(), population))
	p, err := ci.EnsurePurge(stepContext())
	check("purge seed", "ensure pending", err)
	if p.State != core.ConnectorPurgePending {
		t.Fatal("purge population was not captured pending")
	}
	check("pending population", "sync empty listing", ci.SyncConversations(stepContext(), nil))
	p, err = ci.FixPurge(stepContext(), nil)
	check("pending population", "record refusal", err)
	if p.State != core.ConnectorPurgePending || p.RefusedPopulationSize != int64(len(population)) {
		t.Fatal("purge refusal was not recorded")
	}
	counts := sweepConnectorSecurityState(t, ctx, sw, h.StateDir, "pending population")
	if counts["connector_purge_population"] != len(population) || counts["connector_purge_conversations"] != 0 {
		t.Fatal("pending population inspection was vacuous or already fixed")
	}
	// Seed before serve's first EnsurePurge, then hold that cycle after its
	// pending-state check and before it can list or resume another purge.
	h.Slack.Fake.RateLimitNext(t, fakeslack.MethodAuthTest, 1, slackStatusRetryAfter)
	srv, err := h.Slack.ServeState(t, testkit.ServeOptions{Env: env})
	check("pending population", "start enabled serve", err)
	admin := testkit.CallerEnv(v.callerVar, srv.Secrets.AdminSecret.Reveal())
	waitSlackEntryWithSecrets(t, ctx, srv, admin, "purge preparation: auth Retry-After hold", func(e availability.ConnectorStatus) bool {
		return e.State == string(ingest.ClassRateLimited) && e.RateLimited &&
			e.CutoverPurge != nil && e.CutoverPurge.State == testkit.CutoverPurgeStatePending &&
			srv.Fake.TokenCount(testkit.SecretsTokenKey, fakeslack.MethodAuthTest) == 1
	}, sw.values...)
	sweepSlackPhase(t, ctx, sw, v, srv, "pending population", false, nil,
		&availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStatePending,
			Note: fmt.Sprintf("would delete all %d stored conversations; check the Readers' workspace", len(population))})
	check("pending population", "sync retained listing", ci.SyncConversations(stepContext(), []ingest.Conversation{kept}))
	p, err = ci.FixPurge(stepContext(), []string{kept.ID})
	check("pending population", "fix running set", err)
	removed := int64(len(population) - 1)
	if p.State != core.ConnectorPurgeRunning || p.ConversationCount != removed {
		t.Fatal("purge set was not fixed running")
	}
	running := &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateRunning, Conversations: &removed}
	counts = sweepConnectorSecurityState(t, ctx, sw, h.StateDir, "fixed unfinished set")
	if counts["connector_purge_population"] != 0 || counts["connector_purge_conversations"] != int(removed) {
		t.Fatal("fixed unfinished-set inspection was vacuous")
	}
	sweepSlackPhase(t, ctx, sw, v, srv, "running purge", false, nil, running)
	h.Store.SetClock(h.Slack.Clock.Now)
	h.Store.SetTopicSleep(func(ctx context.Context, d time.Duration) error {
		h.Slack.Clock.Sleep(ctx, d)
		return ctx.Err()
	})
	committed := 0
	h.Store.SetTopicTxObserver(func(rec store.TopicTxStats) {
		testkit.CheckTopicTxUntagged(t, []store.TopicTxStats{rec})
		if rec.Kind != store.TopicTxConnectorPurge || !rec.Committed {
			return
		}
		committed++
		counts := sweepConnectorSecurityState(t, ctx, sw, h.StateDir, "committed purge batch")
		if committed == 1 && counts["connector_purge_conversations"] == 0 {
			t.Fatal("first committed purge batch left no unfinished set to inspect")
		}
	})
	defer h.Store.SetTopicTxObserver(nil)
	check("running purge", "resume batches", ci.ResumePurge(stepContext()))
	p, exists, err := ci.Purge(stepContext())
	check("completed purge", "read completion", err)
	if !exists || p.State != core.ConnectorPurgeDone || p.CompletedAt.IsZero() || committed == 0 {
		t.Fatal("purge never completed through observed committed batches")
	}
	counts = sweepConnectorSecurityState(t, ctx, sw, h.StateDir, "completed purge")
	if counts["connector_purges"] != 1 || counts["connector_purge_population"] != 0 || counts["connector_purge_conversations"] != 0 {
		t.Fatal("completed purge inspection has unexpected lifecycle row counts")
	}
	check("completed purge", "authentication hold backstop", ctx.Err())
	if srv.Fake.Total() != 1 {
		t.Fatal("completed purge: served connector escaped the authentication hold")
	}
	return srv, &availability.ConnectorCutoverPurgeStatus{State: testkit.CutoverPurgeStateDone,
		Conversations: &removed, CompletedAt: &p.CompletedAt}
}

// One deployment retains the wrong-shape/accepted/revoked/rotated phases,
// then enables its other Readers. The first successful primary authentication
// binds the intended Tenant before any foreign Reader can authenticate.
func driveSlackToken(t *testing.T, sw *neverExposedSweep, v neverExposedValues, env []string) {
	t.Helper()
	wrong := testkit.NewSlackWrongShapeToken(t, testkit.SlackTokenUser)
	fresh := testkit.NewSlackBotToken(t)
	readerKey := testkit.SecretsTokenKey
	rotatedLabel := readerKey + "_rotated"
	refusedKey := testkit.SecretsTokenKeyOther + "_refused"
	foreignKey := testkit.SecretsTokenKeyOther + "_foreign"
	scopeKey, duplicateKey := testkit.SecretsTokenKeyOther, testkit.SecretsUnusedKey
	scenario := fakeslack.BotScenario()
	h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
		Readers: []testkit.SlackReaderOptions{
			{Key: readerKey},
			{Key: refusedKey, UserID: fakeslack.UserDMBotPublic},
			{Key: scopeKey, UserID: fakeslack.UserDMBotPrivate},
			{Key: foreignKey, TeamID: fakeslack.BotTeamID, UserID: fakeslack.BotWorkspaceUser},
			{Key: duplicateKey, UserID: fakeslack.UserBot},
		},
		Fake:  fakeslack.Options{Scenario: &scenario},
		Clock: testkit.SlackPrepareClock(time.Hour),
		Instance: []testkit.SlackInstanceOption{testkit.SlackReaders(readerKey),
			testkit.SlackCycleInterval(dmListWarningCycleInterval)},
	}})
	accepted := h.Slack.ReaderTokens[readerKey]
	ssw := &neverExposedSweep{values: append(v.all(), wrong, fresh, h.Slack.Secrets.AdminSecret)}
	for _, key := range slices.Sorted(maps.Keys(h.Slack.ReaderTokens)) {
		ssw.values = append(ssw.values, h.Slack.ReaderTokens[key])
	}
	defer func() { sw.locations.Add(ssw.locations.Load()) }()
	srv, purge := driveSlackPurge(t, ssw, v, h, env)
	for _, key := range slices.Sorted(maps.Keys(srv.ReaderTokens)) {
		if key != readerKey {
			positiveControl(t, key+" secrets file", srv.Secrets.Path, srv.ReaderTokens[key])
		}
	}
	positiveControl(t, "Slack admin secrets file", srv.Secrets.Path, srv.Secrets.AdminSecret)
	admin := testkit.CallerEnv(v.callerVar, srv.Secrets.AdminSecret.Reveal())
	restart := func(phase string) {
		t.Helper()
		requireSlackSweepStep(t, ssw, phase, "restart serve", srv.Restart(t))
	}
	phase := func(name, state string, token testkit.TestSecret, last bool) {
		t.Helper()
		positiveControl(t, name+" secrets file", srv.Secrets.Path, token)
		// Each valid-token generation waits a real RateWindow. Neither
		// earlier phases nor restart/build work spend this cycle's budget;
		// the read battery then gets an independent operation context.
		waitSlackEntryWithSecrets(t, t.Context(), srv, admin, name+": state "+state, func(e availability.ConnectorStatus) bool { return e.State == state }, ssw.values...)
		sweepSlackPhase(t, neverExposedContext(t), ssw, v, srv, name, last, nil, purge)
	}

	beforeWrong := srv.Fake.Total()
	srv.RotateReaderToken(t, readerKey, wrong)
	restart("wrong-prefix token") // Cancel the authentication hold first.
	phase("wrong-prefix token", string(ingest.ClassAuth), wrong, false)
	if n := srv.Fake.Total() - beforeWrong; n != 0 {
		t.Errorf("the fake received %d requests with a wrong-prefix token; want none", n)
	}
	srv.RotateReaderToken(t, readerKey, accepted)
	restart("accepted token")
	phase("accepted token", testkit.ConnectorStateOK, accepted, false)
	srv.Fake.RevokeNamedToken(t, readerKey)
	restart("revoked token")
	phase("revoked token", string(ingest.ClassAuth), accepted, false)
	srv.Fake.AcceptBotToken(t, fakeslack.Token{
		Value: fresh.Reveal(), Name: rotatedLabel, TeamID: fakeslack.TeamID, UserID: fakeslack.UserBot,
	})
	srv.RotateReaderToken(t, readerKey, fresh)
	restart("rotated token")
	phase("rotated token", testkit.ConnectorStateOK, fresh, false)

	newMessageCount := func() int {
		n := 0
		for _, item := range h.Slack.Items(t) {
			if strings.Contains(item.Text, fakeslack.MessageToken(fakeslack.MsgPhaseTopLevel)) {
				n++
			}
		}
		return n
	}
	if newMessageCount() != 0 {
		t.Fatal("several-Reader ingest premise: phase-one message already stored")
	}
	// Serve uses wall time for its forward cursor. Reveal the new fake message
	// at current time, beyond that cursor, rather than at preparation time.
	h.Slack.Clock.Advance(time.Since(h.Slack.Clock.Now()))
	srv.Fake.AdvancePhase(t)
	beforeHistory := srv.Fake.TokenCount(rotatedLabel, fakeslack.MethodConversationsHistory)
	srv.Fake.RevokeNamedToken(t, refusedKey)
	srv.Fake.SetTokenFault(t, scopeKey, fakeslack.MethodAuthTest, "",
		fakeslack.TokenFault{Error: fakeslack.ErrMissingScope, Needed: "channels:read"})
	requireSlackSweepStep(t, ssw, "several Readers", "restart with Reader roster",
		srv.RestartWithInstance(t, testkit.SlackReaders(readerKey, refusedKey, scopeKey, foreignKey, duplicateKey),
			testkit.SlackCycleInterval(dmListWarningCycleInterval)))
	readers := []availability.ConnectorCredentialStatus{
		{Key: readerKey, State: testkit.CredentialStateOK, PosterID: testkit.SlackPosterID(fakeslack.UserBot)},
		{Key: refusedKey, State: testkit.CredentialStateAuth},
		{Key: scopeKey, State: testkit.CredentialStateMissingScope, NeededScope: "channels:read"},
		{Key: foreignKey, State: testkit.CredentialStateTenantMismatch},
		{Key: duplicateKey, State: testkit.CredentialStateDuplicate, PosterID: testkit.SlackPosterID(fakeslack.UserBot), DuplicateOf: readerKey},
	}
	waitSlackEntryWithSecrets(t, t.Context(), srv, admin, "settled several-Reader deployment", func(e availability.ConnectorStatus) bool {
		if e.State != testkit.ConnectorStateDegraded || e.TenantID != fakeslack.TeamID || len(e.Credentials) != len(readers) {
			return false
		}
		for i, expected := range readers {
			got := e.Credentials[i]
			got.RequestCounts = nil
			if !reflect.DeepEqual(got, expected) {
				return false
			}
		}
		// The rotated token has its own safe fake label; durable counts remain
		// under its configured key and include the earlier accepted token.
		return srv.Fake.TokenCount(rotatedLabel, fakeslack.MethodConversationsHistory) > beforeHistory &&
			requestCountsOf(t, availability.Status{Connectors: []availability.ConnectorStatus{e}}, e.Name, readerKey)[fakeslack.MethodConversationsHistory] > 0
	}, ssw.values...)
	if n := newMessageCount(); n != 1 {
		t.Fatalf("healthy Reader stored %d copies of the newly revealed message; want one", n)
	}
	sweepSlackPhase(t, neverExposedContext(t), ssw, v, srv, "several Readers", true, readers, purge)
	counts := sweepConnectorSecurityState(t, neverExposedContext(t), ssw, srv.StateDir, "several Readers")
	for _, table := range []string{"connector_credentials", "connector_credential_request_counts", "connector_tenants", "connector_purges"} {
		if counts[table] == 0 {
			t.Fatalf("%s has no rows to inspect", table)
		}
	}

	ssw.tree(t, "slack token state directory", srv.StateDir)
	q, r, res, inv := ssw.logTables(t, neverExposedContext(t), srv.StateDir)
	if q == 0 || r == 0 || res == 0 || inv == 0 {
		t.Errorf("slack token: query_log %d rows (%d refused), query_results %d, invocation_log %d; want each non-zero so the table sweep is not vacuous", q, r, res, inv)
	}
	t.Logf("slack token: swept query_log %d rows (%d refused), query_results %d rows, invocation_log %d rows", q, r, res, inv)
}

// TestSecretsNeverExposed_ServeAndSurfaces is the serve and surface
// sweep of the file comment. The four deployments run in parallel: each
// has its own serve, state directory and secrets file, and every
// invocation_log count is taken within one deployment. They share the
// run-time values and the sweep, so each deployment's sweep looks for
// every value of the test, as before. The deployments wait for a free
// slot after this function returns, so each takes its own deadlines once
// it runs, a new one after each group of parallel subtests
// (neverExposedContext).
func TestSecretsNeverExposed_ServeAndSurfaces(t *testing.T) {
	t.Parallel()
	env := append(connectorServeEnv(t), config.QueryLogEnvVar+"="+config.QueryLogOn)
	v := newNeverExposedValues(t)
	sw := &neverExposedSweep{values: v.all()}
	t.Cleanup(func() {
		t.Logf("swept %d locations for %d run-time values; no value found in any", sw.locations.Load(), len(sw.values))
	})
	t.Run("fetch", func(t *testing.T) {
		t.Parallel()
		d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
		ids := d.PrepareFetch(t)
		d.Start(t)
		fsw := &neverExposedSweep{values: append(v.all(), d.Secrets.AdminSecret, d.WrongSecretValue())}
		defer func() { sw.locations.Add(fsw.locations.Load()) }()
		driveFetch(t, fsw, v, d, ids)
		positiveControl(t, "fetch secrets file", d.Secrets.Path, d.Secrets.AdminSecret)
		fsw.process(t, "fetch serve", d.Serve.Cmd.Process.Pid, true)
		fsw.text(t, "fetch serve output", d.Serve.Output.String())
		fsw.tree(t, "fetch state directory", d.StateDir)
		q, _, results, inv := fsw.logTables(t, t.Context(), d.StateDir)
		if q != 0 || results != 0 || inv == 0 {
			t.Error("fetch sweep needs zero query rows and nonzero invocation rows")
		}
	})

	t.Run("present", func(t *testing.T) {
		t.Parallel()
		h := testkit.Load(t)
		item := h.Item(testkit.ItemInfraOncallBoot)
		if err := h.Close(); err != nil {
			t.Fatalf("testkit.Handle.Close: %v", err)
		}
		srv := startNeverExposedServe(t, env, h.StateDir, testkit.SecretsFixture{AdminSecret: v.admin})
		d := neverExposedDeployment{
			srv: srv, fileSecret: v.admin, adminEnabled: true,
			adminState: testkit.StatusAdminSecretPresent,
			target:     testkit.RefusalAnnotate{ItemID: item.ID},
		}
		driveBattery(t, sw, v, d)
		t.Run("stdio bridge", func(t *testing.T) { driveBridge(t, neverExposedContext(t), sw, v, srv) })

		t.Run("file chmodded 0644", func(t *testing.T) {
			ctx := neverExposedContext(t)
			if err := os.Chmod(srv.Secrets.Path, chmodRejectedMode); err != nil {
				t.Fatalf("chmod: %v", err)
			}
			st, err := testkit.RunCLIStatus(ctx, srv)
			if err != nil {
				t.Fatalf("CLI status: %v", err)
			}
			assertAdminSecretState(t, testkit.StatusSurfaceCLI, st, testkit.StatusAdminSecretRejected)
			code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, srv.Env, "status")
			if err != nil || code != 0 {
				t.Fatalf("recall status: exit %d, err %v", code, err)
			}
			sw.bytes(t, "CLI status table and stderr, file rejected", out)
			admin := testkit.CallerEnv(v.callerVar, v.admin.Reveal())
			req := neverExposedLexical()
			req.Caller = admin
			cli, err := testkit.RunCLIQueryOutcome(ctx, srv, req)
			checkCLIOutcome(t, sw, "CLI read, file rejected", cli, err, false)
			// Serve read the file once at start; MCP admin still works.
			res, err := testkit.RunMCPQueryResult(ctx, srv, req)
			checkMCPResult(t, sw, "MCP read, file rejected after start", res, err, true)
		})

		t.Run("CLI under rejected files", func(t *testing.T) {
			for _, variant := range []testkit.SecretsVariant{
				testkit.SecretsGroupBits, testkit.SecretsOtherBits, testkit.SecretsSymlink,
				testkit.SecretsParseFailure, testkit.SecretsDuplicateKey,
			} {
				// Each variant has its own secrets file and CLI-only
				// harness and reads nothing another variant writes.
				t.Run(variant.String(), func(t *testing.T) {
					t.Parallel()
					ctx := neverExposedContext(t)
					w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: variant, AdminSecret: v.rejected})
					positiveControl(t, variant.String()+" secrets file", w.Path, v.rejected)
					cliEnv := append(append([]string(nil), env...), w.Env...)
					cli, err := testkit.NewCLIOnlyHarness(srv.StateDir, cliEnv)
					if err != nil {
						t.Fatalf("testkit.NewCLIOnlyHarness: %v", err)
					}
					st, err := testkit.RunCLIStatus(ctx, cli)
					if err != nil {
						t.Fatalf("CLI status: %v", err)
					}
					assertAdminSecretState(t, testkit.StatusSurfaceCLI, st, testkit.StatusAdminSecretRejected)
					for _, args := range [][]string{{"status"}, {"status", "--json"}} {
						code, out, err := testkit.SpawnStandaloneCLI(ctx, srv.StateDir, cliEnv, args...)
						if err != nil || code != 0 {
							t.Fatalf("recall %s: exit %d, err %v", strings.Join(args, " "), code, err)
						}
						sw.bytes(t, "CLI "+strings.Join(args, " ")+" stdout and stderr", out)
					}
					req := neverExposedLexical()
					req.Caller = testkit.CallerEnv(v.callerVar, v.rejected.Reveal())
					out, err := testkit.RunCLIQueryOutcome(ctx, cli, req)
					checkCLIOutcome(t, sw, "CLI read declaring the rejected file's secret", out, err, false)
					out, err = testkit.RunCLIAnnotateOutcome(ctx, cli, d.target, req.Caller)
					checkCLIOutcomeRefusedWith(t, sw, "CLI annotate declaring the rejected file's secret", out, err, false, core.RefusalAdminCallerRequired)
				})
			}
		})

		q, r, res, inv := sweepDeployment(t, neverExposedContext(t), sw, "present", d)
		if q == 0 || r == 0 || res == 0 || inv == 0 {
			t.Errorf("present: query_log %d rows (%d refused), query_results %d, invocation_log %d; want each non-zero so the table sweep is not vacuous", q, r, res, inv)
		}
		t.Logf("present: swept query_log %d rows (%d refused), query_results %d rows, invocation_log %d rows", q, r, res, inv)
	})

	for _, sc := range []struct {
		name    string
		fixture testkit.SecretsFixture
		secret  testkit.TestSecret
		state   string
	}{
		{"insecure", testkit.SecretsFixture{AdminSecret: v.insecure}, v.insecure, testkit.StatusAdminSecretInsecure},
		{"rejected duplicate key", testkit.SecretsFixture{Variant: testkit.SecretsDuplicateKey, AdminSecret: v.rejected}, v.rejected, testkit.StatusAdminSecretRejected},
	} {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()
			srv := startNeverExposedServe(t, env, t.TempDir(), sc.fixture)
			d := neverExposedDeployment{
				srv: srv, fileSecret: sc.secret, adminState: sc.state,
				target: testkit.RefusalAnnotate{ItemID: neverExposedItemID},
			}
			driveBattery(t, sw, v, d)
			q, r, _, inv := sweepDeployment(t, neverExposedContext(t), sw, sc.name, d)
			if r == 0 || inv == 0 {
				t.Errorf("%s: %d refused query_log rows, %d invocation_log rows; want both non-zero", sc.name, r, inv)
			}
			t.Logf("%s: swept query_log %d rows (%d refused), invocation_log %d rows", sc.name, q, r, inv)
		})
	}

	t.Run("poster lookup", func(t *testing.T) {
		t.Parallel()
		st := testkit.PrepareNameLookupState(t, testkit.NameLookupTwinSet)
		srv := startNeverExposedServe(t, env, st.StateDir, testkit.SecretsFixture{AdminSecret: v.admin})
		driveLookup(t, sw, v, srv)
		d := neverExposedDeployment{srv: srv, fileSecret: v.admin}
		q, _, _, inv := sweepDeployment(t, neverExposedContext(t), sw, "poster lookup", d)
		if inv == 0 {
			t.Errorf("poster lookup: %d invocation_log rows; want non-zero so the table sweep is not vacuous", inv)
		}
		t.Logf("poster lookup: swept query_log %d rows, invocation_log %d rows", q, inv)
	})

	t.Run("slack token", func(t *testing.T) {
		t.Parallel()
		driveSlackToken(t, sw, v, env)
	})

	t.Run("membership reads", func(t *testing.T) {
		t.Parallel()
		d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{QueryLog: true})
		// The deployment owns its run-time admin and wrong secrets; this
		// sweep looks for them as well as for every value of the test.
		msw := &neverExposedSweep{values: append(v.all(), d.Secrets.AdminSecret, d.WrongSecretValue())}
		defer func() { sw.locations.Add(msw.locations.Load()) }()
		driveMembership(t, msw, v, d)
		driveTopic(t, msw, v, d, testkit.NewWeakSecret(t, testkit.WeakSecretPosterID))
		asw := driveTopicAdd(t, msw, v, d)
		defer func() { sw.locations.Add(asw.locations.Load()) }()
		rsw := driveTopicRemoveDelete(t, msw, v, d)
		defer func() { sw.locations.Add(rsw.locations.Load()) }()
		mergeSW := driveTopicMerge(t, msw, d)
		defer func() { sw.locations.Add(mergeSW.locations.Load()) }()
		lsw := driveTopicAlias(t, msw, v, d)
		defer func() { sw.locations.Add(lsw.locations.Load()) }()
		driveTopicRead(t, msw, asw, v, d)
		ssw := driveTopicSearch(t, msw, v, d)
		defer func() { sw.locations.Add(ssw.locations.Load()) }()
		positiveControl(t, "membership reads secrets file", d.Secrets.Path, d.Secrets.AdminSecret)
		msw.process(t, "membership reads serve", d.Serve.Cmd.Process.Pid, true)
		msw.text(t, "membership reads serve output", d.Serve.Output.String())
		msw.tree(t, "membership reads state directory", d.StateDir)
		q, _, _, inv := msw.logTables(t, t.Context(), d.StateDir)
		// The Topic add's values and owners are stored, so the state
		// directory's files hold them: the printed and logged locations
		// only.
		asw.process(t, "membership reads serve (Topic add values)", d.Serve.Cmd.Process.Pid, true)
		asw.text(t, "membership reads serve output (Topic add values)", d.Serve.Output.String())
		asw.logTables(t, t.Context(), d.StateDir)
		rsw.process(t, "membership reads serve (Topic remove and delete values)", d.Serve.Cmd.Process.Pid, true)
		rsw.text(t, "membership reads serve output (Topic remove and delete values)", d.Serve.Output.String())
		rsw.logTables(t, t.Context(), d.StateDir)
		lsw.process(t, "membership reads serve (Topic alias texts)", d.Serve.Cmd.Process.Pid, true)
		lsw.text(t, "membership reads serve output (Topic alias texts)", d.Serve.Output.String())
		lsw.logTables(t, t.Context(), d.StateDir)
		ssw.process(t, "membership reads serve (Topic search texts)", d.Serve.Cmd.Process.Pid, true)
		ssw.text(t, "membership reads serve output (Topic search texts)", d.Serve.Output.String())
		ssw.logTables(t, t.Context(), d.StateDir)
		if inv == 0 {
			t.Errorf("membership reads: %d invocation_log rows; want non-zero so the table sweep is not vacuous", inv)
		}
		companions, err := testkit.CountTopicQueryLogStateDir(membershipStepCtx(t), d.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := testkit.ReadQueryLogStateDir(membershipStepCtx(t), d.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		refusedTopic := 0
		for _, row := range rows {
			if row.Operation.Valid && row.Refused {
				refusedTopic++
			}
		}
		if companions == 0 || refusedTopic == 0 {
			t.Error("Topic companion sweep vacuous: need successful and refused Topic rows")
		}
		t.Logf("membership reads: swept query_log %d rows, topic_query_log %d rows (%d refused), invocation_log %d rows", q, companions, refusedTopic, inv)
	})
}

// neverExposedSupervisor is a started supervisor: its PID, its output
// so far, and stop (nil when the harness alone reaps it).
type neverExposedSupervisor struct {
	pid    int
	output func() string
	stop   func()
}

// TestSecretsNeverExposed_Supervisor is the supervisor sweep of the file
// comment. Every process is a testkit hook binary or a supervisorfake
// fake in test-owned directories.
func TestSecretsNeverExposed_Supervisor(t *testing.T) {
	t.Parallel()
	v := newNeverExposedValues(t)
	operatorVar := v.callerVar + "=" + v.admin.Reveal()
	// A bot Reader token in the pinned secrets file beside the admin secret.
	slackToken := testkit.NewSlackBotToken(t)

	cases := []struct {
		name  string
		opts  []testkit.SupervisorHarnessOption
		start func(t *testing.T, h *testkit.SupervisorHarness, sw *neverExposedSweep) neverExposedSupervisor
		// supervisorEnv: the supervisor's environment is swept too (the
		// variable must not reach it); false where the test put it there.
		supervisorEnv bool
	}{
		{
			name: "start command",
			start: func(t *testing.T, h *testkit.SupervisorHarness, sw *neverExposedSweep) neverExposedSupervisor {
				k := testkit.NewRespawnLoopKit(h)
				res := k.RunStartCommand(operatorVar)
				sw.text(t, "start command stdout", res.Stdout)
				sw.text(t, "start command stderr", res.Stderr)
				if res.ExitCode != 0 || res.Loop == nil {
					t.Fatalf("start command exited %d, loop started %v", res.ExitCode, res.Loop != nil)
				}
				k.WaitStarted(res.Loop, neverExposedSupervisorBound)
				sw.process(t, "respawn loop", res.Loop.PID, true)
				return neverExposedSupervisor{pid: k.WaitSupervisorLaunch(0, neverExposedSupervisorBound), output: k.Log}
			},
			supervisorEnv: true,
		},
		{
			name: "direct, variable in its environment",
			opts: []testkit.SupervisorHarnessOption{testkit.WithSupervisorHarnessEnv(operatorVar)},
			start: func(t *testing.T, h *testkit.SupervisorHarness, _ *neverExposedSweep) neverExposedSupervisor {
				p := h.StartSupervisor()
				return neverExposedSupervisor{
					pid:    p.PID,
					output: func() string { return p.Stdout() + p.Stderr() },
					stop: func() {
						if err := p.Signal(syscall.SIGTERM); err != nil {
							t.Fatalf("SIGTERM supervisor: %v", err)
						}
						p.Wait(t, neverExposedSupervisorBound)
					},
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := testkit.NewSupervisorHarness(t, tc.opts...)
			w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{
				AdminSecret: v.admin, ConfigHome: h.Config.ConfigHome,
				Tokens: []testkit.SecretsToken{{Key: testkit.SecretsTokenKey, Value: slackToken}},
			})
			if got, ok := h.LookupEnv(config.ConfigHomeEnvVar); !ok || got != w.ConfigHome {
				t.Fatalf("the harness's %s is not the secrets file's config home", config.ConfigHomeEnvVar)
			}
			positiveControl(t, "supervisor secrets file", w.Path, v.admin)
			positiveControl(t, "supervisor secrets file (Slack token)", w.Path, slackToken)
			sw := &neverExposedSweep{values: append(v.all(), slackToken)}

			sup := tc.start(t, h, sw)
			st := h.WaitAllRunning(neverExposedSupervisorBound)
			sw.process(t, "supervisor", sup.pid, tc.supervisorEnv)
			for _, child := range supervise.SupervisedChildren() {
				pid := st.Children[child].PID
				rec := h.FakeRecordOf(child, pid)
				sw.text(t, child+" recorded argv", strings.Join(rec.Args, "\x00"))
				sw.text(t, child+" recorded environment", strings.Join(rec.Env, "\x00"))
				sw.process(t, child+" (live)", pid, true)
			}
			// Stop the test's own supervisor so its shutdown output is
			// swept too; the harness and the kit reap everything else.
			if sup.stop != nil {
				sup.stop()
			}
			sw.text(t, "supervisor output", sup.output())
			sw.text(t, "supervisor log", h.SupervisorLog())
			for _, child := range supervise.SupervisedChildren() {
				sw.text(t, child+" log", h.ChildLog(child))
			}
			sw.tree(t, "harness root", h.Root, w.Path)
			sw.tree(t, "config fixture root", h.ConfigRoot, w.Path)
			t.Logf("swept %d supervisor locations; no value found in any", sw.locations.Load())
		})
	}
}

// driveTopicMerge sweeps results and both CLI formats: merge returns counts,
// never the submitted keys. The stored key is an intentional positive control.
func driveTopicMerge(t *testing.T, sw *neverExposedSweep, d *testkit.MatrixDeployment) *neverExposedSweep {
	t.Helper()
	key := testkit.NewWrongSecret(t, d.Secrets.AdminSecret)
	msw := &neverExposedSweep{values: append(slices.Clone(sw.values), key), topicLogAllowedParams: []testkit.TestSecret{key}}
	ctx := t.Context()
	bot := kvBot(d)
	for _, surface := range amSurfaces {
		source := topicAddKey(t)
		for _, k := range []string{key.Reveal(), source} {
			r := d.TopicOn(t, ctx, surface, topicAddReq(k, testkit.TopicAddValueFirst), bot)
			if r.Rejected() {
				t.Fatal("private merge seed refused")
			}
		}
		req := testkit.TopicMergeReq(key.Reveal(), source)
		r := d.TopicOn(t, ctx, surface, req, bot)
		msw.bytes(t, "merge result", r.Output)
		msw.text(t, "merge error", r.ErrorText)
		if r.Rejected() {
			t.Fatal("merge refused")
		}
		table, err := testkit.RunCLITopicTable(ctx, d.CLI, testkit.TopicMergeReq(key.Reveal(), key.Reveal()), bot)
		if err != nil {
			msw.text(t, "merge table runner", err.Error())
			t.Fatal("merge table failed")
		}
		msw.text(t, "merge table", table.Stdout)
		msw.text(t, "merge table error", table.Stderr)
	}
	// Bound refusal is swept with a runtime secret in the addressed key.
	sc := testkit.TopicMergeBoundScenario(false)
	for i, keys := range [][]string{sc.IntoKeys, sc.FromKeys} {
		display := topicAddKey(t)
		if i == 0 {
			display = key.Reveal()
		}
		// Retire the earlier key, then rebuild the independently legal Topic.
		d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, topicDeleteReq(display), bot)
		if r := d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, topicAddReq(display, string(sc.Value)), bot); r.Rejected() {
			t.Fatal("bound seed refused")
		}
		r := d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, testkit.TopicAliasReq(testkit.TopicOpAliasAdd, display, keys...), bot)
		if r.Rejected() {
			t.Fatal("bound aliases refused")
		}
	}
	for _, r := range d.Topic(t, ctx, testkit.TopicMergeReq(key.Reveal(), sc.FromKeys[0]), bot) {
		msw.bytes(t, "merge bound result", r.Output)
		msw.text(t, "merge bound error", r.ErrorText)
		if !r.Rejected() {
			t.Fatal("merge bound unexpectedly accepted")
		}
	}
	flag := topicRuntimeValue(t, "f")
	out := runRecallCLI(t, d.StateDir, append(testkit.TopicCommand(testkit.TopicOpMerge), key.Reveal(), key.Reveal(), "--"+flag))
	msw.text(t, "merge parse stdout", out.stdout)
	msw.text(t, "merge parse stderr", out.stderr)
	raw, err := json.Marshal(map[string]any{string(testkit.TopicParamIntoKey): key.Reveal(), flag: key.Reveal()})
	if err != nil {
		t.Fatal("marshal merge arguments")
	}
	r, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpMerge, raw, bot)
	if err != nil {
		t.Fatal("merge raw call failed")
	}
	msw.bytes(t, "merge schema output", r.Output)
	msw.text(t, "merge schema error", r.ErrorText)
	if out.exitCode == 0 || !r.Rejected() {
		t.Fatal("merge tier-one rejection accepted")
	}
	msw.logTables(t, ctx, d.StateDir)
	return msw
}

func TestSecretsNeverExposed_TopicEmbeddingFailures(t *testing.T) {
	t.Parallel()
	v := newNeverExposedValues(t)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true, QueryLog: true})
	tei := testkit.StartFakeTEIServer(t)
	testkit.WithConfigModel(t, d.StateDir, tei.ModelID())
	testkit.WithActiveModelInDB(t, d.StateDir, tei.ModelID())
	d.SetEnv(t, config.EmbedderEnvVar+"="+config.EmbedderTierTEI, config.TEIEndpointEnvVar+"="+tei.URL)
	d.Start(t)
	query := testkit.NewWrongSecret(t, d.Secrets.AdminSecret)
	sw := &neverExposedSweep{values: append(v.all(), d.Secrets.AdminSecret, query), topicLogAllowedText: []testkit.TestSecret{query}}
	for _, outage := range []bool{false, true} {
		tei.SetHealthy(!outage)
		tei.SetEmbedOutage(outage)
		tei.SetInputLimit(len(query.Reveal()) - 1)
		want := testkit.TopicSemanticWantQueryTooLong
		if outage {
			want = core.TopicTextEmbedderUnavailable
		}
		for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			req := tsInMode(query.Reveal(), testkit.TopicModeArg(mode))
			for surface, r := range matrixTopicTarget(d).results(t, t.Context(), req, kvBot(d)) {
				sw.bytes(t, surface+" embedding refusal", r.Output)
				sw.text(t, surface+" embedding error", r.ErrorText)
				text, refused, _, err := testkit.TopicCanonical(r)
				if err != nil || !refused || text != want {
					t.Fatal("embedding failure did not return fixed refusal")
				}
			}
			table, err := testkit.RunCLITopicTable(t.Context(), d.CLI, req, kvBot(d))
			if err != nil {
				sw.runnerErr(t, "embedding refusal table", err)
			}
			sw.text(t, "embedding refusal stdout", table.Stdout)
			sw.text(t, "embedding refusal stderr", table.Stderr)
			if err != nil || table.ExitCode != 1 || table.Stdout != "" {
				t.Fatal("embedding failure table accepted")
			}
		}
	}
	sw.text(t, "embedding diagnostics", d.Serve.Output.String())
	sw.logTables(t, t.Context(), d.StateDir)
	if n := invocationRows(t, topicStepCtx(t), d.StateDir); n != 0 {
		t.Fatalf("later-tier failures wrote %d invocation rows", n)
	}
}
